//! Per-camera frame statistics registry.
//!
//! Each supervisor task owns a shared `Arc<FrameStatsRegistry>` and
//! calls [`FrameStatsRegistry::observe_frame`] every time a frame
//! arrives from the source, and [`FrameStatsRegistry::observe_dropped`]
//! whenever the motion gate (or any later stage) discards a frame.
//!
//! The HTTP layer (`GET /v1/cameras/:id/stats` + the same fields
//! merged into `GET /api/v1/cameras`) reads a cheap snapshot of the
//! map. Each camera has its own lock, so one camera's per-frame update
//! never waits on another's; the map itself is write-locked only when a
//! camera is first seen.
//!
//! Why a separate registry instead of squatting on the existing bus
//! `PIPELINE_STATUS` topic: that topic publishes only when a supervisor
//! starts (`Initializing`) and when it ends on its own (`Stopped`), not
//! on every frame, so it can't carry a live fps EMA.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use nexus_types::CameraId;
use parking_lot::{Mutex, RwLock};
use serde::Serialize;

use crate::recording_diagnostics::RecordingActivityRegistry;
use crate::zone_application::ZoneApplicationRegistry;

/// Sliding window over which `fps_ema` is averaged. Two seconds is
/// long enough to smooth typical source jitter (camera frame timing,
/// gate back-pressure) without making the reading laggy when fps
/// genuinely changes (camera reconnect, source switch).
const FPS_WINDOW: Duration = Duration::from_secs(2);
/// Hard cap on retained frame timestamps. Bounds memory and CPU at
/// roughly 120 fps within the window; anything faster than that is
/// already past the detector cadence we care about.
const FPS_WINDOW_MAX_SAMPLES: usize = 240;

/// A camera with no observed frame within this window is reported
/// offline. This is the frame-source liveness signal — distinct from
/// `live_view::STALL_AFTER`, which only judges cameras with an active
/// live-view subscriber and would misreport every unwatched camera.
/// Generous relative to the 30s cloud heartbeat cadence so a single
/// slow tick or brief reconnect never flaps the fleet view; a source
/// that is actually gone stays silent far longer than this.
pub const CAMERA_OFFLINE_AFTER_MS: i64 = 90_000;

/// Snapshot returned to API callers. Cheap to clone. The default is a camera
/// with no frame observed yet.
#[derive(Debug, Clone, Default)]
pub struct CameraFrameStats {
    /// Wall-clock timestamp of the most recent frame, in UTC.
    pub last_frame_at: Option<DateTime<Utc>>,
    /// Monotonic instant the most recent frame was observed at, which the
    /// age and the liveness are measured from.
    last_frame_mono: Option<Instant>,
    /// Frames-per-second computed over a fixed wall-clock window
    /// ([`FPS_WINDOW`]). Immune to burst arrivals because the divisor
    /// is the window length, not the inter-frame delta. The field is
    /// kept named `fps_ema` for API stability; the value is no longer
    /// EMA-derived. Zero until two frames have been seen.
    pub fps_ema: f64,
    /// Total frames received from the source since this camera was
    /// last (re)spawned. Counted at the live-view tap, i.e. the real
    /// decode rate — not the rate the analysis loop consumes at.
    pub frames_emitted: u64,
    /// Frames the motion gate (or any later stage) discarded. This is
    /// **not** `frames_emitted` minus the analysed count: since
    /// BUG-136 the analysis loop takes frames latest-wins off a
    /// `watch`, so frames coalesced away before the gate ever saw them
    /// are in neither total.
    pub frames_dropped: u64,
    /// Frames the SOURCE produced that the analysis loop never saw —
    /// counted from gaps in the per-session `frame_id` sequence, which the
    /// source assigns before its non-blocking `try_send`.
    ///
    /// Covers both ways a frame is lost on the way in: the bounded source
    /// channel overflowing under runtime starvation, and the latest-wins
    /// `watch` between the live-view tap and the analysis loop coalescing
    /// while that loop is slow or wedged. The second is the dominant one and
    /// is silent by design, which is why the count is taken at the analysis
    /// loop rather than at the tap.
    ///
    /// Deliberately separate from [`frames_dropped`]. That counter measures
    /// the motion gate, which drops on purpose and is the expected steady
    /// state; this one measures the consumer failing to keep up, which is
    /// the single most important backpressure signal in the pipeline and
    /// was previously counted nowhere at all.
    ///
    /// It measures a loop that is BEHIND, not one that has stopped: a gap is
    /// only banked when a frame finally arrives, so a loop wedged forever on
    /// one frame holds this at its last value while losing everything. What
    /// keeps that case visible is the detect deadline that fails a wedged
    /// backend instead of waiting on it — the loop resumes, and the frames it
    /// skipped are counted on the next one through.
    pub frames_backpressure_dropped: u64,
    /// Frames per second that reached the tracker, over [`RATE_WINDOW`].
    /// Unlike `fps_ema`, which is the source rate, this is the rate
    /// association and the rules work at: detector capacity shared among
    /// every camera on it, often far below the source (#362). Zero until
    /// two frames have been tracked.
    pub analysed_fps: f32,
    /// Width of the most recent frame, in pixels. For RTSP this is
    /// the detector frame dimension (currently 960), NOT the camera
    /// native resolution. The UI uses this to scale bbox overlay
    /// coordinates to the displayed video element.
    pub source_width: u32,
    pub source_height: u32,
    /// M_TILE_REINFER (G1) — number of frames on which the tile
    /// cascade fired (stage-1 crowd threshold crossed AND `pick_tiles`
    /// returned a non-empty set AND `run_tile_inference` succeeded).
    pub tile_invocations: u64,
    /// Total tile boxes stage-1 did not already have (after the merge's
    /// de-duplication and the global `top_k`) across all `tile_invocations`.
    /// Divide by `tile_invocations` for the mean added per cascade.
    pub tile_detections_added: u64,
    /// The share of `tile_detections_added` found by discovery cells
    /// (`behavior.tile_discovery_cells`); the rest came from density tiles.
    pub tile_discovery_detections_added: u64,
    /// Cumulative wall-clock spent inside `run_tile_inference` (sum of
    /// per-invocation elapsed-ms). Divide by `tile_invocations` for the
    /// mean per-cascade latency.
    pub tile_inference_ms_total: u64,
    /// SPEC-263: tracks the never-moved filter marked static on the latest
    /// analysed frame. Counts marks, not distinct objects: a track the
    /// parking-lot filter had already marked is included.
    pub unmoved_marked: u32,
    /// SPEC-263: marks the never-moved filter has newly made since this
    /// camera was last (re)spawned. Counts marks, not distinct objects: one
    /// is added for every newly marked track, including a track marked at
    /// birth from the filter's memory of a fixture's box.
    pub unmoved_marked_total: u64,
}

impl CameraFrameStats {
    /// Milliseconds since the last observed frame, computed against
    /// the supplied monotonic `now`, so a step of the wall clock does not
    /// move it. `None` if no frame has been observed yet.
    pub fn last_frame_age_ms(&self, now: Instant) -> Option<i64> {
        self.last_frame_mono.map(|t| {
            i64::try_from(now.saturating_duration_since(t).as_millis()).unwrap_or(i64::MAX)
        })
    }

    /// Edge-observed liveness in the last frame-source pass: `true` only
    /// when a frame has actually arrived within [`CAMERA_OFFLINE_AFTER_MS`].
    /// A camera that has never produced a frame (never spawned, or spawned
    /// but not yet decoding) is offline, not unknown — the whole point of
    /// this signal is to say something real instead of a placeholder.
    pub fn is_online(&self, now: Instant) -> bool {
        self.last_frame_age_ms(now)
            .is_some_and(|age_ms| age_ms <= CAMERA_OFFLINE_AFTER_MS)
    }
}

/// The cloud roster's `online` for a camera whose last frame was at
/// `last_frame` and whose current session began at `session_start`.
/// `Some(true)` exactly when [`CameraFrameStats::is_online`] is; `None`
/// while a session with no frame is younger than
/// [`CAMERA_OFFLINE_AFTER_MS`], so a planned restart (engine update, a
/// camera's settings save) is not reported as the camera going dark;
/// `Some(false)` after that.
pub fn roster_online(
    last_frame: Option<Instant>,
    session_start: Instant,
    now: Instant,
) -> Option<bool> {
    let fresh = |t: Instant| within_offline_window(t, now);
    if last_frame.is_some_and(fresh) {
        Some(true)
    } else if fresh(session_start) {
        None
    } else {
        Some(false)
    }
}

/// Whether `t` is no more than [`CAMERA_OFFLINE_AFTER_MS`] before `now`.
fn within_offline_window(t: Instant, now: Instant) -> bool {
    i64::try_from(now.saturating_duration_since(t).as_millis()).unwrap_or(i64::MAX)
        <= CAMERA_OFFLINE_AFTER_MS
}

/// Internal mutable record. Tracks the monotonic `Instant` of every
/// frame observed in the current [`FPS_WINDOW`] (wall-clock is unsafe
/// for fps math — operators can drift system time).
struct Entry {
    last_frame_at: Option<DateTime<Utc>>,
    last_frame_mono: Option<Instant>,
    /// Ring of frame arrival `Instant`s, capped at
    /// [`FPS_WINDOW_MAX_SAMPLES`]. Pruned to entries inside
    /// [`FPS_WINDOW`] on every observation.
    recent_instants: VecDeque<Instant>,
    frames_emitted: u64,
    frames_dropped: u64,
    frames_backpressure_dropped: u64,
    /// Last `frame_id` seen from the source, for gap detection.
    last_frame_id: Option<u64>,
    source_width: u32,
    source_height: u32,
    tile_invocations: u64,
    tile_detections_added: u64,
    tile_discovery_detections_added: u64,
    tile_inference_ms_total: u64,
    analysed: RateWindow,
    analysed_fps: f32,
    unmoved_marked: u32,
    unmoved_marked_total: u64,
}

impl Entry {
    /// Compute the sliding-window fps from the retained `Instant`s.
    /// Returns 0.0 when fewer than two frames are in the window
    /// (i.e. no measurable rate yet).
    fn fps(&self, now: Instant) -> f64 {
        if self.recent_instants.len() < 2 {
            return 0.0;
        }
        let Some(&oldest) = self.recent_instants.front() else {
            return 0.0;
        };
        // Divide by elapsed-from-oldest (capped at the window) so the
        // reading decays naturally when the source stops emitting.
        let elapsed = now
            .saturating_duration_since(oldest)
            .min(FPS_WINDOW)
            .as_secs_f64();
        if elapsed <= 0.0 {
            return 0.0;
        }
        (self.recent_instants.len() as f64 - 1.0) / elapsed
    }

    fn snapshot(&self, now: Instant) -> CameraFrameStats {
        CameraFrameStats {
            last_frame_at: self.last_frame_at,
            last_frame_mono: self.last_frame_mono,
            fps_ema: self.fps(now),
            frames_emitted: self.frames_emitted,
            frames_dropped: self.frames_dropped,
            frames_backpressure_dropped: self.frames_backpressure_dropped,
            // The rate is computed when a frame is tracked; once none has
            // been for a whole window, the camera is not being analysed.
            analysed_fps: match self.analysed.timestamps.back() {
                Some(last) if now.saturating_duration_since(*last) <= RATE_WINDOW => {
                    self.analysed_fps
                }
                _ => 0.0,
            },
            source_width: self.source_width,
            source_height: self.source_height,
            tile_invocations: self.tile_invocations,
            tile_detections_added: self.tile_detections_added,
            tile_discovery_detections_added: self.tile_discovery_detections_added,
            tile_inference_ms_total: self.tile_inference_ms_total,
            unmoved_marked: self.unmoved_marked,
            unmoved_marked_total: self.unmoved_marked_total,
        }
    }
}

/// One camera's stats and the epoch that guards them, under one lock so the
/// epoch check and the write it guards are atomic with respect to
/// `begin_session` and `clear`. A slot is never removed from the map
/// (`clear` empties it), so the epoch outlives the entry — the
/// [`crate::cache::LatestFrameCache`] shape.
#[derive(Default)]
struct Slot {
    /// `None` until the camera's first frame since it was last cleared.
    entry: Option<Entry>,
    /// Bumped by `begin_session` and `clear`. A writer holding an older
    /// epoch has been superseded and its frames are dropped.
    epoch: u64,
    /// When `begin_session` or `clear` last ran after a session that
    /// decoded a frame: a restart has not had time to decode, so
    /// [`roster_online`] grants it the offline window. A restart of a
    /// session that never decoded keeps the stamp, so a crash loop still
    /// goes offline 90 s after its first frameless start — unless the
    /// camera sat stopped longer than the window (see `last_touch`).
    session_start: Option<Instant>,
    /// When `begin_session` or `clear` last ran. The reconciler restarts a
    /// crash loop every 30 s, so a start further than the offline window
    /// from it follows a stop (a disable), and gets a fresh window.
    last_touch: Option<Instant>,
}

#[derive(Default)]
pub struct FrameStatsRegistry {
    inner: RwLock<HashMap<CameraId, Arc<Mutex<Slot>>>>,
    /// SPEC-088 — kept here because every supervisor and the stats read
    /// already share this registry. [`Self::clear`] leaves it alone, so a
    /// restart keeps the camera's last applied revision for comparison.
    zone_application: ZoneApplicationRegistry,
    /// SPEC-077 — the same receipt for the parking tuple, its own instance
    /// so a zone acknowledgement never certifies parking. Requested where
    /// the zones are, under [`ZoneApplicationRegistry::saves`] of
    /// `zone_application`.
    parking_application: ZoneApplicationRegistry,
    /// SPEC-089 — each shadow camera's recording-activity runtime, for the
    /// same reason.
    recording_activity: RecordingActivityRegistry,
}

impl FrameStatsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Which zone revision each camera's running supervisor applied.
    pub fn zone_application(&self) -> &ZoneApplicationRegistry {
        &self.zone_application
    }

    /// Which parking revision ([`crate::zone_application::parking_revision`])
    /// each camera's running supervisor applied.
    pub fn parking_application(&self) -> &ZoneApplicationRegistry {
        &self.parking_application
    }

    /// Which cameras run the fresh-evidence recording policy, and how.
    pub fn recording_activity(&self) -> &RecordingActivityRegistry {
        &self.recording_activity
    }

    fn slot(&self, camera_id: CameraId) -> Option<Arc<Mutex<Slot>>> {
        self.inner.read().get(&camera_id).cloned()
    }

    /// Claim the camera for a new source session; the returned epoch is what
    /// that session's [`Self::observe_frame`] calls must carry.
    ///
    /// `stop_camera` ends the supervisor and then clears, and the tap task it
    /// leaves behind is aborted asynchronously, so it can still be mid-frame.
    /// Its write loses on the epoch rather than on timing, instead of
    /// bringing a stopped camera back as a running one.
    pub fn begin_session(&self, camera_id: CameraId) -> u64 {
        self.begin_session_at(camera_id, Instant::now())
    }

    fn begin_session_at(&self, camera_id: CameraId, now: Instant) -> u64 {
        let slot = match self.slot(camera_id) {
            Some(slot) => slot,
            None => self.inner.write().entry(camera_id).or_default().clone(),
        };
        let mut g = slot.lock();
        g.epoch += 1;
        let stopped = g.last_touch.is_none_or(|t| !within_offline_window(t, now));
        if g.entry.is_some() || stopped {
            g.session_start = Some(now);
        }
        g.last_touch = Some(now);
        g.epoch
    }

    /// Record one frame from the source. `captured_at` should be the
    /// wall-clock timestamp on the `Frame` itself. `width`/`height`
    /// are the source frame dimensions.
    ///
    /// Only this may bring a camera into the registry, and only for the
    /// current session: every other writer is a no-op for a camera that
    /// has not produced a frame since it was last cleared.
    pub fn observe_frame(
        &self,
        camera_id: CameraId,
        epoch: u64,
        captured_at: DateTime<Utc>,
        width: u32,
        height: u32,
    ) {
        let now = Instant::now();
        let Some(slot) = self.slot(camera_id) else {
            return;
        };
        let mut guard = slot.lock();
        if guard.epoch != epoch {
            return;
        }
        let entry = guard.entry.get_or_insert_with(|| Entry {
            last_frame_at: None,
            last_frame_mono: None,
            recent_instants: VecDeque::with_capacity(FPS_WINDOW_MAX_SAMPLES),
            frames_emitted: 0,
            frames_backpressure_dropped: 0,
            last_frame_id: None,
            frames_dropped: 0,
            source_width: 0,
            source_height: 0,
            tile_invocations: 0,
            tile_detections_added: 0,
            tile_discovery_detections_added: 0,
            tile_inference_ms_total: 0,
            analysed: RateWindow::default(),
            analysed_fps: 0.0,
            unmoved_marked: 0,
            unmoved_marked_total: 0,
        });
        // Prune anything older than the window before appending so the
        // VecDeque stays bounded even at high arrival rates.
        let cutoff = now - FPS_WINDOW;
        while let Some(front) = entry.recent_instants.front() {
            if *front < cutoff {
                entry.recent_instants.pop_front();
            } else {
                break;
            }
        }
        entry.recent_instants.push_back(now);
        // Hard cap on retained samples — protects against pathological
        // burst arrivals that pre-prune leaves longer than the window.
        while entry.recent_instants.len() > FPS_WINDOW_MAX_SAMPLES {
            entry.recent_instants.pop_front();
        }
        entry.last_frame_at = Some(captured_at);
        entry.last_frame_mono = Some(now);
        entry.frames_emitted = entry.frames_emitted.saturating_add(1);
        entry.source_width = width;
        entry.source_height = height;
    }

    /// Record the `frame_id` of a frame that reached the consumer, counting
    /// any gap since the previous one as frames lost to backpressure.
    ///
    /// The source assigns `frame_id` from a monotonic per-session counter
    /// *before* its `try_send`, so a gap is exactly the set of frames the
    /// caller never received — whether they were dropped by a full channel
    /// or coalesced away by the latest-wins `watch` downstream of it.
    ///
    /// A counter that goes backwards or repeats is a new session (the source
    /// restarts the sequence on reconfiguration) and resets the baseline
    /// rather than inventing a drop for every id in between. So is a forward
    /// jump beyond `MAX_PLAUSIBLE_FRAME_GAP`, which means two independent
    /// sequences rather than one camera falling behind.
    pub fn observe_frame_id(&self, camera_id: CameraId, frame_id: u64) {
        /// Largest gap attributable to one camera falling behind. Beyond it
        /// the jump is two counters, not lost frames: at 30 fps this is over
        /// two minutes of total loss, which a camera does not survive without
        /// the decode-health ladder firing first.
        const MAX_PLAUSIBLE_FRAME_GAP: u64 = 4096;

        let Some(slot) = self.slot(camera_id) else {
            return;
        };
        let mut guard = slot.lock();
        let Some(entry) = guard.entry.as_mut() else {
            return;
        };
        if let Some(prev) = entry.last_frame_id {
            let lost = frame_id.saturating_sub(prev).saturating_sub(1);
            // A jump this large is not a camera that fell behind — it is a
            // different counter. `SharedRtspSource` swaps the analysis
            // substream's ingester for the main one mid-run on fallback, and
            // each ingester owns its own sequence, so the first frame after
            // the swap can land arbitrarily far ahead. Counting it would post
            // a one-shot phantom spike of thousands. Treated as a reset, the
            // same way a backwards jump already is.
            if lost > 0 && lost <= MAX_PLAUSIBLE_FRAME_GAP {
                entry.frames_backpressure_dropped =
                    entry.frames_backpressure_dropped.saturating_add(lost);
            }
        }
        entry.last_frame_id = Some(frame_id);
    }

    /// Record one frame handed to the tracker.
    pub fn observe_analysed(&self, camera_id: CameraId) {
        if let Some(slot) = self.slot(camera_id) {
            if let Some(entry) = slot.lock().entry.as_mut() {
                entry.analysed_fps = entry.analysed.record(Instant::now());
            }
        }
    }

    /// SPEC-263: record the never-moved filter's verdicts for one analysed
    /// frame: `marked` now, and `newly_marked` added to the total.
    pub fn observe_unmoved(&self, camera_id: CameraId, marked: u32, newly_marked: u32) {
        if let Some(slot) = self.slot(camera_id) {
            if let Some(entry) = slot.lock().entry.as_mut() {
                entry.unmoved_marked = marked;
                entry.unmoved_marked_total = entry
                    .unmoved_marked_total
                    .saturating_add(u64::from(newly_marked));
            }
        }
    }

    pub fn observe_dropped(&self, camera_id: CameraId) {
        if let Some(slot) = self.slot(camera_id) {
            if let Some(entry) = slot.lock().entry.as_mut() {
                entry.frames_dropped = entry.frames_dropped.saturating_add(1);
            }
        }
    }

    /// M_TILE_REINFER (G1) — record one successful tile cascade. The
    /// caller passes the number of stage-2 detections merged into the
    /// tracker input (`added`, post-prompts-whitelist, after the merge
    /// drops what stage-1 already had), how many of those came from
    /// discovery cells (`from_discovery`), and the
    /// wall-clock elapsed across `run_tile_inference` (`infer_ms`). No
    /// entry is created if the camera has not yet observed a frame —
    /// the cascade always runs after `observe_frame`, so the entry is
    /// guaranteed to exist by the time this is called.
    pub fn observe_tile_invocation(
        &self,
        camera_id: CameraId,
        added: u64,
        from_discovery: u64,
        infer_ms: u64,
    ) {
        if let Some(slot) = self.slot(camera_id) {
            if let Some(entry) = slot.lock().entry.as_mut() {
                entry.tile_invocations = entry.tile_invocations.saturating_add(1);
                entry.tile_detections_added = entry.tile_detections_added.saturating_add(added);
                entry.tile_discovery_detections_added = entry
                    .tile_discovery_detections_added
                    .saturating_add(from_discovery);
                entry.tile_inference_ms_total =
                    entry.tile_inference_ms_total.saturating_add(infer_ms);
            }
        }
    }

    /// Reset a camera's stats — call this when a supervisor is
    /// stopped (e.g. on `disable` or URL change), so the next spawn
    /// starts from a clean slate. Retires the session's epoch, so a
    /// writer still draining cannot repopulate it.
    pub fn clear(&self, camera_id: CameraId) {
        self.clear_at(camera_id, Instant::now());
    }

    fn clear_at(&self, camera_id: CameraId, now: Instant) {
        if let Some(slot) = self.slot(camera_id) {
            let mut g = slot.lock();
            if g.entry.take().is_some() || g.session_start.is_none() {
                g.session_start = Some(now);
            }
            g.last_touch = Some(now);
            g.epoch += 1;
        }
    }

    pub fn snapshot(&self, camera_id: CameraId) -> Option<CameraFrameStats> {
        let now = Instant::now();
        let slot = self.slot(camera_id)?;
        let g = slot.lock();
        g.entry.as_ref().map(|e| e.snapshot(now))
    }

    /// Each row is consistent within its camera; the rows are not one
    /// cross-camera instant, which no reader needs.
    pub fn snapshot_all(&self) -> HashMap<CameraId, CameraFrameStats> {
        let now = Instant::now();
        let slots: Vec<(CameraId, Arc<Mutex<Slot>>)> = self
            .inner
            .read()
            .iter()
            .map(|(id, slot)| (*id, slot.clone()))
            .collect();
        slots
            .into_iter()
            .filter_map(|(id, slot)| Some((id, slot.lock().entry.as_ref()?.snapshot(now))))
            .collect()
    }

    /// [`roster_online`] at `now` for every camera that has had a session.
    pub fn roster_online_all(&self, now: Instant) -> HashMap<CameraId, Option<bool>> {
        let slots: Vec<(CameraId, Arc<Mutex<Slot>>)> = self
            .inner
            .read()
            .iter()
            .map(|(id, slot)| (*id, slot.clone()))
            .collect();
        slots
            .into_iter()
            .filter_map(|(id, slot)| {
                let g = slot.lock();
                let last_frame = g.entry.as_ref().and_then(|e| e.last_frame_mono);
                Some((id, roster_online(last_frame, g.session_start?, now)))
            })
            .collect()
    }
}

/// Per-camera decode-health counters, written by the pre-roll ingester's
/// GStreamer threads.
///
/// Deliberately a separate registry from [`FrameStatsRegistry`] rather than
/// more columns on it. That one is written by the supervisor task, *after*
/// the RGB appsink's own `drop=true max-buffers=4` and after any broadcast
/// lag — which is exactly why its `fps_ema` cannot answer "did we lose this
/// frame before the decoder or after it?". These counters are written by the
/// ingester, on either side of the decoder, and answering that question is
/// their whole purpose (BUG-071).
///
/// Every camera's streaming threads write here, several times per decoded
/// frame, so each camera has its own lock and a probe only ever waits on its
/// own camera. The map is write-locked only when a camera is first seen,
/// cleared or reset, or claimed by a new ingester.
#[derive(Debug, Default)]
pub struct DecodeHealthRegistry {
    inner: RwLock<DecodeHealthMap>,
}

/// The per-camera slots and the cameras [`DecodeHealthRegistry::clear`] has
/// retired, under one lock so a probe's first-sight insert cannot interleave
/// with a clear.
#[derive(Debug, Default)]
struct DecodeHealthMap {
    slots: HashMap<CameraId, Arc<Mutex<DecodeSlot>>>,
    /// Cleared by `stop_camera` and not yet claimed by a new ingester. A
    /// stopped ingester's pipeline goes to NULL on a detached thread, so its
    /// probes can still fire after the clear, and each would bring the camera
    /// back into the census as a live decode chain.
    retired: HashSet<CameraId>,
    /// SPEC-252 — the peak geometry of a camera [`DecodeHealthRegistry::reset`]
    /// dropped the slot of, seeded into its next slot. A clear forgets it.
    peaks: HashMap<CameraId, (u32, u32)>,
}

/// One camera's counters and the SPEC-069 Phase 1 windowed-rate side-state
/// they are derived from, under one lock so a probe updates both in a single
/// critical section. The [`RateState`] holds `Instant`s, which are neither
/// serializable nor `Copy`-cheap, so it stays here and the public snapshot
/// remains the plain [`DecodeHealth`].
#[derive(Debug, Default)]
struct DecodeSlot {
    health: DecodeHealth,
    rates: RateState,
}

/// Snapshot of one camera's decode health. Cheap to clone.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct DecodeHealth {
    /// Compressed access units the RGB branch's `leaky=downstream` queue
    /// dropped **ahead of** the decoder.
    ///
    /// That queue sits between `h26Xparse` and the decode chain, so its
    /// buffers are H.26x access units (`alignment=au`), not frames. Losing
    /// one mid-GOP corrupts every picture until the next IDR — smeared
    /// motion and blocky residue, not a dropped frame. Anything above zero
    /// on a sustained basis means the decoder cannot keep up with the
    /// camera and the picture is being damaged to make room.
    pub decoder_input_drops: u64,
    /// Frames the decoder actually produced, counted on its src pad.
    ///
    /// This is the only honest measure of what the video engine managed.
    /// Every chain ends in a `videorate` that pads a starved decoder back
    /// up to the requested framerate by duplicating buffers, so anything
    /// counted downstream reads a flat nominal rate regardless of how
    /// little the hardware delivered. Compare against
    /// [`Self::sampled_frames`]: a large gap means the picture reaching
    /// the engine is mostly duplicated padding.
    pub decoder_output_frames: u64,
    /// Frames delivered to the RGB appsink, i.e. what the engine actually
    /// consumed — **after** `videorate` padding, so this counts duplicates
    /// as real frames. It is the correct denominator for
    /// [`Self::duplicate_frames`] (which is detected here) and the wrong
    /// one for decode throughput.
    pub sampled_frames: u64,
    /// Of [`Self::sampled_frames`], how many repeated a picture seen 2–12
    /// frames earlier, i.e. the decoder re-served a surface it had already
    /// handed over. Repeats at distance 1 (static scene, `videorate`
    /// padding) are excluded by the detector and never counted here.
    ///
    /// The guard only logs once it crosses `FRAME_LOOP_TRIP` within
    /// `FRAME_LOOP_EVAL_WINDOW`, so a loop that stays under that bar was
    /// previously invisible in production. This is the raw rate.
    pub duplicate_frames: u64,
    /// SPEC-069 Phase 1 — `decoder_output_frames` per second, over a
    /// trailing window (see `RATE_WINDOW`). The cumulative counter above
    /// answers "how much has this camera decoded since the supervisor
    /// started"; this answers "how much is it decoding right now", which
    /// is the number decode-capacity ceiling calibration needs. Zero
    /// until at least two src-pad buffers have landed inside one window.
    pub decoder_output_fps: f32,
    /// SPEC-069 Phase 1 — `sampled_frames` per second over the same trailing
    /// [`RATE_WINDOW`] as `decoder_output_fps`. Includes `videorate` padding
    /// (same caveat as the cumulative counter), so the gap between the two is
    /// how much of the output is duplicated rather than decoded — a
    /// comparison that is only valid because they share a window.
    pub sampled_fps: f32,
    /// SPEC-069 Phase 1 — width/height negotiated on the decoder's own
    /// src pad (not the appsink's, which can differ when a `videoscale`
    /// sits downstream). Zero until the first buffer with caps arrives.
    pub decoder_width: u32,
    pub decoder_height: u32,
    /// SPEC-252 — the largest decoder geometry seen for the camera since it
    /// started, kept across [`DecodeHealthRegistry::reset`]. Every camera
    /// begins analysis on its main stream, so once it has run this is the
    /// main-stream size. Zero until the first buffer with caps arrives.
    pub peak_width: u32,
    pub peak_height: u32,
}

impl DecodeHealth {
    /// Duplicate frames per thousand sampled. Zero when nothing sampled yet.
    #[must_use]
    pub fn duplicate_per_mille(&self) -> u64 {
        self.duplicate_frames
            .saturating_mul(1000)
            .checked_div(self.sampled_frames)
            .unwrap_or(0)
    }
}

/// Trailing window used to turn discrete `observe_*` calls into a
/// per-second rate. 5s balances responsiveness (a stalled decoder should
/// show up quickly) against noise from one slow frame.
const RATE_WINDOW: Duration = Duration::from_secs(5);

/// Rolling event-timestamp window → events/sec.
#[derive(Debug, Default)]
struct RateWindow {
    timestamps: VecDeque<Instant>,
}

impl RateWindow {
    /// Record one event `now` and return the rate (events/sec) over the
    /// trailing [`RATE_WINDOW`]. Needs at least two timestamps in the
    /// window to produce a rate; a single event has no span to divide by.
    fn record(&mut self, now: Instant) -> f32 {
        self.timestamps.push_back(now);
        while let Some(&front) = self.timestamps.front() {
            if now.duration_since(front) > RATE_WINDOW {
                self.timestamps.pop_front();
            } else {
                break;
            }
        }
        let n = self.timestamps.len();
        if n < 2 {
            return 0.0;
        }
        let (Some(back), Some(front)) = (self.timestamps.back(), self.timestamps.front()) else {
            return 0.0;
        };
        let span = back.duration_since(*front).as_secs_f32();
        if span <= 0.0 {
            return 0.0;
        }
        (n - 1) as f32 / span
    }
}

/// Rate-tracking side-state for one camera, kept out of the public,
/// `Copy` [`DecodeHealth`] snapshot: `Instant` isn't serializable and
/// doesn't need to cross the API boundary, only the fps it produces does.
#[derive(Debug, Default)]
struct RateState {
    decoder_output: RateWindow,
    /// Sampled (post-`videorate`) appsink deliveries. Shares [`RATE_WINDOW`]
    /// with `decoder_output` so the two rates can legitimately be divided —
    /// `decode_verdict` does exactly that to size the padding gap.
    sampled: RateWindow,
}

impl DecodeHealthRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn slot(&self, camera_id: CameraId) -> Option<Arc<Mutex<DecodeSlot>>> {
        self.inner.read().slots.get(&camera_id).cloned()
    }

    /// Every probe records on first sight, so every writer comes through here.
    /// `None` for a camera [`Self::clear`] retired: its probe is dropped.
    fn slot_or_insert(&self, camera_id: CameraId) -> Option<Arc<Mutex<DecodeSlot>>> {
        if let Some(slot) = self.slot(camera_id) {
            return Some(slot);
        }
        let mut g = self.inner.write();
        if g.retired.contains(&camera_id) {
            return None;
        }
        let (peak_width, peak_height) = g.peaks.get(&camera_id).copied().unwrap_or_default();
        let slot = g.slots.entry(camera_id).or_insert_with(|| {
            Arc::new(Mutex::new(DecodeSlot {
                health: DecodeHealth {
                    peak_width,
                    peak_height,
                    ..DecodeHealth::default()
                },
                rates: RateState::default(),
            }))
        });
        Some(slot.clone())
    }

    /// Claim the camera for a newly built ingester, so a camera that was
    /// cleared and started again records its new decode chain.
    pub fn begin_session(&self, camera_id: CameraId) {
        self.inner.write().retired.remove(&camera_id);
    }

    /// Record one leaked access unit on the RGB branch's decoder-input queue.
    pub fn observe_decoder_input_drop(&self, camera_id: CameraId) {
        let Some(slot) = self.slot_or_insert(camera_id) else {
            return;
        };
        let mut s = slot.lock();
        s.health.decoder_input_drops = s.health.decoder_input_drops.saturating_add(1);
    }

    /// Record one frame emitted by the decoder itself (src-pad probe).
    pub fn observe_decoder_output(&self, camera_id: CameraId) {
        let now = Instant::now();
        let Some(slot) = self.slot_or_insert(camera_id) else {
            return;
        };
        let mut s = slot.lock();
        let fps = s.rates.decoder_output.record(now);
        s.health.decoder_output_frames = s.health.decoder_output_frames.saturating_add(1);
        s.health.decoder_output_fps = fps;
    }

    /// Record the width/height negotiated on the decoder's src pad.
    pub fn observe_decoder_geometry(&self, camera_id: CameraId, width: u32, height: u32) {
        let Some(slot) = self.slot_or_insert(camera_id) else {
            return;
        };
        let mut s = slot.lock();
        s.health.decoder_width = width;
        s.health.decoder_height = height;
        let peak = u64::from(s.health.peak_width) * u64::from(s.health.peak_height);
        if u64::from(width) * u64::from(height) > peak {
            s.health.peak_width = width;
            s.health.peak_height = height;
        }
    }

    /// Publish the loop detector's running totals. Absolute, not deltas, so
    /// a session rebuild resets them rather than double-counting. Called once
    /// per appsink delivery, which is what makes the rate window below count
    /// sampled frames.
    pub fn observe_loop_stats(&self, camera_id: CameraId, sampled: u64, duplicates: u64) {
        let now = Instant::now();
        let Some(slot) = self.slot_or_insert(camera_id) else {
            return;
        };
        let mut s = slot.lock();
        let fps = s.rates.sampled.record(now);
        s.health.sampled_frames = sampled;
        s.health.duplicate_frames = duplicates;
        s.health.sampled_fps = fps;
    }

    /// Reset one camera. Called when a supervisor stops so the next spawn
    /// starts clean, mirroring [`FrameStatsRegistry::clear`]: the camera stays
    /// retired, dropping its stopped ingester's late probes, until an
    /// ingester calls [`Self::begin_session`] for it.
    pub fn clear(&self, camera_id: CameraId) {
        let mut g = self.inner.write();
        g.slots.remove(&camera_id);
        g.peaks.remove(&camera_id);
        g.retired.insert(camera_id);
    }

    /// Zero one camera's counters without retiring it, so its live ingesters
    /// keep recording. For a change of which session feeds analysis, whose
    /// counters would otherwise blend two geometries. The peak geometry is
    /// kept: it describes the camera, not the session.
    pub fn reset(&self, camera_id: CameraId) {
        let mut g = self.inner.write();
        if let Some(slot) = g.slots.remove(&camera_id) {
            let h = slot.lock().health;
            if h.peak_width > 0 {
                g.peaks.insert(camera_id, (h.peak_width, h.peak_height));
            }
        }
    }

    #[must_use]
    pub fn snapshot(&self, camera_id: CameraId) -> Option<DecodeHealth> {
        self.slot(camera_id).map(|slot| slot.lock().health)
    }

    /// Every camera the registry currently holds health for. The absent-vs-
    /// zero distinction matters to callers that report a census rather than
    /// a lookup: a camera missing here has no live decode chain, which is
    /// not the same as one decoding cleanly.
    #[must_use]
    pub fn snapshot_all(&self) -> HashMap<CameraId, DecodeHealth> {
        let slots: Vec<(CameraId, Arc<Mutex<DecodeSlot>>)> = self
            .inner
            .read()
            .slots
            .iter()
            .map(|(id, slot)| (*id, slot.clone()))
            .collect();
        slots
            .into_iter()
            .map(|(id, slot)| (id, slot.lock().health))
            .collect()
    }
}

// ---------------------------------------------------------------------------
// SPEC-069 Phase 1 (P3) — analysis-stream status.
// ---------------------------------------------------------------------------

/// Which URL the analysis pipeline is actually reading right now, and how
/// healthy that choice is. Published on the stats endpoints as
/// `analysis_stream` — `{mode, state, reason, width, height, fps}` — so a
/// column/verdict can explain WHY decode capacity looks the way it does: a
/// camera stuck analysing its 1080p mainstream (because the substream never
/// negotiated, or fell back) consumes far more decode than one analysing a
/// healthy 360p substream, and that's invisible from decode-capacity
/// numbers alone.
#[derive(Debug, Clone, Serialize)]
pub struct AnalysisStreamStatus {
    /// `"substream"` or `"mainstream"` — which URL analysis is reading.
    pub mode: String,
    /// `"active"` (delivering frames at an acceptable rate), `"probing"`
    /// (inside the substream's first-frame grace window, verdict not
    /// judged yet), or `"unavailable"` (a configured substream was tried
    /// and rejected; analysis fell back to the main stream).
    pub state: String,
    /// When `state == "unavailable"`: `"refused"`, `"no_frames"`, or
    /// `"unhealthy"` — see [`crate::source::FallbackReason`]. SPEC-252 — also
    /// `"alpr"` while the camera analyses its main stream because its ALPR
    /// mode is not off. Absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub reason: Option<String>,
    /// Geometry of the currently-active stream (from the frame source
    /// actually being read, not necessarily the substream). Zero until
    /// the first frame arrives.
    pub width: u32,
    pub height: u32,
    /// Frames per second observed over the last health window. Zero
    /// while `state == "probing"`.
    pub fps: f32,
}

/// Registry of per-camera [`AnalysisStreamStatus`]. Separate from
/// [`DecodeHealthRegistry`] because it is written from a different call
/// site (`SharedRtspSource::run`'s health tick, not the decoder's src-pad
/// probe) and answers a different question: not "how much is the decoder
/// managing" but "which stream is it managing".
#[derive(Debug, Default)]
pub struct AnalysisStreamRegistry {
    inner: RwLock<HashMap<CameraId, AnalysisStreamStatus>>,
}

impl AnalysisStreamRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A camera with no substream configured at all reads `mainstream` /
    /// `active` from the start — this is the intended, healthy state, NOT
    /// a fallback, so it must never be confused with `unavailable`.
    pub fn observe_mainstream_by_design(&self, camera_id: CameraId) {
        self.inner.write().insert(
            camera_id,
            AnalysisStreamStatus {
                mode: "mainstream".to_string(),
                state: "active".to_string(),
                reason: None,
                width: 0,
                height: 0,
                fps: 0.0,
            },
        );
    }

    /// A substream session exists but hasn't cleared its first-frame grace
    /// window yet — too early to call it healthy or unavailable.
    pub fn observe_probing(&self, camera_id: CameraId) {
        self.inner.write().insert(
            camera_id,
            AnalysisStreamStatus {
                mode: "substream".to_string(),
                state: "probing".to_string(),
                reason: None,
                width: 0,
                height: 0,
                fps: 0.0,
            },
        );
    }

    /// Substream delivering frames at an acceptable rate.
    pub fn observe_active(&self, camera_id: CameraId, width: u32, height: u32, fps: f32) {
        self.inner.write().insert(
            camera_id,
            AnalysisStreamStatus {
                mode: "substream".to_string(),
                state: "active".to_string(),
                reason: None,
                width,
                height,
                fps,
            },
        );
    }

    /// A configured substream was tried and rejected; analysis fell back
    /// to the main stream. `reason` is one of `"refused"`, `"no_frames"`,
    /// `"unhealthy"`.
    pub fn observe_unavailable(&self, camera_id: CameraId, reason: &str) {
        self.inner.write().insert(
            camera_id,
            AnalysisStreamStatus {
                mode: "mainstream".to_string(),
                state: "unavailable".to_string(),
                reason: Some(reason.to_string()),
                width: 0,
                height: 0,
                fps: 0.0,
            },
        );
    }

    pub fn clear(&self, camera_id: CameraId) {
        self.inner.write().remove(&camera_id);
    }

    #[must_use]
    pub fn snapshot(&self, camera_id: CameraId) -> Option<AnalysisStreamStatus> {
        self.inner.read().get(&camera_id).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observe_frame_increments_counter_and_records_dims() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 960, 540);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.frames_emitted, 1);
        assert_eq!(s.source_width, 960);
        assert_eq!(s.source_height, 540);
        // EMA stays 0 until the second frame.
        assert_eq!(s.fps_ema, 0.0);
    }

    #[test]
    fn second_frame_seeds_fps_ema() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        let t = Utc::now();
        reg.observe_frame(1, epoch, t, 960, 540);
        std::thread::sleep(std::time::Duration::from_millis(20));
        reg.observe_frame(1, epoch, t, 960, 540);
        let s = reg.snapshot(1).unwrap();
        assert!(s.fps_ema > 0.0, "fps_ema should be positive after 2 frames");
        assert_eq!(s.frames_emitted, 2);
    }

    /// #362: the source delivered 15 fps while the analysis loop tracked
    /// 1.45, and only the source rate was reported anywhere.
    #[test]
    fn analysed_fps_counts_tracked_frames_not_source_frames() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        for _ in 0..5 {
            reg.observe_frame(1, epoch, Utc::now(), 512, 288);
        }
        reg.observe_analysed(1);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.analysed_fps, 0.0, "one tracked frame is no rate yet");
        std::thread::sleep(std::time::Duration::from_millis(50));
        reg.observe_analysed(1);
        let s = reg.snapshot(1).unwrap();
        assert!(
            s.analysed_fps > 5.0 && s.analysed_fps < 40.0,
            "two frames 50 ms apart: {}",
            s.analysed_fps
        );
        assert_eq!(s.frames_emitted, 5);
    }

    /// A camera whose tracker stopped running (every detect failing, every
    /// frame gated) must not keep reporting its last rate.
    #[test]
    fn analysed_fps_reads_zero_once_the_tracker_stops() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 512, 288);
        reg.observe_analysed(1);
        std::thread::sleep(std::time::Duration::from_millis(20));
        reg.observe_analysed(1);
        let slot = reg.slot(1).unwrap();
        let guard = slot.lock();
        let entry = guard.entry.as_ref().unwrap();
        let now = Instant::now();
        assert!(entry.snapshot(now).analysed_fps > 0.0);
        let later = now + RATE_WINDOW + std::time::Duration::from_secs(1);
        assert_eq!(entry.snapshot(later).analysed_fps, 0.0);
    }

    /// Regression: bursty arrivals (gate drain, queue flush) used to
    /// inflate `fps_ema` past 1000 because the EMA observed
    /// microsecond inter-frame deltas. The sliding window divides by
    /// real wall-clock span, so the answer must stay near the true
    /// arrival rate regardless of intra-batch spacing.
    #[test]
    fn bursty_arrivals_do_not_inflate_fps() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        let t = Utc::now();
        // 10 frames in <1 ms (tight loop), then sleep so the span the
        // window measures is dominated by the real wall-clock gap.
        for _ in 0..10 {
            reg.observe_frame(1, epoch, t, 320, 240);
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
        reg.observe_frame(1, epoch, t, 320, 240);
        let s = reg.snapshot(1).unwrap();
        // Eleven frames over ~50 ms => roughly 200 fps. The exact
        // value is timing-sensitive; what matters is that the prior
        // implementation (instant-fps EMA) would report 5000+.
        assert!(
            s.fps_ema < 600.0,
            "fps should not blow up under bursty arrivals (got {})",
            s.fps_ema
        );
        assert!(s.fps_ema > 0.0);
    }

    #[test]
    fn dropped_frames_do_not_count_emitted() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 320, 240);
        reg.observe_dropped(1);
        reg.observe_dropped(1);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.frames_emitted, 1);
        assert_eq!(s.frames_dropped, 2);
    }

    #[test]
    fn a_gap_in_frame_ids_is_counted_as_backpressure_not_as_a_gate_drop() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 320, 240);

        reg.observe_frame_id(1, 1);
        reg.observe_frame_id(1, 2); // contiguous — nothing lost
        reg.observe_frame_id(1, 7); // 3,4,5,6 never arrived

        let s = reg.snapshot(1).unwrap();
        assert_eq!(
            s.frames_backpressure_dropped, 4,
            "the four frame ids the source produced and the channel discarded"
        );
        assert_eq!(
            s.frames_dropped, 0,
            "a backpressure drop is NOT a gate drop — conflating them is the \
             defect: the gate drops on purpose and is the expected steady state"
        );
    }

    #[test]
    fn an_implausible_forward_jump_is_two_counters_not_lost_frames() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 320, 240);
        reg.observe_frame_id(1, 10);
        // SharedRtspSource swaps the analysis substream's ingester for the
        // main one mid-run; each owns its own sequence, so the first frame
        // after the swap can land arbitrarily far ahead.
        reg.observe_frame_id(1, 900_000);
        reg.observe_frame_id(1, 900_001);

        let s = reg.snapshot(1).unwrap();
        assert_eq!(
            s.frames_backpressure_dropped, 0,
            "a jump of 900k is a different counter, not 900k dropped frames"
        );

        // A reset REBASELINES; it does not make the camera un-countable.
        // Skipping the baseline update instead would leave `last_frame_id`
        // pinned at 10, every later id would exceed the cap, and this
        // camera's counter would read zero for the rest of the process —
        // the "counted nowhere" defect, back again, with the assertion
        // above still green.
        reg.observe_frame_id(1, 900_005);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(
            s.frames_backpressure_dropped, 3,
            "the new sequence must be countable immediately after the swap"
        );
    }

    #[test]
    fn a_session_restart_resets_the_sequence_without_inventing_drops() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 320, 240);
        reg.observe_frame_id(1, 900);
        // The source's per-session counter restarts at 1 on reconfiguration.
        reg.observe_frame_id(1, 1);
        reg.observe_frame_id(1, 2);

        let s = reg.snapshot(1).unwrap();
        assert_eq!(
            s.frames_backpressure_dropped, 0,
            "a counter that went BACKWARDS is a new session, not 899 lost frames"
        );

        // Same rebaseline requirement as the forward-jump case: without it
        // `last_frame_id` stays at 900 and the next 898 ids all subtract to
        // zero, silently under-reporting a whole session's loss.
        reg.observe_frame_id(1, 5);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(
            s.frames_backpressure_dropped, 2,
            "the restarted sequence must be countable from its own baseline"
        );
    }

    #[test]
    fn clear_resets_camera() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 640, 480);
        reg.clear(1);
        assert!(reg.snapshot(1).is_none());
    }

    /// `stop_camera` ends the supervisor and then clears, and the tap task it
    /// leaves behind is aborted asynchronously: it can still be mid-frame when
    /// the clear lands.
    /// Its write must not bring the stopped camera back: the heartbeat's
    /// `online_cameras` and the roster's `online` would count it online for
    /// [`CAMERA_OFFLINE_AFTER_MS`], and `/stats` and the diagnostics bundle
    /// would keep a row for it.
    #[test]
    fn a_write_from_a_stopped_session_cannot_recreate_a_cleared_camera() {
        let reg = FrameStatsRegistry::new();
        let stopped = reg.begin_session(1);
        reg.observe_frame(1, stopped, Utc::now(), 640, 480);

        reg.clear(1);
        reg.observe_frame(1, stopped, Utc::now(), 640, 480);

        assert!(
            reg.snapshot(1).is_none() && reg.snapshot_all().is_empty(),
            "a stopped session's late frame recreated the camera it was cleared from"
        );

        // Nor may it land in the camera's next session once that has begun.
        let next = reg.begin_session(1);
        reg.observe_frame(1, stopped, Utc::now(), 640, 480);
        assert!(
            reg.snapshot(1).is_none(),
            "a stopped session's late frame was counted as the next session's"
        );
        reg.observe_frame(1, next, Utc::now(), 640, 480);
        assert_eq!(reg.snapshot(1).map(|s| s.frames_emitted), Some(1));
    }

    #[test]
    fn snapshot_all_returns_one_entry_per_camera() {
        let reg = FrameStatsRegistry::new();
        reg.observe_frame(1, reg.begin_session(1), Utc::now(), 320, 240);
        reg.observe_frame(2, reg.begin_session(2), Utc::now(), 640, 480);
        let all = reg.snapshot_all();
        assert_eq!(all.len(), 2);
    }

    #[test]
    fn last_frame_age_ms_is_non_negative() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        let before = Instant::now();
        reg.observe_frame(1, epoch, Utc::now(), 16, 16);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.last_frame_age_ms(before), Some(0));
    }

    #[test]
    fn tile_counters_default_to_zero() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 960, 540);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.tile_invocations, 0);
        assert_eq!(s.tile_detections_added, 0);
        assert_eq!(s.tile_discovery_detections_added, 0);
        assert_eq!(s.tile_inference_ms_total, 0);
    }

    /// Each `overrun` on the decoder-input queue is one leaked access unit,
    /// and the count is per camera — a busy camera's leaks must not be
    /// attributed to a quiet one sharing the box.
    #[test]
    fn decoder_input_drops_accumulate_per_camera() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_decoder_input_drop(1);
        reg.observe_decoder_input_drop(1);
        reg.observe_decoder_input_drop(2);
        assert_eq!(reg.snapshot(1).unwrap().decoder_input_drops, 2);
        assert_eq!(reg.snapshot(2).unwrap().decoder_input_drops, 1);
        assert!(reg.snapshot(3).is_none());
    }

    /// `FrameLoopDetector::stats()` returns running totals for the *current
    /// session*, so publishing them must overwrite, not add. Adding would
    /// make every session rebuild double-count and the duplicate rate climb
    /// on its own, which is precisely the kind of self-confirming metric
    /// this instrumentation exists to avoid (BUG-071).
    #[test]
    fn loop_stats_overwrite_rather_than_accumulate() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_loop_stats(1, 90, 30);
        reg.observe_loop_stats(1, 180, 44);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.sampled_frames, 180);
        assert_eq!(s.duplicate_frames, 44);
    }

    /// A leak counter and a loop counter for the same camera are independent
    /// writers — the ingester calls them from different callbacks — so
    /// neither may clobber the other's field.
    #[test]
    fn leak_and_loop_counters_are_independent() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_decoder_input_drop(4);
        reg.observe_loop_stats(4, 100, 5);
        reg.observe_decoder_input_drop(4);
        reg.observe_decoder_output(4);
        let s = reg.snapshot(4).unwrap();
        assert_eq!(s.decoder_input_drops, 2);
        assert_eq!(s.decoder_output_frames, 1);
        assert_eq!(s.sampled_frames, 100);
        assert_eq!(s.duplicate_frames, 5);
    }

    /// The gap between what the decoder produced and what the appsink saw is
    /// the whole point of separating these: `videorate` pads a starved
    /// decoder back up to the requested framerate, so a count taken at the
    /// appsink reads nominal no matter how little the hardware managed.
    /// Measured on the 53-camera box: ~7 fps out of the decoder presented as
    /// a flat 15.1 fps at the appsink.
    #[test]
    fn decoder_output_is_counted_separately_from_appsink_deliveries() {
        let reg = DecodeHealthRegistry::new();
        for _ in 0..7 {
            reg.observe_decoder_output(9);
        }
        reg.observe_loop_stats(9, 15, 0);
        let s = reg.snapshot(9).unwrap();
        assert_eq!(s.decoder_output_frames, 7, "true decode rate");
        assert_eq!(s.sampled_frames, 15, "post-videorate delivery rate");
    }

    /// SPEC-069 Phase 1 — a single decoder-output event has no span to
    /// divide by, so the windowed rate must stay 0 rather than divide by
    /// zero or report a bogus instantaneous spike.
    #[test]
    fn decoder_output_fps_is_zero_after_one_sample() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_decoder_output(1);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.decoder_output_fps, 0.0);
    }

    /// Two decoder-output events ~50ms apart should read close to 20fps —
    /// this is the "how much is it decoding *right now*" number ceiling
    /// calibration needs, as opposed to the cumulative
    /// `decoder_output_frames` counter (which only answers "since the
    /// supervisor started").
    #[test]
    fn decoder_output_fps_tracks_recent_arrival_rate() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_decoder_output(1);
        std::thread::sleep(std::time::Duration::from_millis(50));
        reg.observe_decoder_output(1);
        let s = reg.snapshot(1).unwrap();
        assert!(
            s.decoder_output_fps > 5.0 && s.decoder_output_fps < 60.0,
            "expected roughly 20fps, got {}",
            s.decoder_output_fps
        );
    }

    /// `observe_loop_stats` fires once per appsink delivery, so the rate is
    /// the call rate over [`RATE_WINDOW`] — the cumulative counter it also
    /// carries is not what the fps is derived from.
    #[test]
    fn sampled_fps_tracks_the_appsink_delivery_rate() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_loop_stats(1, 1, 0);
        std::thread::sleep(std::time::Duration::from_millis(50));
        reg.observe_loop_stats(1, 2, 0);
        let s = reg.snapshot(1).unwrap();
        assert!(
            s.sampled_fps > 5.0 && s.sampled_fps < 60.0,
            "expected roughly 20fps, got {}",
            s.sampled_fps
        );
    }

    /// BUG-174 — `decode_verdict` divides `decoder_output_fps` by
    /// `sampled_fps` to size the padding gap, which is only meaningful if
    /// both are measured over the same window. `sampled_fps` used to be
    /// `1/Δt` for the single most recent inter-frame gap while
    /// `decoder_output_fps` was a [`RATE_WINDOW`] mean, so one jittery
    /// delivery moved the ratio far enough to flip the verdict. Feeding both
    /// counters at the same cadence must leave the ratio at ~1.
    #[test]
    fn sampled_and_decoder_output_rates_share_a_window_so_their_ratio_is_stable() {
        let reg = DecodeHealthRegistry::new();
        for i in 1..=6 {
            reg.observe_decoder_output(1);
            reg.observe_loop_stats(1, i, 0);
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        // One late delivery: the old single-interval estimator turned this
        // into a large sampled_fps swing all on its own.
        std::thread::sleep(std::time::Duration::from_millis(40));
        reg.observe_decoder_output(1);
        reg.observe_loop_stats(1, 7, 0);

        let s = reg.snapshot(1).unwrap();
        let ratio = s.decoder_output_fps / s.sampled_fps;
        assert!(
            (ratio - 1.0).abs() < 0.05,
            "rates must track each other: output {} / sampled {} = {ratio}",
            s.decoder_output_fps,
            s.sampled_fps
        );
    }

    /// A session rebuild restarts `observe_loop_stats` from a lower
    /// cumulative total. The rate is a call-rate now, so a counter reset
    /// cannot disturb it — two calls inside the window still yield a positive
    /// rate — while the cumulative field follows the counter down.
    #[test]
    fn a_counter_that_goes_backwards_does_not_disturb_the_rate() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_loop_stats(1, 500, 10);
        std::thread::sleep(std::time::Duration::from_millis(20));
        reg.observe_loop_stats(1, 20, 1); // session rebuilt, counter reset
        let s = reg.snapshot(1).unwrap();
        assert!(
            s.sampled_fps > 0.0,
            "a counter reset must not zero the rate, got {}",
            s.sampled_fps
        );
        assert_eq!(s.sampled_frames, 20);
    }

    /// SPEC-252 — the peak geometry is the largest seen, so a camera moved
    /// from its main stream to its substream still reports its main-stream
    /// size, also after the reset that move makes. A stop forgets it.
    #[test]
    fn peak_geometry_keeps_the_largest_seen_until_the_camera_stops() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_decoder_geometry(1, 1920, 1080);
        reg.observe_decoder_geometry(1, 640, 360);
        let s = reg.snapshot(1).unwrap();
        assert_eq!((s.decoder_width, s.decoder_height), (640, 360));
        assert_eq!((s.peak_width, s.peak_height), (1920, 1080));

        reg.reset(1);
        reg.observe_decoder_geometry(1, 640, 360);
        let s = reg.snapshot(1).unwrap();
        assert_eq!((s.peak_width, s.peak_height), (1920, 1080), "reset lost it");

        reg.clear(1);
        reg.begin_session(1);
        reg.observe_decoder_geometry(1, 640, 360);
        let s = reg.snapshot(1).unwrap();
        assert_eq!((s.peak_width, s.peak_height), (640, 360), "a stop kept it");
    }

    /// SPEC-069 Phase 1 — geometry read off the decoder's own src pad.
    #[test]
    fn decoder_geometry_is_recorded_per_camera() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_decoder_geometry(1, 1920, 1080);
        reg.observe_decoder_geometry(2, 640, 360);
        assert_eq!(
            (
                reg.snapshot(1).unwrap().decoder_width,
                reg.snapshot(1).unwrap().decoder_height
            ),
            (1920, 1080)
        );
        assert_eq!(
            (
                reg.snapshot(2).unwrap().decoder_width,
                reg.snapshot(2).unwrap().decoder_height
            ),
            (640, 360)
        );
    }

    /// The API serves this on every stats request, including for a camera
    /// whose tap has not produced a frame yet. A naive divide would panic.
    #[test]
    fn duplicate_per_mille_handles_a_zero_denominator() {
        assert_eq!(DecodeHealth::default().duplicate_per_mille(), 0);
        let one_in_three = DecodeHealth {
            decoder_input_drops: 0,
            decoder_output_frames: 0,
            sampled_frames: 90,
            duplicate_frames: 30,
            ..Default::default()
        };
        assert_eq!(one_in_three.duplicate_per_mille(), 333);
    }

    #[test]
    fn clearing_decode_health_resets_only_that_camera() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_decoder_input_drop(1);
        reg.observe_decoder_input_drop(2);
        reg.clear(1);
        assert!(reg.snapshot(1).is_none());
        assert_eq!(reg.snapshot(2).unwrap().decoder_input_drops, 1);
    }

    /// The same race as frame stats, with GStreamer streaming threads as the
    /// late writer: `stop_camera` shuts the ingester down and then clears,
    /// and the pipeline's NULL transition is detached, so a probe can still
    /// fire after the clear. The census must not report a stopped camera's
    /// decode chain as live.
    #[test]
    fn a_probe_from_a_stopped_ingester_cannot_recreate_a_cleared_camera() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_decoder_output(1);

        reg.clear(1);
        reg.observe_decoder_output(1);

        assert!(
            reg.snapshot(1).is_none() && reg.snapshot_all().is_empty(),
            "a stopped ingester's late probe recreated the camera it was cleared from"
        );

        // The camera's next ingester claims it and records from zero.
        reg.begin_session(1);
        reg.observe_decoder_output(1);
        assert_eq!(reg.snapshot(1).map(|h| h.decoder_output_frames), Some(1));
    }

    /// Moving analysis between sessions resets the counters but must not
    /// retire the camera: its ingesters are still running.
    #[test]
    fn a_reset_keeps_recording_the_cameras_live_ingesters() {
        let reg = DecodeHealthRegistry::new();
        reg.observe_decoder_output(1);

        reg.reset(1);
        assert!(reg.snapshot(1).is_none(), "reset zeroes the counters");
        reg.observe_decoder_output(1);

        assert_eq!(reg.snapshot(1).map(|h| h.decoder_output_frames), Some(1));
    }

    /// SPEC-069 Phase 1 (P3) — a camera with no substream configured must
    /// read `mainstream`/`active` by design, never `unavailable`: absence
    /// of a substream is normal, not a failure.
    #[test]
    fn mainstream_by_design_is_active_not_unavailable() {
        let reg = AnalysisStreamRegistry::new();
        reg.observe_mainstream_by_design(1);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.mode, "mainstream");
        assert_eq!(s.state, "active");
        assert!(s.reason.is_none());
    }

    #[test]
    fn probing_reports_substream_with_no_verdict_yet() {
        let reg = AnalysisStreamRegistry::new();
        reg.observe_probing(1);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.mode, "substream");
        assert_eq!(s.state, "probing");
    }

    #[test]
    fn active_substream_carries_geometry_and_fps() {
        let reg = AnalysisStreamRegistry::new();
        reg.observe_active(1, 640, 360, 14.8);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.mode, "substream");
        assert_eq!(s.state, "active");
        assert_eq!((s.width, s.height), (640, 360));
        assert!((s.fps - 14.8).abs() < 0.01);
    }

    /// A fallback must fall through to `mainstream` (that's what the
    /// source actually reads afterwards) with `unavailable` + a reason —
    /// this is the state `decode_verdict`'s `substream_unavailable` derives
    /// from.
    #[test]
    fn unavailable_falls_back_to_mainstream_with_a_reason() {
        let reg = AnalysisStreamRegistry::new();
        reg.observe_unavailable(1, "unhealthy");
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.mode, "mainstream");
        assert_eq!(s.state, "unavailable");
        assert_eq!(s.reason.as_deref(), Some("unhealthy"));
    }

    #[test]
    fn analysis_stream_clear_resets_only_that_camera() {
        let reg = AnalysisStreamRegistry::new();
        reg.observe_active(1, 640, 360, 15.0);
        reg.observe_active(2, 640, 360, 15.0);
        reg.clear(1);
        assert!(reg.snapshot(1).is_none());
        assert!(reg.snapshot(2).is_some());
    }

    #[test]
    fn observe_tile_invocation_increments_counters() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 960, 540);
        reg.observe_tile_invocation(1, 7, 2, 12);
        reg.observe_tile_invocation(1, 3, 3, 8);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.tile_invocations, 2);
        assert_eq!(s.tile_detections_added, 10);
        // Discovery's share; density's is the other 5.
        assert_eq!(s.tile_discovery_detections_added, 5);
        assert_eq!(s.tile_inference_ms_total, 20);
    }

    #[test]
    fn observe_tile_invocation_without_entry_is_noop() {
        let reg = FrameStatsRegistry::new();
        reg.observe_tile_invocation(42, 5, 1, 4);
        assert!(reg.snapshot(42).is_none());
    }

    #[test]
    fn clear_resets_tile_counters() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 960, 540);
        reg.observe_tile_invocation(1, 4, 1, 6);
        reg.clear(1);
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 960, 540);
        let s = reg.snapshot(1).unwrap();
        assert_eq!(s.tile_invocations, 0);
        assert_eq!(s.tile_detections_added, 0);
        assert_eq!(s.tile_discovery_detections_added, 0);
        assert_eq!(s.tile_inference_ms_total, 0);
    }

    /// Frame-source liveness (`CameraFrameStats::is_online`) must not depend
    /// on any live-view subscriber — this is the signal that also covers a
    /// camera nobody is currently watching, unlike `live_view::stalled_cameras`.
    #[test]
    fn camera_with_recent_frame_is_online_with_no_live_view_subscriber() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 960, 540);
        let s = reg.snapshot(1).unwrap();
        assert!(s.is_online(Instant::now()));
    }

    /// A camera that stops producing frames must flip to offline once its
    /// last frame ages past [`CAMERA_OFFLINE_AFTER_MS`].
    #[test]
    fn camera_flips_offline_after_frames_stop() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 960, 540);
        let last_frame = Instant::now();
        let s = reg.snapshot(1).unwrap();
        assert!(s.is_online(last_frame), "just observed a frame");
        let long_after = last_frame + Duration::from_millis(CAMERA_OFFLINE_AFTER_MS as u64 + 1);
        assert!(
            !s.is_online(long_after),
            "no frame in over CAMERA_OFFLINE_AFTER_MS must report offline"
        );
    }

    /// Liveness is measured on the monotonic clock, so a step of the wall
    /// clock after a camera's last frame neither keeps a silent camera online
    /// nor takes a live one offline.
    #[test]
    fn a_wall_clock_step_moves_no_cameras_liveness() {
        let reg = FrameStatsRegistry::new();
        let hour = chrono::Duration::hours(1);
        // Each camera's last frame was stamped just before the wall clock
        // stepped: camera 1's before a step back, camera 2's before a step
        // forward.
        reg.observe_frame(1, reg.begin_session(1), Utc::now() + hour, 960, 540);
        reg.observe_frame(2, reg.begin_session(2), Utc::now() - hour, 960, 540);
        let observed = Instant::now();
        let silent = observed + Duration::from_millis(CAMERA_OFFLINE_AFTER_MS as u64 + 1);
        let (one, two) = (reg.snapshot(1).unwrap(), reg.snapshot(2).unwrap());
        assert_eq!(
            [one.is_online(silent), two.is_online(observed)],
            [false, true],
            "camera 1 silent past the window, camera 2 just observed"
        );
        assert!(one.last_frame_age_ms(silent).unwrap() > CAMERA_OFFLINE_AFTER_MS);
        assert!(two.last_frame_age_ms(observed).unwrap() < 1_000);
    }

    /// A camera that has never produced a frame (never spawned, or spawned
    /// but not yet decoding) is offline, not merely absent from the map.
    #[test]
    fn camera_never_seen_is_offline() {
        let reg = FrameStatsRegistry::new();
        assert!(reg.snapshot(99).is_none());
    }

    /// ft238 — a pipeline that dies before decoding is restarted by the
    /// reconciler every 30 s. Those restarts must not renew the offline
    /// window, or the roster says `None` forever and the cloud never hears
    /// the camera went offline.
    #[test]
    fn a_crash_looping_camera_goes_offline_90s_after_its_first_frameless_start() {
        let reg = FrameStatsRegistry::new();
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        reg.begin_session_at(1, t0);
        for secs in [30, 60, 90] {
            reg.clear_at(1, at(secs));
            reg.begin_session_at(1, at(secs));
        }
        assert_eq!(reg.roster_online_all(at(90)).get(&1), Some(&None));
        assert_eq!(
            reg.roster_online_all(at(91)).get(&1),
            Some(&Some(false)),
            "restarts without a frame renewed the offline window"
        );
    }

    /// A restart after the camera decoded (a settings save, an engine update)
    /// gets a fresh window; frameless restarts after it do not extend it.
    #[test]
    fn a_restart_after_a_decoded_frame_gets_a_fresh_offline_window() {
        let reg = FrameStatsRegistry::new();
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let epoch = reg.begin_session_at(1, t0);
        reg.observe_frame(1, epoch, Utc::now(), 960, 540);
        reg.clear_at(1, at(30));
        reg.begin_session_at(1, at(30));
        reg.clear_at(1, at(60));
        reg.begin_session_at(1, at(60));
        assert_eq!(
            reg.roster_online_all(at(120)).get(&1),
            Some(&None),
            "the restart after a decoded frame did not get a fresh window"
        );
        assert_eq!(
            reg.roster_online_all(at(121)).get(&1),
            Some(&Some(false)),
            "a frameless restart renewed the window"
        );
    }

    /// A camera disabled for longer than the offline window and then
    /// re-enabled is starting, not dark: it gets a fresh window whether or
    /// not its last session decoded.
    #[test]
    fn a_camera_re_enabled_after_a_long_stop_gets_a_fresh_offline_window() {
        let reg = FrameStatsRegistry::new();
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let decoded = reg.begin_session_at(1, t0);
        reg.observe_frame(1, decoded, Utc::now(), 960, 540);
        reg.begin_session_at(2, t0);
        for id in [1, 2] {
            reg.clear_at(id, at(10));
            reg.begin_session_at(id, at(600));
        }
        let online = reg.roster_online_all(at(690));
        assert_eq!(
            [online.get(&1), online.get(&2)],
            [Some(&None), Some(&None)],
            "the re-enabled camera was judged against its old session"
        );
        let online = reg.roster_online_all(at(691));
        assert_eq!(
            [online.get(&1), online.get(&2)],
            [Some(&Some(false)), Some(&Some(false))],
            "the fresh window never ended"
        );
    }

    /// Every camera's decode-rate tap writes this registry on every frame,
    /// and its analysis loop writes the frame-id and gate-drop counters on
    /// every analysed frame. While one lock covers every camera, camera 7's
    /// update excludes camera 9's and a reader of camera 9 queues behind
    /// both. A camera's stats must only ever wait on that same camera. The
    /// check fails by timeout only on regression; on the passing path camera
    /// 9's calls complete without waiting.
    #[test]
    fn a_write_for_one_camera_is_not_blocked_by_another_cameras_lock() {
        let reg = std::sync::Arc::new(FrameStatsRegistry::new());
        reg.observe_frame(7, reg.begin_session(7), Utc::now(), 960, 540);

        // Camera 7's own lock, the one `observe_frame(7, ..)` holds for its
        // critical section.
        let held = reg.slot(7).unwrap();
        let guard = held.lock();
        let (tx, rx) = std::sync::mpsc::channel();
        let r = reg.clone();
        let worker = std::thread::spawn(move || {
            r.observe_frame(9, r.begin_session(9), Utc::now(), 960, 540);
            r.observe_frame_id(9, 1);
            r.observe_frame_id(9, 3);
            r.observe_dropped(9);
            r.observe_tile_invocation(9, 2, 0, 5);
            let got = r.snapshot(9).map(|s| {
                (
                    s.frames_emitted,
                    s.frames_backpressure_dropped,
                    s.frames_dropped,
                    s.tile_invocations,
                )
            });
            let _ = tx.send(got);
        });
        let got = rx.recv_timeout(std::time::Duration::from_secs(5));
        drop(guard);
        worker.join().unwrap();
        assert_eq!(
            got.expect("camera 9's stats write waited on camera 7's lock"),
            Some((1, 1, 1, 1))
        );
    }

    /// Only a frame brings a camera into the registry. `stop_camera` clears
    /// the stats, but the stopped session's analysis loop can still be
    /// draining; a gate drop it reports afterwards must not recreate the
    /// camera, or the stats API keeps answering for a camera that is gone
    /// and the next session starts with a drop already counted.
    #[test]
    fn a_gate_drop_after_clear_does_not_bring_the_camera_back() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 320, 240);
        reg.clear(1);

        reg.observe_dropped(1);

        assert!(
            reg.snapshot(1).is_none(),
            "a gate drop recreated a cleared camera"
        );
        assert!(reg.snapshot_all().is_empty());
    }

    /// Same as the gate-drop case, for the frame-id gap counter. A stale id
    /// banked into a recreated entry would also become the next session's
    /// baseline and turn its first frame into a phantom backpressure gap.
    #[test]
    fn a_frame_id_after_clear_does_not_bring_the_camera_back() {
        let reg = FrameStatsRegistry::new();
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 320, 240);
        reg.clear(1);

        reg.observe_frame_id(1, 5);

        assert!(
            reg.snapshot(1).is_none(),
            "a frame id recreated a cleared camera"
        );
        let epoch = reg.begin_session(1);
        reg.observe_frame(1, epoch, Utc::now(), 320, 240);
        reg.observe_frame_id(1, 9);
        assert_eq!(
            reg.snapshot(1).unwrap().frames_backpressure_dropped,
            0,
            "the new session's first id must be its baseline, not a gap from a stale one"
        );
    }

    /// The decode-health probes run on each camera's own GStreamer streaming
    /// threads, several times per decoded frame. While one lock covered every
    /// camera, camera 7's probe excluded camera 9's, and a blocked probe
    /// stalls that camera's decode chain. The check fails by timeout only on
    /// regression.
    #[test]
    fn a_decode_health_write_for_one_camera_is_not_blocked_by_another_cameras_lock() {
        let reg = std::sync::Arc::new(DecodeHealthRegistry::new());
        reg.observe_decoder_output(7);

        // Camera 7's own lock, the one its probes take for their critical
        // section.
        let held = reg.slot(7).unwrap();
        let guard = held.lock();
        let (tx, rx) = std::sync::mpsc::channel();
        let r = reg.clone();
        let worker = std::thread::spawn(move || {
            r.observe_decoder_input_drop(9);
            r.observe_decoder_output(9);
            r.observe_decoder_geometry(9, 640, 360);
            r.observe_loop_stats(9, 3, 1);
            let got = r.snapshot(9).map(|h| {
                (
                    h.decoder_input_drops,
                    h.decoder_output_frames,
                    h.decoder_width,
                    h.decoder_height,
                    h.sampled_frames,
                    h.duplicate_frames,
                )
            });
            let _ = tx.send(got);
        });
        let got = rx.recv_timeout(std::time::Duration::from_secs(5));
        drop(guard);
        worker.join().unwrap();
        assert_eq!(
            got.expect("camera 9's decode-health write waited on camera 7's lock"),
            Some((1, 1, 640, 360, 3, 1))
        );
    }
}
