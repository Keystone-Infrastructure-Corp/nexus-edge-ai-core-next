//! GStreamer-backed clip recorder — M2.1 Stage B (PR B2 + B8 refactor).
//!
//! Per-clip pipeline lifecycle (post-B8 — single RTSP connection per
//! camera, fed by [`PreRollIngester`]):
//!
//! ```text
//!   appsrc name=src is-live=true format=time do-timestamp=false
//!     ! h264parse config-interval=0
//!     ! mp4mux fragment-duration=5000 streamable=true faststart=true
//!     ! filesink location=/var/lib/nexus/clips/cam1/...mp4
//! ```
//!
//! `config-interval=0` (trust the source) is critical: the upstream
//! [`PreRollIngester`] already runs its own h264parse and emits
//! source-natural byte-stream with SPS+PPS in front of every IDR
//! (true for every modern IP camera we've tested — InSight, Reolink,
//! mediamtx loopbacks). If this h264parse uses `config-interval=-1`
//! ("insert SPS+PPS before every IDR") it DOUBLES the parameter sets
//! to `[AUD, SPS, PPS, SPS, PPS, IDR]`. The duplicated SPS/PPS look
//! like the start of a NEW access unit to the parser's own framing
//! logic; the synthetic AU inherits no PTS from the source buffer,
//! and mp4mux silently rejects every PTS-less buffer with the
//! cryptic `error: Buffer has no PTS.` (gstqtmux.c:5927). The on-
//! disk file ends at 864 bytes (ftyp+moov stub) and the bus error
//! at EOS is the generic `Could not multiplex stream.` with no
//! further context. Diagnose with `GST_DEBUG=qtmux:5,h264parse:4`.
//!
//! Same-PTS sample coalescing ([`coalesce_same_pts`]): some IP
//! cameras (the InSight at `192.168.1.66` on our bench, both
//! `stream1` and `stream2`) emit access units the upstream
//! [`PreRollIngester`]'s h264parse splits into TWO appsink
//! emissions sharing one PTS — one tiny buffer carrying just
//! `[AUD, SEI]` (~35 bytes) and a second carrying the actual
//! `[slice ...]` payload. The recorder's h264parse sees these as
//! two separate AUs; it emits the first to mp4mux as a 35-byte
//! buffer WITH NO PTS (because the AU it represents is incomplete
//! until the slice arrives) which mp4mux flags as
//! `Sample with zero duration ... due to missing or backward
//! timestamps`. The very next valid buffer then trips the
//! `Buffer has no PTS` error against the cached previous buffer
//! and the whole clip dies at 864 bytes. We re-aggregate by
//! buffering any sample whose PTS equals the pending sample's PTS
//! and concatenating their byte-stream data into one push — both
//! in the snapshot pre-push pass and in the live pump. mp4mux
//! sees one PTS-bearing AU per frame and writes a healthy clip.
//! Live-pump pending buffers are flushed on a 200 ms inactivity
//! timer so a stalled stream can't strand the very last AU.
//!
//! At [`ClipRecorder::open`]:
//!
//!   1. Build the appsrc-headed mp4 writer and start it Playing.
//!   2. Snapshot the camera's pre-roll ring buffer
//!      ([`PreRollIngester::snapshot`]) and push every sample into
//!      appsrc. The first sample is always a keyframe (the ring
//!      buffer guarantees GOP alignment); we use it as the t=0
//!      anchor and rebase all PTS/DTS to start at zero so mp4mux
//!      writes a sane track timeline.
//!   3. Subscribe to the ingester's live broadcast channel; spawn an
//!      async pump that forwards every new live sample into appsrc
//!      until close() fires (or the recorder is dropped).
//!
//! At [`ClipRecorder::close`]:
//!
//!   1. Signal the live pump to stop and wait for it to drain.
//!   2. Send EOS into appsrc → flows through h264parse → mp4mux
//!      finalises moov → filesink closes the file.
//!   3. Wait on bus for EOS message (or 5s timeout) and null the
//!      pipeline.
//!   4. stat() the resulting file, stamp `ended_at` / `duration_ms`
//!      / `size_bytes` on the `motion_clips` row.
//!
//! Hard invariants:
//!
//! * **One RTSP connection per camera, lifetime = process lifetime.**
//!   The per-clip rtspsrc of pre-B8 is gone; all NAL traffic comes
//!   in via the always-on [`PreRollIngester`]. This avoids the
//!   re-handshake stutter at every clip open and means cheap
//!   cameras (4-connection limits) don't get hammered.
//! * **No re-encode.** appsrc receives byte-stream H.264 from the
//!   ingester; mp4mux just wraps it.
//! * **Pre-roll prepended.** Every clip starts with the ring
//!   buffer's snapshot — typically ~5s of footage from BEFORE the
//!   triggering motion event. `pre_roll_secs=0` produces an empty
//!   snapshot and the recording starts at the first live sample,
//!   matching pre-B8 behaviour.
//! * **Fragmented mp4** so a kill-mid-write leaves a partially-
//!   readable file.
//! * **Codec is `h264`, container is `mp4`** stamped on the row.
//! * **Refused on panic.** Same semantics as `StubClipRecorder`: the
//!   watermark sampler flips `set_panic(true)` when the disk is hot
//!   and `open()` returns `RecorderError::Refused`.
//!
//! Per-camera ingester resolution: the recorder is constructed with
//! a snapshot of `HashMap<CameraId, Arc<PreRollIngester>>` from the
//! engine boot, but the map is wrapped in a `parking_lot::RwLock` so
//! the engine's `config.changed` reconciler can add / remove
//! per-camera ingesters live via [`Self::add_camera_ingester`] and
//! [`Self::remove_camera_ingester`]. A camera that wasn't reconciled
//! in (e.g. ingester build error) still triggers a `Refused` with a
//! one-shot warn log at `open()` time.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app::{AppSrc, AppStreamType};
use nexus_config::AlertClipsConfig;
use nexus_store::{AlertClipId, ClipClose, ClipDamage, ClipId, NewAlertClip, NewClip, Store};
use nexus_types::{CameraId, CodecKind};
use parking_lot::{Mutex as PlMutex, RwLock as PlRwLock};
use tokio::fs;
use tokio::sync::{broadcast, oneshot, watch, Mutex, Notify, OwnedSemaphorePermit, Semaphore};
use tracing::{debug, error, info, warn};

use crate::alert_clip::{
    alert_clip_inflight_path, alert_clip_rel_path, encode_alert_clip, trim_preroll, BoxFrame,
    BoxTimeline, BurnBox,
};
use crate::preroll::NalSample;
use crate::preroll_ingester::PreRollIngester;
use crate::recorder::{ClipFinal, ClipHandle, ClipMeta, ClipRecorder, OpenClip, RecorderError};
use crate::recording_health::{
    RecordingAttempt, RecordingDegradation, RecordingHealthRegistry, RecordingKind,
};
use crate::source::gst_init;

/// How long to wait for the per-clip pipeline to drain after we send
/// EOS at close time. 5s is generous; in practice mp4mux flushes in
/// well under a second once it sees EOS at the appsrc head.
const EOS_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// How often `shutdown` looks for a clip an in-flight open registered while
/// another owned task is still running.
const SHUTDOWN_POLL: Duration = Duration::from_millis(50);

/// How long `shutdown` gives its last attempt at the clips it could not
/// finalize, inside the engine's 15 s recorder shutdown budget.
const SHUTDOWN_FINALIZE_TIMEOUT: Duration = Duration::from_secs(5);

/// Failed attempts at finalizing a clip, its close included, for which
/// [`ClipRecorder::drain_camera`] keeps its camera stopping (SPEC-088).
const FINALIZE_DRAINS: u32 = 3;

/// A clip whose close could not finalize it retries on its own after this
/// delay, doubled after each failed attempt up to [`FINALIZE_RETRY_MAX`].
const FINALIZE_RETRY_MIN: Duration = Duration::from_secs(5);
const FINALIZE_RETRY_MAX: Duration = Duration::from_secs(300);

/// The delays before each of a clip's own retries, endless.
fn finalize_retry_delays() -> impl Iterator<Item = Duration> {
    std::iter::successors(Some(FINALIZE_RETRY_MIN), |d| {
        Some((*d * 2).min(FINALIZE_RETRY_MAX))
    })
}

/// Recording-health reason of a clip whose close did not finish.
const UNFINALIZED: &str = "recording could not be finalized";

/// Container stamped on every row this recorder writes.
const CONTAINER: &str = "mp4";

pub struct GstClipRecorder {
    recording_health: RecordingHealthRegistry,
    store: Arc<Store>,
    clips_dir: PathBuf,
    /// Per-camera always-on RTSP feed. The recorder is a passive
    /// consumer — it neither opens nor manages the underlying
    /// connection. A None lookup at `open()` triggers a Refused so
    /// the supervisor doesn't end up writing a `motion_clips` row
    /// that points at a never-opened file.
    ///
    /// Wrapped in `parking_lot::RwLock` so the engine's
    /// `config.changed` reconciler can hot-add / hot-remove
    /// ingesters without a restart. Reads (one per `open()`) take
    /// the shared lock; reconciler writes take the exclusive lock.
    /// Contention is negligible: clip opens fire at most a few
    /// times per minute per camera and the reconciler only writes
    /// on admin actions.
    ///
    /// Shared by `Arc` with the engine's WebRTC bridge (see
    /// [`Self::ingester_registry`]) so HD live view resolves the same
    /// map the reconciler mutates. It previously held its own snapshot
    /// and went stale on every restart — see BUG-144.
    ingesters: IngesterRegistry,
    /// Second, substream-only sessions keyed by camera (SPEC-069).
    /// Read by `shared_frame_source` and by the frame sources it hands
    /// out, which take up a session registered after they started, and
    /// by nothing else — in particular never by the clip path, which
    /// resolves its ingester from [`Self::ingesters`] so a clip is always
    /// cut from the main stream's NAL broadcast (invariants I1–I4). Kept
    /// as a separate map rather than a field on the main ingester
    /// precisely so the clip path cannot reach one by accident.
    analysis_ingesters: IngesterRegistry,
    panic: PlMutex<bool>,
    /// Per-clip GStreamer + pump state. Held under a tokio Mutex
    /// because the close path awaits on the pump shutdown and the
    /// bus drain. Shared with the open/close tasks (see [`Writers`]).
    open: Arc<Mutex<HashMap<ClipId, OpenState>>>,
    /// Per open clip, set by its live pump when a sample of another
    /// stream epoch ended the clip's media (#375/#376). Kept out of
    /// [`Self::open`] because the supervisor reads it on every frame.
    epoch_ended: Arc<PlRwLock<HashMap<ClipId, Arc<AtomicBool>>>>,
    /// Clips whose writer was finalized but whose row step failed, kept
    /// until a retry completes it, whoever awaited the close (SPEC-088).
    unfinalized: Arc<PlMutex<HashMap<ClipId, Unfinalized>>>,
    /// Per open clip, the media its writer has pushed so far in ms, retained
    /// pre-roll included (SPEC-089 minimum-duration hold). Set by the open
    /// and its live pump; read by [`ClipRecorder::inflight_media_ms`].
    media_written: Arc<PlRwLock<HashMap<ClipId, Arc<AtomicU64>>>>,
    /// Every running open/close task holds a receiver; `shutdown` waits
    /// on `closed()` until none is left (SPEC-088 Z-4).
    in_flight: watch::Sender<()>,
    /// [`Self::in_flight`] per camera: every running open/close task of the
    /// camera holds a receiver too, and `drain_camera` waits on `closed()`
    /// until none is left (SPEC-088 Z-4).
    camera_in_flight: PlMutex<HashMap<CameraId, watch::Sender<()>>>,
    /// Set when `shutdown` begins. Every open checks it before its writer
    /// starts, so none starts that shutdown cannot see (SPEC-088 Z-4).
    shutting_down: Arc<PlMutex<bool>>,
    /// M2.2: optional bus for publishing `CLIP_CLOSED` so the cold
    /// replicator can pick up new clips event-driven instead of
    /// waiting on its 5-min polling backstop. None in tests that
    /// don't care about cold-mirror; the close path skips publish
    /// when None.
    bus: Option<Arc<dyn nexus_bus::Bus>>,
    /// M2.2 Phase 3: optional USB resolver + preferred label. See
    /// [`crate::recorder::effective_clips_dir`] for the routing
    /// truth table. None on resolver disables USB tiering and
    /// every clip lands on the local hot tier. The label handle is
    /// shared with the admin API — see
    /// [`crate::recorder::PreferredUsbLabel`] for the rationale.
    usb_resolver: Option<Arc<dyn crate::recorder::UsbResolver>>,
    preferred_usb_label: crate::recorder::PreferredUsbLabel,
    /// Hardware-decode strategy applied to every per-camera RGB tap
    /// this recorder builds (`add_camera_ingester` /
    /// `resize_camera_rgb_tap`). Defaults to [`DecodeMode::Auto`];
    /// the engine overrides it from `[runtime.decode] mode` via
    /// [`Self::with_decode_mode`].
    decode_mode: crate::decode::DecodeMode,
    /// M-Alert-Clip configuration (defaults disabled). Set via
    /// [`Self::with_alert_clips`]; when disabled every alert-clip
    /// hook below is inert.
    alert_clips_cfg: AlertClipsConfig,
    /// Per-camera rolling box timeline the supervisor feeds via
    /// [`ClipRecorder::push_alert_boxes`]; the builder snapshots it
    /// to burn boxes into the decoded clip. `RwLock` over the map
    /// (rare inserts on first frame per camera), `Mutex` per timeline
    /// (one writer per gated frame, one reader per clip).
    alert_box_timelines: PlRwLock<HashMap<CameraId, Arc<PlMutex<BoxTimeline>>>>,
    /// Per-camera in-flight alert clip, for burst coalescing. Behind
    /// an `Arc` so the spawned builder task can remove its own entry
    /// on completion.
    alert_inflight: Arc<PlMutex<HashMap<CameraId, AlertInflight>>>,
    /// Admission control for alert-clip builds — BUG-168. Holds
    /// [`MAX_CONCURRENT_ALERT_CLIP_BUILDS`] permits; `arm_alert_clip`
    /// takes one with `try_acquire_owned()` and the builder drops it
    /// when it finishes. Coalescing alerts need no permit: they join a
    /// build that already holds one.
    alert_build_slots: Arc<Semaphore>,
    /// Alert clips refused because every build slot was taken
    /// (BUG-168). Reported on the refusal log line so a degrading
    /// feature is visible without inferring it from a restart loop.
    alert_clips_shed: AtomicU64,
    /// Optional wake handle shared with the cold replicator
    /// (M-Alert-Clip cloud delivery). The builder fires `notify_one()`
    /// the moment an alert clip is stamped `ready`, so the replicator
    /// ships it to the cloud immediately instead of waiting up to 5 min
    /// for its polling backstop. `None` (LAN-only / no cloud) leaves
    /// alert clips to the replicator's normal cadence.
    alert_cold_kick: Option<Arc<Notify>>,
    /// Live operator gate mirroring `DeliverySettings.attach_alert_clip`
    /// (M-Alert-Clip). `None` (tests / no engine wiring) means "allowed".
    /// When `Some(false)` the recorder builds no alert clips and stops
    /// feeding the box timeline, so an operator can disable the feature
    /// per-org / per-core from the cloud console's delivery settings
    /// without a restart. AND-gated with the `alert_clips_cfg.enabled`
    /// capability switch; updated by the engine on
    /// `delivery.settings.changed`.
    alert_clip_delivery_gate: Option<Arc<AtomicBool>>,
    /// Decode-health counters for every RGB tap this recorder builds
    /// (`add_camera_ingester` / `resize_camera_rgb_tap`). Shared with the
    /// admin API, which serves them on `GET /v1/cameras/:id/stats`. `None`
    /// in tests and on the no-engine path leaves the ingester uninstrumented.
    decode_health: Option<Arc<crate::stats::DecodeHealthRegistry>>,
    /// SPEC-069 Phase 1 (P3) — analysis-stream status for every camera
    /// this recorder builds a `SharedRtspSource` for. Shared with the
    /// admin API, which serves it on `GET /v1/cameras/:id/stats` as
    /// `analysis_stream`. `None` in tests and on the no-engine path.
    analysis_stream: Option<Arc<crate::stats::AnalysisStreamRegistry>>,
}

struct OpenState {
    ownership: tokio::sync::OwnedRwLockReadGuard<()>,
    health: RecordingAttempt,
    camera_id: CameraId,
    started_at: DateTime<Utc>,
    path: PathBuf,
    /// Hot-tier directory the in-flight + final files live under.
    /// Cached at `open()` so `close()` writes the renamed file in
    /// the same dir even if a USB volume detached mid-recording
    /// (in-flight clips finish where they started).
    effective_dir: PathBuf,
    /// `"local"` or `"usb-<label>"`. Stamped on the row at open and
    /// repeated on the `CLIP_CLOSED` bus event.
    hot_handle: String,
    /// Wire codec captured from the per-camera ingester at
    /// `open()`. Stamped on the `motion_clips` row via
    /// [`CodecKind::base`] (collapses `_plus` vendor SVC labels
    /// to their base) and used by the live pump / coalesce path
    /// to dispatch slice-NAL detection (H.264 NAL header is 1 byte,
    /// H.265 NAL header is 2 bytes).
    codec: CodecKind,
    pipeline: gst::Pipeline,
    appsrc: AppSrc,
    /// Signals the live-pump task to stop forwarding broadcast
    /// samples into appsrc. Sent at the start of `close()` so any
    /// already-in-flight sample finishes before we send EOS.
    pump_stop: Option<oneshot::Sender<()>>,
    /// Handle to the live-pump task. Awaited at `close()` so we know
    /// no further `push_buffer()` calls are racing the EOS we send,
    /// and so we can read back its [`PumpStats`].
    pump_handle: Option<tokio::task::JoinHandle<PumpStats>>,
    /// Media-timeline PTS (ns, rebased so the clip starts at zero) of
    /// the last sample the pre-roll prepend wrote. Used as the clip's
    /// media duration when the live pump never pushed anything.
    preroll_last_written_pts_ns: Option<u64>,
}

/// Handed to the live pump once the pre-roll prepend has finished and
/// the `motion_clips` row exists. Until it arrives the pump buffers
/// live samples rather than pushing them — see [`run_live_pump`].
#[derive(Debug)]
struct PumpGate {
    clip_id: ClipId,
    /// PTS of the last sample the pre-roll prepend pushed. The pump
    /// de-dups against this so a sample straddling the snapshot/live
    /// boundary is not written twice.
    last_pushed_pts: Option<Duration>,
    /// Rebased media PTS (ns) the pre-roll prepend left the timeline at.
    last_written_pts_ns: Option<u64>,
}

/// What the live pump reports back to `close()`.
#[derive(Debug, Default, Clone, Copy)]
struct PumpStats {
    /// Samples the pump never got to push: broadcast overruns plus any
    /// gate-backlog overflow. Non-zero means the recording has holes
    /// and the clip row is stamped `degraded`.
    dropped: u64,
    /// Rebased media PTS (ns) of the last sample pushed into appsrc.
    /// `close()` derives the clip's duration from this instead of the
    /// wall clock.
    last_written_pts_ns: Option<u64>,
}

// gst::Pipeline / AppSrc are Send + Sync by GObject contract, so
// OpenState is auto-Send + auto-Sync.

/// The row step a close could not complete, retried as recorded: the
/// clip's writer is already finalized and is never reopened.
#[derive(Clone)]
enum FinalStep {
    /// A damaged clip's close carries its damage, written with it.
    Close(ClipClose, Option<ClipDamage>),
    Discard {
        media: nexus_store::ClipUnlinkOutcome,
        stills: nexus_store::ClipUnlinkOutcome,
    },
}

impl FinalStep {
    async fn run(&self, store: &Store, clip_id: ClipId) -> Result<(), nexus_store::StoreError> {
        match self {
            FinalStep::Close(close, None) => store.close_clip(clip_id, close).await,
            FinalStep::Close(close, Some(damage)) => {
                store.close_damaged_clip(clip_id, close, damage).await
            }
            FinalStep::Discard { media, stills } => {
                crate::recorder::finish_discard(store, clip_id, *media, *stills).await
            }
        }
    }
}

struct Unfinalized {
    _ownership: tokio::sync::OwnedRwLockReadGuard<()>,
    camera_id: CameraId,
    step: FinalStep,
    /// Failed attempts, the close's included.
    attempts: u32,
    /// A drain's retry is running.
    retrying: bool,
    error: String,
}

/// Per-camera in-flight alert clip, for burst coalescing (M-Alert-Clip).
/// While one exists and its `deadline` hasn't passed, a new alert on the
/// same camera coalesces into it (bumping the deadline) instead of
/// starting a second clip.
struct AlertInflight {
    alert_clip_id: AlertClipId,
    /// Collection deadline as unix milliseconds. The builder collects
    /// the post window until `now >= deadline`; a coalescing alert
    /// bumps it via an atomic store so the single clip spans the burst.
    deadline: Arc<AtomicI64>,
}

/// How many alert-clip builds may be in flight at once, across every
/// camera (BUG-168).
///
/// The coalescing in [`AlertInflight`] is not a bound: it reuses a clip
/// only while its *collection* deadline is open, and the map entry lives
/// until the encode finishes, so the next alert after collection closes
/// arms a second build while the first still encodes. At 29 cameras and
/// `post_secs = 5` that is ~6 arrivals/s against an encode rate no edge
/// box can match, and each build holds its whole window
/// (`Vec<NalSample>`, pre + post at native resolution) plus a software
/// decode and an x264 encode pipeline. Unbounded, that reached ~143
/// concurrent builds and 13.4 GB of anonymous RSS before the cgroup
/// OOM-killed the engine.
///
/// Excess is shed at arm time rather than queued: a waiting builder
/// still holds its window, so queueing is the same exhaustion with more
/// steps. Four leaves room for a burst without letting the encoders take
/// the cores the live pipelines need.
const MAX_CONCURRENT_ALERT_CLIP_BUILDS: usize = 4;

/// The live camera → main-stream ingester map, shared by `Arc` between the
/// clip recorder that mutates it and every other reader of it.
///
/// Holding the `Arc` rather than a cloned `HashMap` is load-bearing: the
/// reconciler tears an ingester down and builds a new one on every restart
/// (URL, detector dims, codec, or `analysis_url` change), so any reader
/// caching its own copy resolves a shut-down session forever after. That is
/// BUG-144.
pub type IngesterRegistry = Arc<PlRwLock<HashMap<CameraId, Arc<PreRollIngester>>>>;

impl GstClipRecorder {
    pub fn new(
        store: Arc<Store>,
        clips_dir: impl AsRef<Path>,
        ingesters: HashMap<CameraId, Arc<PreRollIngester>>,
    ) -> Result<Self, RecorderError> {
        gst_init::ensure()
            .map_err(|e| RecorderError::Io(std::io::Error::other(format!("gst init: {e}"))))?;
        Ok(Self {
            recording_health: RecordingHealthRegistry::default(),
            store,
            clips_dir: clips_dir.as_ref().to_path_buf(),
            ingesters: Arc::new(PlRwLock::new(ingesters)),
            analysis_ingesters: Arc::new(PlRwLock::new(HashMap::new())),
            panic: PlMutex::new(false),
            open: Arc::new(Mutex::new(HashMap::new())),
            epoch_ended: Arc::new(PlRwLock::new(HashMap::new())),
            unfinalized: Arc::new(PlMutex::new(HashMap::new())),
            media_written: Arc::new(PlRwLock::new(HashMap::new())),
            in_flight: watch::channel(()).0,
            camera_in_flight: PlMutex::new(HashMap::new()),
            shutting_down: Arc::new(PlMutex::new(false)),
            bus: None,
            usb_resolver: None,
            preferred_usb_label: crate::recorder::PreferredUsbLabel::default(),
            decode_mode: crate::decode::DecodeMode::default(),
            alert_clips_cfg: AlertClipsConfig::default(),
            alert_box_timelines: PlRwLock::new(HashMap::new()),
            alert_inflight: Arc::new(PlMutex::new(HashMap::new())),
            alert_build_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_ALERT_CLIP_BUILDS)),
            alert_clips_shed: AtomicU64::new(0),
            alert_cold_kick: None,
            alert_clip_delivery_gate: None,
            decode_health: None,
            analysis_stream: None,
        })
    }

    /// Attach a bus so the recorder publishes `topic::CLIP_CLOSED`
    /// on every successful normal-path close. Builder pattern so
    /// existing callsites that don't yet pass a bus keep working.
    pub fn with_bus(mut self, bus: Arc<dyn nexus_bus::Bus>) -> Self {
        self.bus = Some(bus);
        self
    }

    /// Instrument every RGB tap this recorder builds with per-camera decode
    /// health (BUG-071). The engine shares one registry between here and the
    /// admin API.
    pub fn with_decode_health(mut self, registry: Arc<crate::stats::DecodeHealthRegistry>) -> Self {
        self.decode_health = Some(registry);
        self
    }

    /// Publish [`crate::stats::AnalysisStreamStatus`] for every camera's
    /// `SharedRtspSource` (SPEC-069 Phase 1, P3). The engine shares one
    /// registry between here and the admin API.
    pub fn with_analysis_stream(
        mut self,
        registry: Arc<crate::stats::AnalysisStreamRegistry>,
    ) -> Self {
        self.analysis_stream = Some(registry);
        self
    }

    /// The live main-stream ingester map, for readers outside this crate
    /// (the engine's WebRTC bridge). Returns the shared handle, never a
    /// copy — a copy is exactly the BUG-144 defect. Only `analysis_url`
    /// sessions are withheld: they live in a separate map this never
    /// exposes, which is what keeps invariants I2/I3 structural.
    pub fn ingester_registry(&self) -> IngesterRegistry {
        Arc::clone(&self.ingesters)
    }

    /// The camera's SPEC-069 analysis session, while it is live. A
    /// `SharedRtspSource` reads its frames from this session and valves the
    /// main RGB tap off (a new one at once if it has delivered, otherwise
    /// once it does), so the crowd resize rebuilds it beside the main
    /// tap. A session the fallback shut down is not live: the supervisor
    /// reads the main tap again.
    fn live_analysis_ingester(&self, camera_id: CameraId) -> Option<Arc<PreRollIngester>> {
        self.analysis_ingesters
            .read()
            .get(&camera_id)
            .filter(|a| !a.is_shutdown())
            .cloned()
    }

    /// Rebuild one of the camera's RGB taps, the analysis session's or
    /// the main ingester's, at `new_rgb_w x new_rgb_h`. `Ok(false)` when
    /// there is no such tap or it already has those dims.
    fn resize_tap(
        &self,
        analysis: bool,
        camera_id: CameraId,
        new_rgb_w: u32,
        new_rgb_h: u32,
    ) -> Result<bool, RecorderError> {
        let taps: &PlRwLock<HashMap<CameraId, Arc<PreRollIngester>>> = if analysis {
            &self.analysis_ingesters
        } else {
            &self.ingesters
        };
        // Snapshot the existing ingester's identity + connection
        // params under a short read lock so we can drop it before
        // doing the slow PreRollIngester::new_with_rgb call.
        let snapshot = {
            let read = taps.read();
            read.get(&camera_id).map(|ing| {
                (
                    ing.url().to_string(),
                    ing.codec(),
                    ing.pre_roll_secs(),
                    ing.max_fps(),
                    ing.rgb_w(),
                    ing.rgb_h(),
                    ing.has_rgb_tap(),
                    ing.has_delivered(),
                )
            })
        };
        let Some((url, codec, pre_roll_secs, max_fps, cur_w, cur_h, had_rgb, delivered)) = snapshot
        else {
            debug!(
                camera_id,
                new_rgb_w, new_rgb_h, "resize_camera_rgb_tap: no ingester registered"
            );
            return Ok(false);
        };
        if !had_rgb {
            // Ingester was built via `new` (no RGB tap). Resizing it
            // would change observable behaviour for callers that
            // built the legacy path on purpose; refuse instead.
            debug!(
                camera_id,
                "resize_camera_rgb_tap: existing ingester has no RGB tap, skipping"
            );
            return Ok(false);
        }
        if cur_w == new_rgb_w && cur_h == new_rgb_h {
            return Ok(false);
        }
        let new_ing = PreRollIngester::new_with_rgb(
            camera_id,
            url.clone(),
            pre_roll_secs,
            codec,
            self.decode_mode,
            max_fps,
            new_rgb_w,
            new_rgb_h,
            self.decode_health.clone(),
        )
        .map_err(|e| RecorderError::Io(std::io::Error::other(format!("ingester: {e}"))))?;
        // The same stream at new dims: a session that delivered keeps the
        // SPEC-069 start path, and a retry that has not stays unproven.
        if delivered {
            new_ing.mark_delivered();
        }
        let prev = {
            let mut write = taps.write();
            // Copy under the replacement lock so a concurrent pin correction is retained.
            if let Some(existing) = write.get(&camera_id) {
                new_ing.set_codec_pin(existing.codec_pin());
            }
            write.insert(camera_id, new_ing)
        };
        if let Some(prev_ing) = prev {
            // Same justification as the URL-change replace path in
            // `add_camera_ingester`: any stale `SharedRtspSource`
            // clones must NOT keep the previous supervisor
            // reconnecting against the old (now-superseded) RGB
            // dims indefinitely.
            prev_ing.shutdown();
        }
        info!(
            camera_id,
            prev_w = cur_w,
            prev_h = cur_h,
            new_w = new_rgb_w,
            new_h = new_rgb_h,
            analysis,
            "pre-roll ingester RGB tap resized (crowd hysteresis)"
        );
        Ok(true)
    }

    /// M2.2 Phase 3: attach a USB resolver + preferred label so
    /// new clips can be routed to a hot-tier USB volume. Both
    /// arguments are required together. Builder pattern so
    /// existing callsites that don't yet care about USB keep
    /// working unchanged.
    ///
    /// `preferred_label` accepts anything that converts into a
    /// [`crate::recorder::PreferredUsbLabel`] — the engine passes a
    /// shared handle; tests pass a bare `Some("X".to_string())`.
    pub fn with_usb(
        mut self,
        resolver: Arc<dyn crate::recorder::UsbResolver>,
        preferred_label: impl Into<crate::recorder::PreferredUsbLabel>,
    ) -> Self {
        self.usb_resolver = Some(resolver);
        self.preferred_usb_label = preferred_label.into();
        self
    }

    /// Set the hardware-decode strategy for every per-camera RGB tap
    /// this recorder builds. Builder pattern so existing callsites
    /// that don't pass a mode keep the [`DecodeMode::Auto`] default.
    /// The engine wires this from `[runtime.decode] mode`.
    pub fn with_decode_mode(mut self, mode: crate::decode::DecodeMode) -> Self {
        self.decode_mode = mode;
        self
    }

    /// Enable alert-clip building with the given config (M-Alert-Clip).
    /// Builder pattern; the default is disabled, so callsites that
    /// don't pass a config keep today's behaviour (no alert clips).
    pub fn with_alert_clips(mut self, cfg: AlertClipsConfig) -> Self {
        self.alert_clips_cfg = cfg;
        self
    }

    /// Share the cold replicator's wake handle so a freshly-built alert
    /// clip kicks cloud replication immediately (M-Alert-Clip cloud
    /// delivery). Builder pattern; without it alert clips still ship on
    /// the replicator's normal cadence, just with more latency.
    pub fn with_alert_cold_kick(mut self, kick: Arc<Notify>) -> Self {
        self.alert_cold_kick = Some(kick);
        self
    }

    /// Share the live `DeliverySettings.attach_alert_clip` gate so an
    /// operator can disable alert clips per-org / per-core from the
    /// cloud console's delivery settings without a restart
    /// (M-Alert-Clip). Builder pattern; without it alert clips follow
    /// the `alert_clips` config capability alone.
    pub fn with_alert_clip_delivery_gate(mut self, gate: Arc<AtomicBool>) -> Self {
        self.alert_clip_delivery_gate = Some(gate);
        self
    }

    /// Effective alert-clip enablement: the boot capability switch AND
    /// the live operator delivery gate (when wired). A `None` gate
    /// (tests / no engine wiring) is treated as "allowed".
    fn alert_clips_active(&self) -> bool {
        self.alert_clips_cfg.enabled
            && self
                .alert_clip_delivery_gate
                .as_ref()
                .is_none_or(|g| g.load(Ordering::Relaxed))
    }

    /// In-flight path the recorder will write for `(camera_id,
    /// started_at)`. Per M2.1 spec layout — see
    /// [`crate::recorder::inflight_clip_path`]. The file is renamed
    /// to its final `{start_ms}_{duration_ms}.mp4` shape on close.
    pub fn clip_path(&self, camera_id: CameraId, started_at: DateTime<Utc>) -> PathBuf {
        crate::recorder::inflight_clip_path(&self.clips_dir, camera_id, started_at)
    }

    /// Returns the parse-launch description of the recorder
    /// pipeline. Extracted so tests can assert the M2.1 spec
    /// invariant that the recorder is a strict codec passthrough
    /// (no encoder, no raw-video conversion). Keep this aligned
    /// with [`Self::build_pipeline`].
    fn pipeline_desc(location: &Path, codec: CodecKind) -> String {
        let location_safe = location.to_string_lossy().replace('"', "");
        // Codec-specific parser + mp4mux stream-format. `avc` for
        // H.264, `hvc1` for H.265 — both accepted by mp4mux without
        // any other knob changes.
        let (parse, stream_format, caps_name) = match codec.base() {
            "h265" => ("h265parse", "hvc1", "video/x-h265"),
            _ => ("h264parse", "avc", "video/x-h264"),
        };
        // appsrc max-bytes=64 MiB ≈ 128 s headroom at 4 Mbps. The bigger
        // the queue, the longer push_buffer can stay non-blocking under
        // disk stalls, which keeps the upstream broadcast channel from
        // filling up and dropping samples (the most common cause of
        // visibly choppy clips).
        // {parse} config-interval=0 (trust the source). See module
        // docstring: -1 doubles SPS/PPS because the upstream ingester
        // already includes them per-keyframe, which makes mp4mux drop
        // every buffer with "Buffer has no PTS." and the output is
        // an 864-byte ftyp+moov stub.
        format!(
            "appsrc name=src is-live=false format=time do-timestamp=false \
                     stream-type=stream max-bytes=67108864 block=true \
             ! {parse} config-interval=0 \
             ! {caps_name},stream-format={stream_format},alignment=au \
             ! mp4mux fragment-duration=5000 streamable=true faststart=true \
             ! filesink location=\"{location_safe}\" sync=false"
        )
    }

    fn build_pipeline(
        location: &Path,
        codec: CodecKind,
    ) -> Result<(gst::Pipeline, AppSrc), RecorderError> {
        // location came from clips_dir + a deterministic timestamp
        // template; strip embedded `"` before splicing into launch
        // string so a pathological path can't break the parser.
        // appsrc properties:
        //   is-live=false  : we're bulk-feeding from an external
        //                    source, NOT driving the pipeline clock.
        //                    is-live=true would have appsrc reject
        //                    samples whose PTS doesn't align with
        //                    the pipeline's running-time — our PTS
        //                    are rebased from the camera's clock and
        //                    would race the pipeline clock at
        //                    startup, dropping silently.
        //   format=time     : we provide PTS in nanoseconds.
        //   do-timestamp=false : honour our PTS verbatim instead of
        //                        overwriting with the pipeline clock.
        //   block=true      : if the internal queue fills up, block
        //                     the pusher rather than returning Eos.
        //                     Our pump is async on tokio so blocking
        //                     just yields to the runtime.
        //   max-bytes=64M   : ~128s of headroom at 4 Mbps; the live
        //                     pump shouldn't ever hit this in normal
        //                     operation but it bounds memory if
        //                     filesink is slow (full disk). Sized
        //                     deliberately large because any push
        //                     stall propagates back to the broadcast
        //                     channel and starts dropping frames.
        let desc = Self::pipeline_desc(location, codec);
        let pipeline = gst::parse::launch(&desc)
            .map_err(|e| RecorderError::Io(std::io::Error::other(format!("parse::launch: {e}"))))?
            .downcast::<gst::Pipeline>()
            .map_err(|_| {
                RecorderError::Io(std::io::Error::other("downcast Pipeline".to_string()))
            })?;
        let appsrc = pipeline
            .by_name("src")
            .ok_or_else(|| {
                RecorderError::Io(std::io::Error::other("appsrc 'src' not found".to_string()))
            })?
            .downcast::<AppSrc>()
            .map_err(|_| RecorderError::Io(std::io::Error::other("downcast AppSrc".to_string())))?;
        // Tell appsrc the caps explicitly — mp4mux + {parse} can't
        // negotiate without knowing the byte-stream codec. We don't
        // claim a framerate (mp4mux infers from PTS).
        let caps_name = match codec.base() {
            "h265" => "video/x-h265",
            _ => "video/x-h264",
        };
        let caps = gst::Caps::builder(caps_name)
            .field("stream-format", "byte-stream")
            .field("alignment", "au")
            .build();
        appsrc.set_caps(Some(&caps));
        appsrc.set_stream_type(AppStreamType::Stream);
        Ok((pipeline, appsrc))
    }
}

/// What starting and finalizing a clip needs, owned so the work runs in a
/// task that a cancelled `open`/`close` caller cannot drop (SPEC-088 Z-4).
#[derive(Clone)]
struct Writers {
    store: Arc<Store>,
    clips_dir: PathBuf,
    bus: Option<Arc<dyn nexus_bus::Bus>>,
    open: Arc<Mutex<HashMap<ClipId, OpenState>>>,
    epoch_ended: Arc<PlRwLock<HashMap<ClipId, Arc<AtomicBool>>>>,
    unfinalized: Arc<PlMutex<HashMap<ClipId, Unfinalized>>>,
    in_flight: watch::Sender<()>,
    shutting_down: Arc<PlMutex<bool>>,
    media_written: Arc<PlRwLock<HashMap<ClipId, Arc<AtomicU64>>>>,
}

impl GstClipRecorder {
    fn writers(&self) -> Writers {
        Writers {
            store: self.store.clone(),
            clips_dir: self.clips_dir.clone(),
            bus: self.bus.clone(),
            open: self.open.clone(),
            epoch_ended: self.epoch_ended.clone(),
            media_written: self.media_written.clone(),
            unfinalized: self.unfinalized.clone(),
            in_flight: self.in_flight.clone(),
            shutting_down: self.shutting_down.clone(),
        }
    }

    /// Retry `clip_id`'s failed row step once, as the camera's work, which
    /// its drain waits for.
    fn spawn_finalize_retry(&self, clip_id: ClipId, camera_id: CameraId, step: FinalStep) {
        let store = self.store.clone();
        let unfinalized = self.unfinalized.clone();
        self.spawn_owned(camera_id, async move {
            if !retry_finalize(&store, &unfinalized, clip_id, camera_id, &step).await {
                if let Some(u) = unfinalized.lock().get_mut(&clip_id) {
                    u.retrying = false;
                }
            }
        });
    }

    /// Finalize `handle` in an owned task for a drain ([`ClipRecorder::shutdown`],
    /// [`ClipRecorder::drain_camera`]), through the full `close()` path (EOS →
    /// moov flush → rename → row stamp). A concurrent supervisor close of the
    /// same clip is safe: whichever calls `open.remove()` first wins, the
    /// loser gets `UnknownClip`, which is swallowed.
    fn spawn_drain_close(
        &self,
        handle: ClipHandle,
    ) -> tokio::task::JoinHandle<Result<(), RecorderError>> {
        let writers = self.writers();
        self.spawn_owned(handle.camera_id, async move {
            let ended_at = Utc::now();
            match writers.close(handle, ClipFinal { ended_at }).await {
                Ok(_) | Err(RecorderError::UnknownClip(_)) => Ok(()),
                Err(e) => {
                    warn!(
                        clip_id = handle.clip_id,
                        camera_id = handle.camera_id,
                        error = %e,
                        "gst recorder: failed to finalise clip during drain"
                    );
                    Err(e)
                }
            }
        })
    }

    fn camera_in_flight(&self, camera_id: CameraId) -> watch::Sender<()> {
        self.camera_in_flight
            .lock()
            .entry(camera_id)
            .or_insert_with(|| watch::channel(()).0)
            .clone()
    }

    /// Spawn `fut`, recorder work of `camera_id`, as a task `shutdown` and
    /// `drain_camera` wait for.
    fn spawn_owned<T: Send + 'static>(
        &self,
        camera_id: CameraId,
        fut: impl std::future::Future<Output = T> + Send + 'static,
    ) -> tokio::task::JoinHandle<T> {
        let in_flight = (
            self.in_flight.subscribe(),
            self.camera_in_flight(camera_id).subscribe(),
        );
        tokio::spawn(async move {
            let _in_flight = in_flight;
            fut.await
        })
    }
}

/// One attempt at `clip_id`'s failed row step; `true` once it is finalized.
async fn retry_finalize(
    store: &Store,
    unfinalized: &PlMutex<HashMap<ClipId, Unfinalized>>,
    clip_id: ClipId,
    camera_id: CameraId,
    step: &FinalStep,
) -> bool {
    // Another retry finalized it already.
    if !unfinalized.lock().contains_key(&clip_id) {
        return true;
    }
    let retried = step.run(store, clip_id).await;
    let mut unfinalized = unfinalized.lock();
    match retried {
        Ok(()) => info!(
            clip_id,
            camera_id, "gst recorder: finalized a clip on retry"
        ),
        Err(e) if row_gone(&e, clip_id, camera_id) => {}
        Err(e) => {
            warn!(
                clip_id,
                camera_id,
                error = %e,
                "gst recorder: clip finalization retry failed"
            );
            if let Some(u) = unfinalized.get_mut(&clip_id) {
                u.attempts += 1;
                u.error = e.to_string();
            }
            return false;
        }
    }
    unfinalized.remove(&clip_id);
    true
}

/// Whether `e` says `clip_id`'s row is gone: deleting its camera cascades
/// its clip rows, so nothing is left to finalize. The step is done, neither
/// retained nor reported in recording health (SPEC-088).
fn row_gone(e: &nexus_store::StoreError, clip_id: ClipId, camera_id: CameraId) -> bool {
    let gone = matches!(e, nexus_store::StoreError::NotFound(_));
    if gone {
        warn!(
            clip_id,
            camera_id,
            "gst recorder: clip row is gone, as when its camera was deleted; nothing left \
             to finalize"
        );
    }
    gone
}

impl Writers {
    /// Keep `step`'s failure for the camera's later drains, and retry it on
    /// its own until it is finalized. Recording health reports the clip from
    /// here until then, not from its close's failure guard, which the caller
    /// completes: the retry that finalizes the clip clears what it caused.
    fn unfinalized(
        &self,
        handle: ClipHandle,
        step: FinalStep,
        e: nexus_store::StoreError,
        ownership: tokio::sync::OwnedRwLockReadGuard<()>,
    ) -> RecorderError {
        self.unfinalized.lock().insert(
            handle.clip_id,
            Unfinalized {
                _ownership: ownership,
                camera_id: handle.camera_id,
                step: step.clone(),
                attempts: 1,
                retrying: false,
                error: e.to_string(),
            },
        );
        self.spawn_finalize_schedule(handle, step);
        e.into()
    }

    /// Retry `handle`'s failed row step, backing off, until it is finalized:
    /// a camera that keeps recording, or that its drains released, may never
    /// be drained again. Shutdown waits for an attempt under way, not for
    /// the schedule, which makes none once shutdown began: shutdown makes
    /// the last one itself (SPEC-088).
    fn spawn_finalize_schedule(&self, handle: ClipHandle, step: FinalStep) {
        let store = self.store.clone();
        let unfinalized = self.unfinalized.clone();
        let in_flight = self.in_flight.clone();
        let shutting_down = self.shutting_down.clone();
        tokio::spawn(async move {
            for delay in finalize_retry_delays() {
                tokio::time::sleep(delay).await;
                let _attempt = in_flight.subscribe();
                // As an open does: either shutdown's idle check sees this
                // attempt, or this sees shutdown begun.
                if *shutting_down.lock() {
                    return;
                }
                let (clip_id, camera_id) = (handle.clip_id, handle.camera_id);
                if retry_finalize(&store, &unfinalized, clip_id, camera_id, &step).await {
                    return;
                }
            }
        });
    }

    async fn close(&self, handle: ClipHandle, args: ClipFinal) -> Result<ClipMeta, RecorderError> {
        let mut state = self
            .open
            .lock()
            .await
            .remove(&handle.clip_id)
            .ok_or(RecorderError::UnknownClip(handle.clip_id))?;
        // Taken only by the close that won the clip: a racing close of the
        // same clip (shutdown's drain) must not take its epoch flag.
        let epoch_ended = self.epoch_ended.write().remove(&handle.clip_id);
        self.media_written.write().remove(&handle.clip_id);
        let failure = state.health.guard(UNFINALIZED);

        // Step 1: signal the live pump to stop and wait for it. Once
        // the pump returns we know no more push_buffer() calls are
        // racing the EOS we're about to send.
        let mut pump_stats = PumpStats::default();
        if let Some(stop_tx) = state.pump_stop.take() {
            let _ = stop_tx.send(());
        }
        if let Some(handle) = state.pump_handle.take() {
            // 2s should be plenty — the pump only awaits a
            // broadcast::recv() with a oneshot select; stop fires
            // immediately. If it somehow hangs we abort and proceed
            // anyway; appsrc is robust against parallel push during
            // EOS in practice.
            match tokio::time::timeout(Duration::from_secs(2), handle).await {
                Ok(Ok(s)) => pump_stats = s,
                Ok(Err(e)) => {
                    state.health.fail("recording writer failed during close");
                    warn!(error = %e, "live pump task panicked during close")
                }
                Err(_) => {
                    state
                        .health
                        .fail("recording writer did not stop before the close timeout");
                    warn!("live pump task did not exit within 2s; proceeding to EOS anyway")
                }
            }
        }

        // Step 2: send EOS into appsrc — mp4mux finalises the moov
        // atom, filesink closes the file. Drain the bus for either
        // EOS or Error up to EOS_DRAIN_TIMEOUT.
        let pipeline = state.pipeline;
        let appsrc = state.appsrc;
        let pipeline_for_blocking = pipeline.clone();
        let drain = tokio::task::spawn_blocking(move || {
            // end_of_stream() returns FlowError::Eos on the next
            // push, which is the signal mp4mux uses to write moov.
            let _ = appsrc.end_of_stream();
            let bus = match pipeline_for_blocking.bus() {
                Some(b) => b,
                None => return false,
            };
            let deadline = std::time::Instant::now() + EOS_DRAIN_TIMEOUT;
            loop {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    return false;
                }
                let timeout = gst::ClockTime::from_nseconds(remaining.as_nanos() as u64);
                match bus.timed_pop(Some(timeout)) {
                    None => return false,
                    Some(msg) => match msg.view() {
                        gst::MessageView::Eos(..) => return true,
                        gst::MessageView::Error(e) => {
                            warn!(
                                error = %e.error(),
                                debug = %e.debug().unwrap_or_else(|| "<none>".into()),
                                src = ?e.src().map(|s| s.path_string()),
                                "gst recorder bus error during close drain"
                            );
                            return false;
                        }
                        gst::MessageView::Warning(w) => {
                            warn!(
                                warning = %w.error(),
                                debug = %w.debug().unwrap_or_else(|| "<none>".into()),
                                src = ?w.src().map(|s| s.path_string()),
                                "gst recorder bus warning during close drain"
                            );
                        }
                        _ => {}
                    },
                }
            }
        });
        if !matches!(drain.await, Ok(true)) {
            state
                .health
                .fail("recording muxer did not finalize cleanly");
        }
        let _ = pipeline.set_state(gst::State::Null);

        let wall_ms = (args.ended_at - state.started_at).num_milliseconds().max(0);
        // Duration comes from the MEDIA timeline, not the wall clock.
        // A recording that lost samples is genuinely shorter than the
        // window it spans, and the old wall-clock value let a 761 KB
        // file claim to be five minutes of video -- which the footage
        // timeline then honoured, producing a scrubber that seeks into
        // frames that were never written. `last_written_pts_ns` is the
        // rebased PTS of the final sample the muxer accepted; add one
        // frame interval so the last frame's own duration counts.
        let media_ms = media_duration_ms(
            pump_stats
                .last_written_pts_ns
                .or(state.preroll_last_written_pts_ns),
        );
        let duration_ms = if media_ms > 0 { media_ms } else { wall_ms };
        if media_ms > 0 && wall_ms > 0 && (media_ms as f64) < 0.9 * wall_ms as f64 {
            warn!(
                camera_id = state.camera_id,
                clip_id = handle.clip_id,
                media_ms,
                wall_ms,
                dropped = pump_stats.dropped,
                "gst recorder: clip media timeline is materially shorter than its wall-clock span"
            );
        }

        // #358: a clip whose file is missing or a bare stub is a failed
        // recording. Without this the wall-clock fallback above clears
        // the sub-3s check and the empty file is stamped, cold-replicated
        // and announced as footage.
        let file_bytes = fs::metadata(&state.path)
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        let empty_reason = empty_clip_reason(file_bytes);
        // A clip that ended on a stream epoch change (#375/#376) is kept
        // however short: `begin_epoch` emptied the ring, so its footage is
        // in no other clip.
        let ended_on_epoch_change = epoch_ended.is_some_and(|e| e.load(Ordering::Acquire));
        let too_short =
            duration_ms < crate::recorder::MIN_CLIP_DURATION_MS && !ended_on_epoch_change;
        if let Some(reason) = empty_reason {
            state.health.fail("recording contained no playable media");
            warn!(
                camera_id = state.camera_id,
                clip_id = handle.clip_id,
                reason,
                media_ms,
                wall_ms,
                file_bytes,
                "gst recorder: clip recorded no playable media -- failing it \
                 (delete file + clip row, keep its alerts, not replicated)"
            );
        } else if too_short {
            warn!(
                camera_id = state.camera_id,
                clip_id = handle.clip_id,
                duration_ms,
                min_ms = crate::recorder::MIN_CLIP_DURATION_MS,
                "gst recorder: clip too short -- discarding (delete file + clip row, keep its alerts)"
            );
        } else if duration_ms < crate::recorder::MIN_CLIP_DURATION_MS {
            info!(
                camera_id = state.camera_id,
                clip_id = handle.clip_id,
                duration_ms,
                "gst recorder: keeping a short clip that ended on a stream epoch change"
            );
        }

        // M2.1 spec: discard sub-3s clips. The pipeline + filesink
        // are already torn down so we can safely unlink the file. The
        // row goes but its alerts stay: the supervisor linked every
        // alert that fired meanwhile to this clip, and a cascade delete
        // would take them and their undelivered outbox rows with it.
        if empty_reason.is_some() || too_short {
            let media = crate::recorder::unlink_discarded_artifact(&state.path).await;
            let stills = crate::recorder::unlink_discarded_artifact(&crate::stills::stills_path(
                &state.path,
            ))
            .await;
            let step = FinalStep::Discard { media, stills };
            if let Err(e) = step.run(&self.store, handle.clip_id).await {
                failure.complete();
                return Err(self.unfinalized(handle, step, e, state.ownership));
            }
            failure.complete();
            return Ok(ClipMeta {
                clip_id: handle.clip_id,
                camera_id: state.camera_id,
                path: state.path,
                duration_ms,
                size_bytes: 0,
                codec: state.codec.base().into(),
                container: CONTAINER.into(),
                discarded: true,
            });
        }

        // #376: when a second SPS reached mp4mux, its EOS rewrite of a now
        // larger `moov` overwrote the start of the first `moof`. The clip
        // closes normally and the file stays (its later fragments are intact
        // on the hot tier), but it is marked degraded and never replicated.
        let inspected_head = read_clip_head(&state.path).await;
        let layout_fault = inspected_head
            .as_ref()
            .ok()
            .and_then(|head| clip_layout_fault(head));

        // Normal close path: rename in-flight file to spec layout
        // `{start_ms}_{duration_ms}.mp4`, stat for size, stamp the row.
        let final_abs = crate::recorder::final_clip_path(
            &state.effective_dir,
            state.camera_id,
            state.started_at,
            duration_ms,
        );
        self.store.register_owned_clip_path(
            handle.clip_id,
            crate::recorder::clip_rel_path(&self.clips_dir, &final_abs),
        );
        if let Err(e) = fs::rename(&state.path, &final_abs).await {
            warn!(
                clip_id = handle.clip_id,
                from = %state.path.display(),
                to   = %final_abs.display(),
                error = %e,
                "gst recorder: rename to final path failed; row will keep in-flight path"
            );
        }
        let final_used = if final_abs.exists() {
            final_abs
        } else {
            state.path.clone()
        };
        let rel = crate::recorder::clip_rel_path(&self.clips_dir, &final_used);
        let size_bytes = match fs::metadata(&final_used).await {
            Ok(meta) => meta.len() as i64,
            Err(e) => {
                warn!(
                    error = %e,
                    path = %final_used.display(),
                    "gst recorder could not stat clip; recording size_bytes=0"
                );
                0
            }
        };

        // M2.2: hash the closed mp4 so the cold replicator knows what
        // bytes it's about to copy. Done in a blocking task to keep
        // the tokio worker pool free; mp4 clips are typically <50 MB
        // so the wall-clock cost is sub-100 ms on modern SSDs. A
        // hash failure is logged and stored as NULL — the replicator
        // skips NULL-sha256 rows on the next tick rather than copy
        // an unverified blob.
        let sha256 = match hash_file_sha256(&final_used).await {
            Ok(hex) => Some(hex),
            Err(e) => {
                warn!(
                    error = %e,
                    path = %final_used.display(),
                    "gst recorder: sha256 of closed clip failed; cold replicator will skip"
                );
                None
            }
        };

        // Snapshot fields we want to publish AFTER moving them into
        // ClipClose below.
        let rel_for_event = rel.clone();
        let sha256_for_event = sha256.clone();
        let hash_succeeded = sha256.is_some();

        // Make sample loss loud and durable. A dropped sample on a
        // drop-oldest broadcast ring is an evicted IDR, so the clip
        // has holes that only show up as decoder errors on playback.
        if pump_stats.dropped > 0 {
            warn!(
                camera_id = state.camera_id,
                clip_id = handle.clip_id,
                dropped = pump_stats.dropped,
                media_ms,
                wall_ms,
                size_bytes,
                "gst recorder: clip recorded with gaps -- live samples never reached the muxer"
            );
        }
        if let Some(reason) = layout_fault {
            warn!(
                camera_id = state.camera_id,
                clip_id = handle.clip_id,
                reason,
                size_bytes,
                "gst recorder: clip file layout is damaged -- kept on the hot tier, \
                 marked degraded, not replicated"
            );
        }
        let damage = if pump_stats.dropped > 0 || layout_fault.is_some() {
            state
                .health
                .fail("recording has missing samples or a damaged media layout");
            Some(ClipDamage {
                dropped_samples: pump_stats.dropped as i64,
                quarantine: layout_fault.map(|reason| format!("clip layout: {reason}")),
            })
        } else {
            None
        };

        // Before the row step, which a retry may complete in its stead.
        let verified = hash_succeeded
            && inspected_head.is_ok()
            && size_bytes >= MIN_PLAYABLE_CLIP_BYTES as i64;
        if !verified {
            state
                .health
                .fail("finalized recording could not be verified");
        }

        let close = ClipClose {
            ended_at: args.ended_at,
            duration_ms,
            size_bytes,
            hot_path: Some(rel),
            sha256,
        };
        let step = FinalStep::Close(close, damage);
        let gone = match step.run(&self.store, handle.clip_id).await {
            Ok(()) => false,
            Err(e) if row_gone(&e, handle.clip_id, handle.camera_id) => true,
            Err(e) => {
                failure.complete();
                return Err(self.unfinalized(handle, step, e, state.ownership));
            }
        };

        debug!(
            camera_id = state.camera_id,
            clip_id = handle.clip_id,
            duration_ms,
            size_bytes,
            "gst recorder closed clip"
        );

        // M2.2: notify the cold replicator. Best-effort — a missing
        // bus, a serialize failure, or zero subscribers MUST NOT
        // fail the close (the row is already on disk and the 5-min
        // polling backstop will pick it up regardless). A gone row is no
        // clip to announce.
        if let Some(bus) = self.bus.as_ref().filter(|_| !gone) {
            let payload = serde_json::json!({
                "clip_id": handle.clip_id,
                "camera_id": state.camera_id,
                "hot_handle": state.hot_handle,
                "hot_path": rel_for_event,
                "size_bytes": size_bytes,
                "sha256": sha256_for_event,
            });
            use nexus_bus::BusExt;
            if let Err(e) = bus.publish(nexus_bus::topic::CLIP_CLOSED, &payload).await {
                debug!(
                    clip_id = handle.clip_id,
                    error = %e,
                    "publish CLIP_CLOSED failed (replicator will catch up via polling backstop)"
                );
            }
        }

        if verified && pump_stats.dropped == 0 && layout_fault.is_none() {
            state.health.succeed();
        }
        failure.complete();
        Ok(ClipMeta {
            clip_id: handle.clip_id,
            camera_id: state.camera_id,
            path: final_used,
            duration_ms,
            size_bytes,
            codec: state.codec.base().into(),
            container: CONTAINER.into(),
            discarded: false,
        })
    }
}

#[async_trait]
impl ClipRecorder for GstClipRecorder {
    async fn open(&self, args: OpenClip) -> Result<ClipHandle, RecorderError> {
        if *self.shutting_down.lock() {
            return Err(RecorderError::Refused);
        }
        let health = self
            .recording_health
            .begin(args.camera_id, RecordingKind::Motion);
        let failure = health.guard("recording could not be opened");
        if *self.panic.lock() {
            return Err(RecorderError::Refused);
        }
        let ingester = match self.ingesters.read().get(&args.camera_id) {
            Some(i) => i.clone(),
            None => {
                warn!(
                    camera_id = args.camera_id,
                    "GstClipRecorder: no PreRollIngester for this camera; refusing open. \
                     The engine's config.changed reconciler should have built one — \
                     check the engine log for `failed to start pre-roll ingester` warnings."
                );
                return Err(RecorderError::Refused);
            }
        };
        let codec = ingester.stream_codec();

        // Resolve USB hot-tier routing once at open(). The choice
        // is captured into `OpenState` so close() finishes the clip
        // in the same dir even if the volume detaches mid-recording.
        // `preferred_usb_label.get()` reads the *current* admin
        // setting; an in-flight clip ignores subsequent PUTs.
        let preferred = self.preferred_usb_label.get();
        let (effective_dir, hot_handle) = crate::recorder::effective_clips_dir(
            &self.clips_dir,
            preferred.as_deref(),
            self.usb_resolver
                .as_deref()
                .map(|r| r as &dyn crate::recorder::UsbResolver),
        );

        let path =
            crate::recorder::inflight_clip_path(&effective_dir, args.camera_id, args.started_at);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).await?;
        }

        let (pipeline, appsrc) = Self::build_pipeline(&path, codec)?;
        // From PLAYING on there is a writer, so the rest runs in a task the
        // caller's cancellation cannot drop: the clip ends up handed over,
        // finalized, or never started (SPEC-088 Z-4).
        let writers = self.writers();
        let closer = writers.clone();
        let shutting_down = self.shutting_down.clone();
        let start = async move {
            // Again in the task `spawn_owned` already counted: under this
            // lock, either the task sees shutdown begun or shutdown's idle
            // check sees the task (SPEC-088 Z-4).
            if *shutting_down.lock() {
                return Err(RecorderError::Refused);
            }
            // set_state(Playing) returns Async; appsrc starts accepting
            // pushes immediately. We push the pre-roll snapshot before
            // even waiting for the state change to complete — the queue
            // inside appsrc absorbs them.
            if let Err(e) = pipeline.set_state(gst::State::Playing) {
                let _ = pipeline.set_state(gst::State::Null);
                let _ = fs::remove_file(&path).await;
                return Err(RecorderError::Io(std::io::Error::other(format!(
                    "set Playing: {e}"
                ))));
            }

            // Snapshot the ring buffer + subscribe to live BEFORE either
            // path can race the other. The subscribe happens-before any
            // sample produced after `subscribe()` returns, so we won't
            // double-count samples that straddle the snapshot boundary
            // (the snapshot is a copy of what's *already* buffered, the
            // broadcast carries everything from this moment forward).
            // There is a small overlap: a sample currently in the ring
            // buffer might also arrive on the broadcast a few moments
            // later. That's fine — we de-dup by PTS in the pump (skip
            // anything <= last_pushed_pts).
            let snapshot = ingester.snapshot();
            let live_rx = ingester.subscribe();

            // Determine the rebase anchor. mp4mux wants PTS to start at
            // (or near) zero for a sane track timeline. The first sample
            // is guaranteed to be a keyframe (ring buffer invariant) but
            // may have no PTS during stream startup; fall back to
            // Duration::ZERO in that case.
            let base_pts = snapshot
                .iter()
                .find_map(|s| s.pts)
                .unwrap_or(Duration::ZERO);

            // Push the snapshot synchronously so close()-immediately-after-open()
            // still produces a file with the pre-roll content. Wrapped
            // in spawn_blocking because appsrc.push_buffer() with
            // block=true can stall briefly on filesink/disk pressure
            // (and we MUST NOT block the tokio worker on a GStreamer
            // synchronous call).
            //
            // Pre-pass: coalesce any consecutive samples sharing a PTS
            // into one combined sample so the recorder's h264parse sees
            // a complete AU per push. See `coalesce_same_pts` for why
            // the InSight cameras need this.
            let snapshot_tail_pts = snapshot.iter().filter_map(|s| s.pts).next_back();
            // The clip's stream epoch (#375/#376). A ring snapshot holds exactly
            // one; when it is empty the pump adopts the first live keyframe's.
            let clip_epoch = snapshot.first().map(|s| s.epoch);
            let snapshot_for_blocking: Vec<NalSample> = {
                let mut pending: Option<NalSample> = None;
                let mut out: Vec<NalSample> = Vec::with_capacity(snapshot.len());
                for s in snapshot {
                    if let Some(flushed) = coalesce_same_pts(&mut pending, s, codec) {
                        out.push(flushed);
                    }
                }
                // Drain any tail. If it's a header-only stub (no slice
                // NAL), drop it — pushing it would just create the
                // 35-byte "missing picture" pathology we're guarding
                // against.
                if let Some(last) = pending.take() {
                    if contains_slice_nal(&last.data, codec) {
                        out.push(last);
                    } else {
                        debug!(
                            camera_id = args.camera_id,
                            size = last.data.len(),
                            "dropping snapshot tail: header-only stub (no slice NAL)"
                        );
                    }
                }
                out
            };
            // Live pump: forwards every new broadcast sample into appsrc
            // until close() signals stop.
            //
            // SPAWNED BEFORE the pre-roll prepend and the `motion_clips`
            // INSERT, on purpose. `live_rx` was subscribed at the top of
            // this function, and tokio's broadcast silently overwrites the
            // OLDEST buffered sample once its 512-slot ring wraps (~8 s at
            // 30 fps). The oldest sample is the GOP's IDR, so anything that
            // keeps this task from polling `live_rx` costs the recording
            // every keyframe from that point on -- which is exactly what
            // the serial pre-roll push plus the SQLite INSERT below used to
            // do: clips played back fine for the pre-roll window and then
            // decayed into a keyframe-less, undecodable tail. The pump now
            // drains from t=0 and buffers what it reads until `gate_tx`
            // hands it the clip id and the pre-roll's PTS cursor.
            let (gate_tx, gate_rx) = oneshot::channel::<PumpGate>();
            let (pump_stop_tx, pump_stop_rx) = oneshot::channel();
            let epoch_ended = Arc::new(AtomicBool::new(false));
            let media_written = Arc::new(AtomicU64::new(0));
            let pump_handle = tokio::spawn(run_live_pump(
                args.camera_id,
                codec,
                appsrc.clone(),
                live_rx,
                // An empty prepend leaves the pump to start the clip on its
                // first keyframe and rebase there.
                (!snapshot_for_blocking.is_empty()).then_some(base_pts),
                gate_rx,
                pump_stop_rx,
                clip_epoch,
                epoch_ended.clone(),
                media_written.clone(),
            ));

            let appsrc_for_blocking = appsrc.clone();
            let (preroll_count, preroll_last_written_pts_ns) =
                match tokio::task::spawn_blocking(move || {
                    let mut n = 0usize;
                    let mut last_written: Option<u64> = None;
                    for sample in &snapshot_for_blocking {
                        let written = push_sample(
                            &appsrc_for_blocking,
                            sample,
                            base_pts,
                            last_written,
                            FALLBACK_FRAME_INTERVAL_NS,
                        )
                        .map_err(|e| {
                            RecorderError::Io(std::io::Error::other(format!(
                                "push pre-roll sample: {e}"
                            )))
                        })?;
                        last_written = Some(written);
                        n += 1;
                    }
                    Ok::<(usize, Option<u64>), RecorderError>((n, last_written))
                })
                .await
                {
                    Ok(Ok((n, last))) => (n, last),
                    Ok(Err(e)) => {
                        pump_handle.abort();
                        let _ = pipeline.set_state(gst::State::Null);
                        let _ = fs::remove_file(&path).await;
                        return Err(e);
                    }
                    Err(join_err) => {
                        pump_handle.abort();
                        let _ = pipeline.set_state(gst::State::Null);
                        let _ = fs::remove_file(&path).await;
                        return Err(RecorderError::Io(std::io::Error::other(format!(
                            "preroll spawn_blocking: {join_err}"
                        ))));
                    }
                };

            let rel = crate::recorder::clip_rel_path(&writers.clips_dir, &path);
            let new = NewClip {
                camera_id: args.camera_id,
                started_at: args.started_at,
                hot_path: rel,
                codec: codec.base().into(),
                container: CONTAINER.into(),
                // M2.2: "local" or "usb-<label>" depending on the hot
                // tier resolution above. Cold pointer is left null for
                // the replicator to fill in after the close-time hash.
                hot_handle: hot_handle.clone(),
                frame_width: args.frame_width,
                frame_height: args.frame_height,
            };
            let (clip_id, ownership) = match writers.store.open_owned_clip(&new).await {
                Ok(owned) => owned,
                Err(e) => {
                    pump_handle.abort();
                    let _ = pipeline.set_state(gst::State::Null);
                    let _ = fs::remove_file(&path).await;
                    return Err(e.into());
                }
            };

            // Open the gate. The pump flushes whatever it buffered while
            // the prepend + INSERT ran, then streams normally.
            let _ = gate_tx.send(PumpGate {
                clip_id,
                last_pushed_pts: snapshot_tail_pts,
                last_written_pts_ns: preroll_last_written_pts_ns,
            });

            writers.epoch_ended.write().insert(clip_id, epoch_ended);
            // The pump only raises it, and only once its gate has opened.
            media_written.fetch_max(
                media_duration_ms(preroll_last_written_pts_ns) as u64,
                Ordering::AcqRel,
            );
            writers.media_written.write().insert(clip_id, media_written);
            writers.open.lock().await.insert(
                clip_id,
                OpenState {
                    ownership,
                    health,
                    camera_id: args.camera_id,
                    started_at: args.started_at,
                    path,
                    effective_dir,
                    hot_handle,
                    codec,
                    pipeline,
                    appsrc,
                    pump_stop: Some(pump_stop_tx),
                    pump_handle: Some(pump_handle),
                    preroll_last_written_pts_ns,
                },
            );
            info!(
                camera_id = args.camera_id,
                clip_id,
                preroll_samples = preroll_count,
                "gst recorder opened clip (pre-roll prepended)"
            );
            failure.complete();
            Ok(ClipHandle {
                clip_id,
                camera_id: args.camera_id,
            })
        };
        let (started_tx, started_rx) = oneshot::channel();
        let (taken_tx, taken_rx) = oneshot::channel::<()>();
        self.spawn_owned(args.camera_id, async move {
            let handle = match start.await {
                Ok(handle) => handle,
                Err(e) => {
                    let _ = started_tx.send(Err(e));
                    return;
                }
            };
            let _ = started_tx.send(Ok(handle));
            // The caller was cancelled before it took the clip.
            if taken_rx.await.is_err() {
                match closer
                    .close(
                        handle,
                        ClipFinal {
                            ended_at: Utc::now(),
                        },
                    )
                    .await
                {
                    Ok(_) | Err(RecorderError::UnknownClip(_)) => {}
                    Err(e) => warn!(
                        clip_id = handle.clip_id,
                        camera_id = handle.camera_id,
                        error = %e,
                        "gst recorder: failed to finalise a clip whose open was cancelled"
                    ),
                }
            }
        });
        let started = started_rx
            .await
            .map_err(|_| RecorderError::Io(std::io::Error::other("clip open task failed")))?;
        let _ = taken_tx.send(());
        started
    }

    async fn close(&self, handle: ClipHandle, args: ClipFinal) -> Result<ClipMeta, RecorderError> {
        // Spawned so a cancelled caller cannot abandon a clip it already
        // took out of `open` (SPEC-088 Z-4).
        let writers = self.writers();
        self.spawn_owned(handle.camera_id, async move {
            writers.close(handle, args).await
        })
        .await
        .map_err(|e| RecorderError::Io(std::io::Error::other(format!("clip close task: {e}"))))?
    }

    async fn inflight_size_bytes(&self, handle: ClipHandle) -> Option<u64> {
        let path = {
            let open = self.open.lock().await;
            open.get(&handle.clip_id).map(|s| s.path.clone())?
        };
        tokio::fs::metadata(&path).await.ok().map(|m| m.len())
    }

    fn ended_on_epoch_change(&self, handle: ClipHandle) -> bool {
        self.epoch_ended
            .read()
            .get(&handle.clip_id)
            .is_some_and(|ended| ended.load(Ordering::Acquire))
    }

    fn inflight_media_ms(&self, handle: ClipHandle) -> Option<u64> {
        self.media_written
            .read()
            .get(&handle.clip_id)
            .map(|ms| ms.load(Ordering::Acquire))
    }

    async fn shutdown(&self) {
        // Every registered clip is finalized in an owned task of its own, at
        // once, so one stalled writer or owned open/close cannot hold back
        // another camera's clip. An open still in flight registers its clip
        // (or finalizes it itself) later, so keep picking up new clips until
        // no owned task is left (SPEC-088 Z-4). No open starts a writer after
        // this, so none can start once the loop below has seen it idle.
        *self.shutting_down.lock() = true;
        let mut draining = HashSet::new();
        loop {
            // Read before the snapshot: once idle, every open that was in
            // flight has registered its clip.
            let idle = self.in_flight.is_closed();
            // Cloning the keys avoids holding the lock across a close.
            let handles: Vec<ClipHandle> = {
                let open = self.open.lock().await;
                open.iter()
                    .filter(|(clip_id, _)| !draining.contains(*clip_id))
                    .map(|(clip_id, st)| ClipHandle {
                        clip_id: *clip_id,
                        camera_id: st.camera_id,
                    })
                    .collect()
            };
            // And after it: a close registered since may have taken the
            // last clip out of `open` and still own its writer.
            if handles.is_empty() && idle && self.in_flight.is_closed() {
                break;
            }
            if !handles.is_empty() {
                info!(
                    count = handles.len(),
                    "gst recorder: draining in-flight clips on shutdown (EOS + moov flush)"
                );
            }
            for handle in handles {
                draining.insert(handle.clip_id);
                self.spawn_drain_close(handle);
            }
            let _ = tokio::time::timeout(SHUTDOWN_POLL, self.in_flight.closed()).await;
        }
        // A retained clip's own retries end with shutdown, and no boot step
        // closes its row, which then never replicates: try every retained
        // step once more, bounded, before the process goes (SPEC-088).
        let retained: Vec<(ClipId, CameraId, FinalStep)> = self
            .unfinalized
            .lock()
            .iter()
            .map(|(&clip_id, u)| (clip_id, u.camera_id, u.step.clone()))
            .collect();
        let last_attempts = retained.iter().map(|(clip_id, camera_id, step)| {
            retry_finalize(&self.store, &self.unfinalized, *clip_id, *camera_id, step)
        });
        let ended = tokio::time::timeout(
            SHUTDOWN_FINALIZE_TIMEOUT,
            futures::future::join_all(last_attempts),
        )
        .await;
        if ended.is_err() {
            warn!(
                count = retained.len(),
                "gst recorder: shutdown's last attempt at clips not finalized timed out; their \
                 rows stay unclosed"
            );
        }
    }

    async fn drain_camera(&self, camera_id: CameraId) -> Result<(), RecorderError> {
        // A clip a close could not finalize, whoever awaited it, is retried
        // at its failed row step. After `FINALIZE_DRAINS` failed attempts it
        // no longer holds the camera stopping, so recording resumes, but it
        // retries on its own and stays in recording health until a retry
        // completes it (SPEC-088).
        let mut released = HashSet::new();
        let mut retries = Vec::new();
        for (&clip_id, u) in self.unfinalized.lock().iter_mut() {
            if u.camera_id != camera_id {
                continue;
            }
            if u.attempts >= FINALIZE_DRAINS {
                released.insert(clip_id);
                error!(
                    clip_id,
                    camera_id,
                    attempts = u.attempts,
                    error = %u.error,
                    "gst recorder: clip still not finalized; no longer holding its camera \
                     stopping, retrying in the background and reporting it in recording health"
                );
            } else if !std::mem::replace(&mut u.retrying, true) {
                retries.push((clip_id, u.step.clone()));
            }
        }
        for (clip_id, step) in retries {
            self.spawn_finalize_retry(clip_id, camera_id, step);
        }
        // `shutdown`'s loop for one camera: an open still in flight registers
        // its clip (or finalizes it itself) later, and a close in flight may
        // have taken its clip already; both are the camera's work too.
        let in_flight = self.camera_in_flight(camera_id);
        let mut closes = Vec::new();
        let mut draining = HashSet::new();
        loop {
            let idle = in_flight.is_closed();
            let handles: Vec<ClipHandle> = {
                let open = self.open.lock().await;
                open.iter()
                    .filter(|(clip_id, st)| {
                        st.camera_id == camera_id && !draining.contains(*clip_id)
                    })
                    .map(|(clip_id, _)| ClipHandle {
                        clip_id: *clip_id,
                        camera_id,
                    })
                    .collect()
            };
            if handles.is_empty() && idle && in_flight.is_closed() {
                break;
            }
            if !handles.is_empty() {
                info!(
                    camera_id,
                    count = handles.len(),
                    "gst recorder: finalizing clips a stopped supervisor left open (EOS + moov flush)"
                );
            }
            for handle in handles {
                draining.insert(handle.clip_id);
                closes.push(self.spawn_drain_close(handle));
            }
            let _ = tokio::time::timeout(SHUTDOWN_POLL, in_flight.closed()).await;
        }
        // Each of these has ended: it was in flight for the camera.
        for close in closes {
            close.await.map_err(|e| {
                RecorderError::Io(std::io::Error::other(format!("clip drain task: {e}")))
            })??;
        }
        let unfinalized = self.unfinalized.lock();
        match unfinalized
            .iter()
            .find(|(clip_id, u)| u.camera_id == camera_id && !released.contains(*clip_id))
        {
            Some((clip_id, u)) => Err(RecorderError::Io(std::io::Error::other(format!(
                "clip {clip_id} not finalized after {} attempts: {}",
                u.attempts, u.error
            )))),
            None => Ok(()),
        }
    }

    fn set_panic(&self, panic: bool) {
        let mut guard = self.panic.lock();
        if *guard != panic {
            info!(panic, "gst recorder panic flag changed");
        }
        *guard = panic;
    }

    fn is_panic(&self) -> bool {
        *self.panic.lock()
    }

    fn kind(&self) -> &'static str {
        "gstreamer"
    }

    fn recording_degradations(&self) -> Vec<RecordingDegradation> {
        let mut issues = self.recording_health.degradations();
        if !self.alert_clips_active() {
            issues.retain(|issue| issue.kind != RecordingKind::Alert);
        }
        // Outlives the camera's ingester: the clip is the old session's.
        for u in self.unfinalized.lock().values() {
            let issue = RecordingDegradation {
                camera_id: u.camera_id,
                kind: RecordingKind::Motion,
                reason: UNFINALIZED.into(),
            };
            if !issues.contains(&issue) {
                issues.push(issue);
            }
        }
        for (&camera_id, ingester) in self.ingesters.read().iter() {
            let Some(codec_pin) = ingester.codec_pin() else {
                continue;
            };
            let configured = codec_pin.base();
            let detected = ingester.stream_codec().base();
            if configured != detected {
                issues.push(RecordingDegradation {
                    camera_id,
                    kind: RecordingKind::Codec,
                    reason: format!("configured {configured} codec differs from detected {detected}; recording uses the detected codec"),
                });
            }
        }
        issues
    }

    fn add_camera_ingester(
        &self,
        camera_id: CameraId,
        url: &str,
        pre_roll_secs: u32,
        max_fps: u32,
        rgb_w: u32,
        rgb_h: u32,
        codec: CodecKind,
    ) -> Result<(), RecorderError> {
        // Idempotent + URL-aware: if we already have an ingester for
        // this camera with the same URL, do nothing. If the URL
        // changed (e.g. operator re-pointed the camera), tear down
        // the old one before building the new — running two RTSP
        // sessions against one camera tends to make the camera-side
        // session counter pop.
        {
            let read = self.ingesters.read();
            if let Some(existing) = read.get(&camera_id) {
                if existing.url() == url && existing.codec() == codec {
                    debug!(
                        camera_id,
                        "add_camera_ingester: ingester already running for this URL+codec — skipping"
                    );
                    return Ok(());
                }
            }
        }
        // Build with the shared RGB tap so the supervisor's
        // SharedRtspSource can consume detector frames off the same
        // RTSP session — required for cameras whose firmware caps
        // concurrent sessions at 1 per stream path (InSight et al).
        let new_ing = PreRollIngester::new_with_rgb(
            camera_id,
            url.to_string(),
            pre_roll_secs,
            codec,
            self.decode_mode,
            max_fps,
            rgb_w,
            rgb_h,
            self.decode_health.clone(),
        )
        .map_err(|e| RecorderError::Io(std::io::Error::other(format!("ingester: {e}"))))?;
        // Insert under the exclusive lock; dropping the previous
        // `Arc<PreRollIngester>` here triggers its supervisor
        // shutdown via Drop, which cleans up the GStreamer pipeline
        // and reconnect task synchronously.
        let prev = self.ingesters.write().insert(camera_id, new_ing);
        if let Some(prev_ing) = prev {
            // Same reason as `remove_camera_ingester`: other
            // holders (a stale `SharedRtspSource` clone, an
            // in-flight clip's snapshot Arc) would otherwise keep
            // the previous ingester's supervisor reconnecting to
            // the old URL/codec for an unbounded amount of time
            // after we install the replacement.
            prev_ing.shutdown();
            info!(camera_id, codec = %codec, "pre-roll ingester replaced (URL or codec changed)");
        } else {
            info!(camera_id, pre_roll_secs, max_fps, codec = %codec, "pre-roll ingester started (hot-add)");
        }
        Ok(())
    }

    fn set_camera_codec_pin(&self, camera_id: CameraId, codec: Option<CodecKind>) {
        if let Some(ingester) = self.ingesters.read().get(&camera_id) {
            ingester.set_codec_pin(codec);
        }
    }

    fn remove_camera_ingester(&self, camera_id: CameraId) {
        self.recording_health.remove(camera_id);
        self.alert_inflight.lock().remove(&camera_id);
        self.alert_box_timelines.write().remove(&camera_id);
        // Bind through a `let` statement, not an `if let` scrutinee: under
        // edition 2021 the latter holds the write guard for the whole body,
        // which would block every reader behind this teardown.
        let removed = self.ingesters.write().remove(&camera_id);
        if let Some(ing) = removed {
            // Stop the supervisor + hand the GStreamer pipeline to
            // the detached teardown pool regardless of how many
            // other `Arc<PreRollIngester>` clones exist (a
            // per-camera supervisor's `SharedRtspSource`, an
            // in-flight clip's snapshot Arc). Without this, those
            // clones would keep the struct alive past the map
            // removal, the supervisor task we're about to lose
            // track of would keep reconnecting forever, and a
            // misconfigured camera that was added then deleted
            // would leak GstPipelines at the reconnect-backoff rate
            // until process exit.
            ing.shutdown();
            info!(camera_id, "pre-roll ingester removed (hot-remove)");
        }
    }

    fn set_camera_analysis_ingester(
        &self,
        camera_id: CameraId,
        analysis_url: Option<&str>,
        max_fps: u32,
        rgb_w: u32,
        rgb_h: u32,
        codec: CodecKind,
    ) -> Result<(), RecorderError> {
        let Some(url) = analysis_url else {
            if let Some(prev) = self.analysis_ingesters.write().remove(&camera_id) {
                prev.shutdown();
                // Decode health is keyed per camera and tracks whichever
                // session currently feeds analysis. Handing it back to the
                // main stream without resetting leaves the substream's
                // cumulative counters attributed to a different geometry,
                // and Phase 1 multiplies those by width x height.
                if let Some(h) = self.decode_health.as_ref() {
                    h.reset(camera_id);
                }
                info!(camera_id, "analysis substream session removed");
            }
            return Ok(());
        };
        // The engine calls this again on every reconcile pass: a no-op for a
        // running session, and a retry for one the SPEC-069 fallback shut
        // down, which is logged once, by the fallback, not on every retry.
        let retry = match self.analysis_ingesters.read().get(&camera_id) {
            Some(existing) if existing.url() == url && existing.codec() == codec => {
                if !existing.is_shutdown() {
                    return Ok(());
                }
                true
            }
            _ => false,
        };
        // At the main tap's frame when there is one: the crowd resize moves
        // it with the supervisor, while a retry passes the frame the camera
        // started at, so a session rebuilt after a resize would otherwise
        // feed the supervisor frames of a size it no longer runs at.
        let (rgb_w, rgb_h) = match self.ingesters.read().get(&camera_id) {
            Some(main) if main.has_rgb_tap() => (main.rgb_w(), main.rgb_h()),
            _ => (rgb_w, rgb_h),
        };
        // pre_roll_secs = 0: this session exists only to decode. Its
        // ring never accumulates and nothing subscribes to its NAL
        // broadcast — clips come from the main session's.
        let new_ing = PreRollIngester::new_with_rgb(
            camera_id,
            url.to_string(),
            0,
            codec,
            self.decode_mode,
            max_fps,
            rgb_w,
            rgb_h,
            self.decode_health.clone(),
        )
        .map_err(|e| RecorderError::Io(std::io::Error::other(format!("analysis ingester: {e}"))))?;
        if let Some(prev) = self.analysis_ingesters.write().insert(camera_id, new_ing) {
            prev.shutdown();
        }
        // Analysis moves to a different stream at a different resolution, so
        // the camera's cumulative decode counters no longer describe one
        // geometry. Reset rather than blend. A retry does not move it: the
        // running source reads the main stream until it takes the new session
        // up, and resets them then.
        if !retry {
            if let Some(h) = self.decode_health.as_ref() {
                h.reset(camera_id);
            }
        }
        if retry {
            debug!(camera_id, codec = %codec, "analysis substream session started again (retry)");
        } else {
            info!(camera_id, codec = %codec, "analysis substream session started");
        }
        Ok(())
    }

    fn shared_frame_source(
        &self,
        camera_id: CameraId,
    ) -> Option<Box<dyn crate::source::FrameSource + Send>> {
        let read = self.ingesters.read();
        let ing = read.get(&camera_id)?;
        if !ing.has_rgb_tap() {
            // Ingester built without RGB tap (legacy path / test
            // construction). Returning None has the supervisor
            // open its own RtspSource — fine on cameras that allow
            // multiple sessions, but the whole point of this trait
            // method is to AVOID that on single-session firmwares.
            return None;
        }
        Some(Box::new(crate::source::SharedRtspSource {
            camera_id,
            ingester: ing.clone(),
            // A session the SPEC-069 fallback already shut down must not be
            // handed to a new source: `subscribe_frames` would still return
            // a receiver, the main RGB valve would be closed for it, and the
            // camera would analyse nothing until the grace window expired —
            // once per supervisor restart, forever. Nor may one that has not
            // delivered yet, for the same reason: while a substream stays
            // refused, the engine's retry sits here most of the time. The
            // new source starts on the main stream and its watch takes such
            // a session up once it delivers.
            analysis: self
                .live_analysis_ingester(camera_id)
                .filter(|a| a.has_delivered()),
            analysis_sessions: Arc::clone(&self.analysis_ingesters),
            decode_health: self.decode_health.clone(),
            analysis_stream: self.analysis_stream.clone(),
        }))
    }

    fn resize_camera_rgb_tap(
        &self,
        camera_id: CameraId,
        new_rgb_w: u32,
        new_rgb_h: u32,
    ) -> Result<bool, RecorderError> {
        // Boot and `start_camera` build a camera's main and analysis taps at
        // one frame, the supervisor's, and `SharedRtspSource` falls back from
        // the analysis session to the main tap without telling the
        // supervisor. So both taps move: the main one alone leaves the
        // supervisor reading analysis frames of the old size, and the
        // analysis one alone leaves a fallback reading main frames of it.
        let main = self.resize_tap(false, camera_id, new_rgb_w, new_rgb_h)?;
        let analysis = self.live_analysis_ingester(camera_id).is_some()
            && self.resize_tap(true, camera_id, new_rgb_w, new_rgb_h)?;
        Ok(main || analysis)
    }

    fn push_alert_boxes(
        &self,
        camera_id: CameraId,
        ts: DateTime<Utc>,
        boxes: Vec<BurnBox>,
        sup_w: u32,
        sup_h: u32,
    ) {
        let cfg = &self.alert_clips_cfg;
        if !self.alert_clips_active() {
            return;
        }
        // Keep a little more than the widest possible window so the
        // pre-roll is always covered even under coalescing.
        let retain = Duration::from_secs(u64::from(cfg.pre_secs + cfg.post_secs + 2));
        let existing = self.alert_box_timelines.read().get(&camera_id).cloned();
        let timeline = match existing {
            Some(t) => t,
            None => {
                let t = Arc::new(PlMutex::new(BoxTimeline::new(retain)));
                self.alert_box_timelines
                    .write()
                    .insert(camera_id, t.clone());
                t
            }
        };
        timeline.lock().push(BoxFrame {
            ts,
            boxes,
            sup_w,
            sup_h,
        });
    }

    async fn arm_alert_clip(
        &self,
        camera_id: CameraId,
        alert_ts: DateTime<Utc>,
    ) -> Option<AlertClipId> {
        let cfg = self.alert_clips_cfg.clone();
        if !self.alert_clips_active() {
            return None;
        }
        let health = self.recording_health.begin(camera_id, RecordingKind::Alert);
        let failure = health.guard("alert recording could not be started");
        // Honor the disk-full panic watermark, exactly as `open()` does for
        // motion clips. Without this an alert clip is armed on a critically
        // full disk, and its encoder pipeline (blocking appsrc → filesink)
        // stalls forever on writes that can never complete, permanently
        // wedging a tokio blocking thread. Enough stalled encoders saturate
        // the blocking pool and freeze every camera pipeline at once.
        if self.is_panic() {
            debug!(camera_id, "recorder refused alert clip (panic mode)");
            return None;
        }
        let deadline_ms = alert_ts.timestamp_millis() + i64::from(cfg.post_secs) * 1000;

        // Coalesce into an in-flight builder whose window is still open
        // (one clip per motion burst). The parking_lot guard is dropped
        // at the end of this block — never held across an await.
        {
            let inflight = self.alert_inflight.lock();
            if let Some(entry) = inflight.get(&camera_id) {
                if Utc::now().timestamp_millis() < entry.deadline.load(Ordering::Acquire) {
                    let cur = entry.deadline.load(Ordering::Acquire);
                    entry
                        .deadline
                        .store(cur.max(deadline_ms), Ordering::Release);
                    failure.complete();
                    return Some(entry.alert_clip_id);
                }
            }
        }

        // Start a fresh alert clip — but only if a build slot is free
        // (BUG-168). Taken here, after coalescing (a coalescing alert
        // joins a build that already holds a permit) and before the
        // pre-roll snapshot and the row insert, so a shed alert costs
        // neither memory nor a row. `try_acquire` and not `acquire`:
        // a builder waiting for a permit still holds its window, so
        // queueing is the same memory exhaustion with more steps.
        let Ok(build_slot) = self.alert_build_slots.clone().try_acquire_owned() else {
            let shed = self.alert_clips_shed.fetch_add(1, Ordering::Relaxed) + 1;
            health.fail("alert recording refused because all build slots are busy");
            failure.complete();
            warn!(
                camera_id,
                max_concurrent = MAX_CONCURRENT_ALERT_CLIP_BUILDS,
                shed_total = shed,
                "alert clip refused: every build slot is busy; encodes are not \
                 keeping up with alerts"
            );
            return None;
        };

        let ingester = self.ingesters.read().get(&camera_id).cloned()?;
        let codec = ingester.stream_codec();
        // Snapshot + trim the pre-roll ring; derive the window-start
        // wall-clock from the trimmed pre span so per-frame box lookup
        // lands on the right instant.
        let pre = trim_preroll(
            ingester.snapshot(),
            Duration::from_secs(u64::from(cfg.pre_secs)),
        );
        let pre_span = match (
            pre.first().and_then(|s| s.pts),
            pre.last().and_then(|s| s.pts),
        ) {
            (Some(a), Some(b)) if b >= a => b - a,
            _ => Duration::from_secs(u64::from(cfg.pre_secs)),
        };
        let window_start = alert_ts
            - chrono::Duration::from_std(pre_span)
                .unwrap_or_else(|_| chrono::Duration::seconds(i64::from(cfg.pre_secs)));
        // `pre_span` stamps `window_start`, so a span that disagrees with the
        // sample count is what mis-dates a clip against its own alert.
        info!(
            camera_id,
            pre_samples = pre.len(),
            pre_span_ms = pre_span.as_millis() as u64,
            pre_secs = cfg.pre_secs,
            "alert clip pre-roll window"
        );
        let rel = alert_clip_rel_path(camera_id, window_start);
        let alert_clip_id = match self
            .store
            .insert_alert_clip(&NewAlertClip {
                camera_id,
                started_at: window_start,
                path: rel.to_string_lossy().into_owned(),
            })
            .await
        {
            Ok(id) => id,
            Err(e) => {
                warn!(camera_id, "alert clip row insert failed: {e}");
                return None;
            }
        };
        // Subscribe to the live tap NOW so the post window loses no
        // samples between arm and the spawned collector starting.
        let live_rx = ingester.subscribe();
        let timeline = self.alert_box_timelines.read().get(&camera_id).cloned();
        let deadline = Arc::new(AtomicI64::new(deadline_ms));
        self.alert_inflight.lock().insert(
            camera_id,
            AlertInflight {
                alert_clip_id,
                deadline: deadline.clone(),
            },
        );

        tokio::spawn(run_alert_clip_builder(
            self.store.clone(),
            self.clips_dir.clone(),
            self.alert_inflight.clone(),
            cfg,
            camera_id,
            codec,
            alert_clip_id,
            window_start,
            pre,
            live_rx,
            timeline,
            deadline,
            self.alert_cold_kick.clone(),
            build_slot,
            health,
        ));
        failure.complete();
        Some(alert_clip_id)
    }
}

/// Compute the lower-case hex sha256 of `path`. Reads the file in
/// 1 MiB chunks on a blocking task so the tokio worker pool stays
/// free while a 50 MB clip hashes (~50 ms on NVMe). Surfaced as an
/// `io::Error` on any failure so the caller can swallow it (and
/// store sha256=NULL) without leaking a Box<dyn Error>.
async fn hash_file_sha256(path: &Path) -> std::io::Result<String> {
    use sha2::{Digest, Sha256};
    use tokio::io::AsyncReadExt;

    let mut f = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 20]; // 1 MiB
    loop {
        let n = f.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(hex, "{b:02x}");
    }
    Ok(hex)
}

/// Re-aggregate a single logical access unit that the upstream
/// ingester's h264parse split across two appsink emissions sharing
/// one PTS (the InSight 192.168.1.66 cameras do this — see the
/// module docstring for the full pathology).
///
/// State: caller holds a mutable `Option<NalSample>` slot. For each
/// incoming `NalSample`:
///
/// * If the slot is empty, store `incoming` there and return `None`.
/// * If the slot's `pts` matches `incoming.pts` (and both are
///   `Some`), concatenate `incoming.data` onto the pending sample's
///   data, OR-combine `is_keyframe`, prefer the earlier `dts`, and
///   return `None`. The merged sample stays in the slot.
/// * Otherwise the pending sample is now complete — swap it out and
///   return it; `incoming` takes its place in the slot.
///
/// Callers are responsible for draining the slot when no more
/// samples are coming (end of snapshot, stop signal, inactivity
/// timer). Returning `None` does **not** mean "drop this sample";
/// it means "still buffering".
fn coalesce_same_pts(
    pending: &mut Option<NalSample>,
    incoming: NalSample,
    codec: CodecKind,
) -> Option<NalSample> {
    match pending.take() {
        None => {
            *pending = Some(incoming);
            None
        }
        Some(prev) => {
            // Two reasons to merge:
            //  (a) Both samples carry the same Some(pts) — classic
            //      InSight split where h264parse emits an AU as two
            //      callbacks sharing one PTS.
            //  (b) `prev` does NOT contain a slice NAL (only AUD/
            //      SEI/SPS/PPS) — it's an incomplete access unit
            //      that MUST be glued onto the next sample
            //      regardless of PTS, because mp4mux cannot mux a
            //      header-only buffer (it lands as a 35–60 byte
            //      "missing picture in access unit" stub that
            //      Chrome's decoder drops along with the *next*
            //      real slice, smearing motion macroblocks across
            //      every P-frame until the next IDR). This catches
            //      firmware revisions where the second half of the
            //      split AU arrives with a synthesized-different
            //      PTS (e.g. ingester-side `last + 33 ms` fallback)
            //      OR with no PTS at all.
            //
            // Two None-PTS samples that BOTH contain a slice are
            // NOT considered a match — the PTS-synthesis path in
            // push_sample handles them individually, and merging
            // by accident would lose frames if a source ever
            // legitimately emits multiple PTS-less complete
            // frames in a row.
            let same_pts = prev.pts.is_some() && prev.pts == incoming.pts;
            let prev_incomplete = !contains_slice_nal(&prev.data, codec);
            if same_pts || prev_incomplete {
                let mut merged = prev;
                merged.data = [&merged.data[..], &incoming.data[..]].concat().into();
                merged.is_keyframe = merged.is_keyframe || incoming.is_keyframe;
                // Prefer the earlier (smaller) dts so monotonic
                // expectations downstream still hold.
                merged.dts = match (merged.dts, incoming.dts) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                // If `prev` was a header-only stub and we just
                // glued the slice on, inherit incoming's PTS
                // when prev had none (otherwise mp4mux still
                // wouldn't have a usable timestamp).
                if merged.pts.is_none() {
                    merged.pts = incoming.pts;
                }
                *pending = Some(merged);
                None
            } else {
                *pending = Some(incoming);
                Some(prev)
            }
        }
    }
}

/// Scan an annex-B byte-stream for at least one VCL slice NAL.
///
/// For **H.264**, that's nal_unit_type 1 (non-IDR slice) or 5 (IDR
/// slice). The NAL unit header is 1 byte; type is bits [4:0] of the
/// byte immediately after the start code.
///
/// For **H.265**, that's any nal_unit_type 0..=31 (trailing /
/// leading / IRAP slice NALs are all in this range; non-VCL units
/// are 32..=63). The NAL unit header is 2 bytes; type is bits [6:1]
/// of the FIRST byte after the start code, i.e. `(byte >> 1) & 0x3F`.
///
/// Returns `true` if any slice NAL is present, `false` if the buffer
/// carries only non-VCL units (AUD, SEI, VPS/SPS/PPS, etc.). A buffer
/// without a slice is by definition NOT a complete access unit and
/// must not be muxed on its own — see [`coalesce_same_pts`] for the
/// rationale.
fn contains_slice_nal(data: &[u8], codec: CodecKind) -> bool {
    let is_h265 = codec.base() == "h265";
    let mut i = 0;
    while i + 3 < data.len() {
        let four = data[i] == 0 && data[i + 1] == 0 && data[i + 2] == 0 && data[i + 3] == 1;
        let three = data[i] == 0 && data[i + 1] == 0 && data[i + 2] == 1;
        let header_off = if four {
            i + 4
        } else if three {
            i + 3
        } else {
            i += 1;
            continue;
        };
        if header_off < data.len() {
            let is_slice = if is_h265 {
                let nal_type = (data[header_off] >> 1) & 0x3f;
                nal_type <= 31
            } else {
                let nal_type = data[header_off] & 0x1f;
                nal_type == 1 || nal_type == 5
            };
            if is_slice {
                return true;
            }
        }
        i = header_off;
    }
    false
}

/// Push one [`NalSample`] into appsrc, rebasing PTS/DTS so the
/// recording's timeline starts at zero. `appsrc` is configured with
/// `block=true`, so this call may block on filesink/disk pressure;
/// callers MUST run it inside a `spawn_blocking` (the live pump
/// already does, the snapshot prepend in `open()` runs once on the
/// open path which is acceptable).
///
/// **PTS is ALWAYS set on the outgoing buffer**, even when
/// `sample.pts` is `None`. mp4mux/qtmux silently rejects every
/// buffer after the first that has no PTS — the on-disk file
/// stays as a 864-byte ftyp+moov stub, the close drain trips
/// `Could not multiplex stream.`, and no operator-visible error
/// is logged from inside the muxer itself. Some IP cameras (the
/// InSight at `192.168.1.66` on our test bench, for one) drop
/// PTS on individual delta frames; we'd lose every clip from
/// those cameras without this synthesis.
///
/// Fallback chain when `sample.pts` is `None`:
///
///   1. Use `sample.dts` rebased.
///   2. Use `last_written_pts_ns + fallback_interval_ns` (i.e.
///      assume the camera's nominal frame rate).
///   3. Use `0` (only fires for the very first sample of a clip
///      when both PTS and DTS are missing — vanishingly rare
///      because the pre-roll keyframe almost always carries a
///      PTS, and even if it doesn't `0` is a perfectly valid
///      start time for mp4mux).
///
/// Returns the PTS (in rebased nanoseconds) that was actually
/// written to the buffer so the caller can use it as the
/// synthesis anchor for the next sample.
pub(crate) fn push_sample(
    appsrc: &AppSrc,
    sample: &NalSample,
    base_pts: Duration,
    last_written_pts_ns: Option<u64>,
    fallback_interval_ns: u64,
) -> Result<u64, String> {
    let mut buf =
        gst::Buffer::with_size(sample.data.len()).map_err(|e| format!("alloc gst::Buffer: {e}"))?;
    let pts_ns: u64;
    {
        let buf_mut = buf.get_mut().ok_or("buffer not unique")?;
        let mut map = buf_mut
            .map_writable()
            .map_err(|e| format!("map_writable: {e}"))?;
        map.copy_from_slice(&sample.data);
        drop(map);

        // Resolve a PTS we can hand to mp4mux. Synthesis order
        // matches the docstring above.
        let raw_pts_ns: u64 = if let Some(pts) = sample.pts {
            pts.saturating_sub(base_pts).as_nanos() as u64
        } else if let Some(dts) = sample.dts {
            dts.saturating_sub(base_pts).as_nanos() as u64
        } else {
            last_written_pts_ns
                .map(|prev| prev.saturating_add(fallback_interval_ns))
                .unwrap_or(0)
        };
        // mp4mux requires monotonic-non-decreasing PTS. If a
        // jittery source backslides, nudge forward by 1 ns so
        // the muxer still accepts the buffer rather than
        // tripping the same silent-reject pathology we synth'd
        // around in the first place.
        pts_ns = match last_written_pts_ns {
            Some(prev) if raw_pts_ns < prev => prev.saturating_add(1),
            _ => raw_pts_ns,
        };
        buf_mut.set_pts(gst::ClockTime::from_nseconds(pts_ns));

        // DTS: prefer the source's value when present, else mirror
        // the (possibly synthesised) PTS. IP cameras don't emit
        // B-frames over RTSP so DTS == PTS is correct for the
        // fallback case.
        let dts_ns: u64 = if let Some(dts) = sample.dts {
            dts.saturating_sub(base_pts).as_nanos() as u64
        } else {
            pts_ns
        };
        buf_mut.set_dts(gst::ClockTime::from_nseconds(dts_ns));

        if !sample.is_keyframe {
            buf_mut.set_flags(gst::BufferFlags::DELTA_UNIT);
        }
    }
    appsrc
        .push_buffer(buf)
        .map_err(|e| format!("appsrc push_buffer: {e:?}"))?;
    Ok(pts_ns)
}

/// Default inter-frame interval used by [`push_sample`] when a
/// buffer arrives with neither PTS nor DTS. 30 fps (≈33.3 ms) is
/// the safe default — every IP camera we ship for runs at 25 or
/// 30 fps and synthesising a 33 ms gap for a 25 fps stream just
/// stretches the wall-clock timeline by 33 %, which is still
/// playable and only affects samples whose PTS was missing in
/// the first place.
const FALLBACK_FRAME_INTERVAL_NS: u64 = 33_333_333;

/// Smallest closed clip file that can hold any video. An mp4 with no
/// samples is an ftyp+moov stub of well under this.
const MIN_PLAYABLE_CLIP_BYTES: u64 = 1024;

/// Why a closed clip holds no playable media, or `None` if it may. The
/// file is the decisive signal (a missing file is 0 bytes): a stub fails
/// the clip outright, whatever its wall-clock span (#358). The media
/// timeline is not consulted -- it reads 0 for a real clip whenever the
/// live pump timed out or panicked before reporting its stats.
fn empty_clip_reason(file_bytes: u64) -> Option<&'static str> {
    (file_bytes < MIN_PLAYABLE_CLIP_BYTES).then_some("clip file under 1 KiB")
}

/// How much of a closed clip [`clip_layout_fault`] reads. mp4mux's
/// fragmented `moov` holds no sample tables (~1 KB, ~166 B more per extra
/// sample entry), so its `ftyp` + `moov` and the next box header always fit.
const CLIP_HEAD_BYTES: u64 = 64 * 1024;

async fn read_clip_head(path: &Path) -> std::io::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let mut head = Vec::new();
    fs::File::open(path)
        .await?
        .take(CLIP_HEAD_BYTES)
        .read_to_end(&mut head)
        .await?;
    Ok(head)
}

/// Why a closed clip's top-level layout is damaged, or `None` when it
/// starts `ftyp`, `moov`, `moof`. The #376 shape is a `moov` rewritten
/// larger at EOS over the first `moof`, which leaves garbage where the
/// `moof` began and the clip undecodable from offset 0.
fn clip_layout_fault(head: &[u8]) -> Option<&'static str> {
    let box_at = |off: usize| {
        let h = head.get(off..off.checked_add(8)?)?;
        let size = u32::from_be_bytes([h[0], h[1], h[2], h[3]]) as usize;
        Some((size, [h[4], h[5], h[6], h[7]]))
    };
    let ftyp = match box_at(0) {
        Some((size, kind)) if &kind == b"ftyp" && size >= 8 => size,
        _ => return Some("first box is not ftyp"),
    };
    let moov = match box_at(ftyp) {
        Some((size, kind)) if &kind == b"moov" && size >= 8 => size,
        _ => return Some("box after ftyp is not moov"),
    };
    match box_at(ftyp + moov) {
        Some((_, kind)) if &kind == b"moof" => None,
        Some(_) => Some("box after moov is not moof"),
        None => Some("nothing readable after moov"),
    }
}

/// Convert the muxer's last-accepted rebased PTS into a clip duration
/// in milliseconds. The PTS is the *start* of the final sample, so one
/// frame interval is added to account for that frame's own on-screen
/// time. `None` (no PTS was reported, e.g. the pump's stats were lost)
/// yields 0, which `close()` treats as "fall back to the wall clock".
fn media_duration_ms(last_written_pts_ns: Option<u64>) -> i64 {
    last_written_pts_ns
        .map(|ns| ((ns + FALLBACK_FRAME_INTERVAL_NS) / 1_000_000) as i64)
        .unwrap_or(0)
}

/// Forward live broadcast samples into appsrc until the stop signal
/// fires. De-dups against the snapshot tail by skipping any sample
/// whose PTS is `<=` the last PTS we pushed during snapshot prepend.
/// Each push runs inside `spawn_blocking` because appsrc is
/// configured with `block=true` and the underlying push can stall
/// for tens of ms on filesink/disk pressure.
///
/// One clip holds one stream epoch (#375/#376): `clip_epoch` is the
/// pre-roll snapshot's, or the first live keyframe's when the snapshot was
/// empty. The first sample of any other epoch ends the clip's media — the
/// pump pushes nothing from it on, sets `epoch_ended` so the supervisor
/// rotates, and returns. So the PTS de-dup only ever compares samples of
/// one timeline, and mp4mux never sees a second SPS.
///
/// `base_pts` is `None` when the prepend pushed nothing (the ring is empty
/// right after an epoch change, but the broadcast already carries the new
/// epoch's deltas). The pump then drops samples until the first keyframe
/// and rebases the clip on its PTS, so the clip starts decodable and its
/// duration is its content rather than the epoch's raw PTS.
///
/// Runs in two phases. Until `gate` resolves the clip row does not
/// exist yet and the pre-roll prepend is still writing the head of
/// the timeline, so the pump only *buffers* what it reads off the
/// broadcast. Draining from t=0 is the whole point: an unpolled
/// `broadcast::Receiver` loses its oldest samples (IDR first) once
/// the ring wraps. Once the gate opens the backlog is flushed in
/// order and the pump streams normally.
///
/// Same-PTS coalescing: an in-flight `pending` slot holds the most
/// recent NalSample until either (a) a new sample arrives with a
/// different PTS (flush `pending`, replace), (b) a new sample
/// arrives with the same PTS (concatenate into `pending`), or (c)
/// the 200 ms flush timer fires without a new arrival (flush
/// `pending` so a stalled stream doesn't strand the last AU). See
/// the module docstring + [`coalesce_same_pts`] for the pathology.
#[allow(clippy::too_many_arguments)]
async fn run_live_pump(
    camera_id: CameraId,
    codec: CodecKind,
    appsrc: AppSrc,
    mut live_rx: broadcast::Receiver<NalSample>,
    mut base_pts: Option<Duration>,
    gate: oneshot::Receiver<PumpGate>,
    mut stop: oneshot::Receiver<()>,
    mut clip_epoch: Option<u64>,
    epoch_ended: Arc<AtomicBool>,
    media_written: Arc<AtomicU64>,
) -> PumpStats {
    let mut stats = PumpStats::default();
    let mut pending: Option<NalSample> = None;
    // Samples read off the broadcast before the pre-roll gate opened.
    // Sized for ~2 min at 30 fps: the gate normally opens in
    // milliseconds, so this only has to absorb a pathological SQLite
    // stall, and it is bounded so a wedged `open()` cannot grow it
    // without limit.
    const PUMP_GATE_BACKLOG_MAX: usize = 4096;
    let mut backlog: std::collections::VecDeque<NalSample> =
        std::collections::VecDeque::with_capacity(64);
    // Inactivity flush: if no new sample arrives within 200 ms,
    // drain `pending` so a stalled or low-FPS stream doesn't sit
    // on the last buffered AU forever. 200 ms is well over 6× a
    // 30 fps inter-frame interval — a healthy stream will always
    // displace `pending` on the next recv() before the timer fires.
    const LIVE_PUMP_FLUSH_AFTER: Duration = Duration::from_millis(200);

    // Local helper: apply the de-dup + coalesce policy to one sample,
    // pushing whatever that flushes. Shared by the gate-backlog drain
    // and the steady-state loop so both obey identical ordering rules.
    #[allow(clippy::too_many_arguments)]
    async fn handle_sample(
        camera_id: CameraId,
        clip_id: ClipId,
        codec: CodecKind,
        appsrc: &AppSrc,
        sample: NalSample,
        base_pts: &mut Option<Duration>,
        pending: &mut Option<NalSample>,
        last_pushed_pts: &mut Option<Duration>,
        last_written_pts_ns: &mut Option<u64>,
        clip_epoch: &mut Option<u64>,
        epoch_ended: &AtomicBool,
    ) -> Result<(), ()> {
        // Empty snapshot: the clip's epoch is its first keyframe's, not
        // that of a delta the keyframe gate below would drop anyway.
        if clip_epoch.is_none() && !sample.is_keyframe {
            return Ok(());
        }
        if sample.epoch != *clip_epoch.get_or_insert(sample.epoch) {
            // Flush a pending AU of the clip's own epoch first, as the
            // stop path does, and only if it carries a slice.
            if let Some(last) = pending.take() {
                if contains_slice_nal(&last.data, codec) {
                    let _ = push_one(
                        camera_id,
                        clip_id,
                        appsrc,
                        last,
                        *base_pts,
                        last_pushed_pts,
                        last_written_pts_ns,
                    )
                    .await;
                }
            }
            epoch_ended.store(true, Ordering::Release);
            info!(
                camera_id,
                clip_id, "live pump: stream epoch changed; ending this clip's media"
            );
            return Err(());
        }
        // De-dup: skip anything whose PTS is at-or-before the last
        // sample we pushed from the snapshot.
        if let (Some(spts), Some(last)) = (sample.pts, *last_pushed_pts) {
            if spts <= last {
                return Ok(());
            }
        }
        // Empty pre-roll: start the clip on its first keyframe, as the
        // ring would, and rebase the timeline there.
        if base_pts.is_none() {
            if !sample.is_keyframe {
                return Ok(());
            }
            *base_pts = Some(sample.pts.unwrap_or(Duration::ZERO));
            debug!(
                camera_id,
                clip_id,
                base_pts = ?base_pts,
                "live pump: empty pre-roll; clip starts on the first live keyframe"
            );
        }
        if let Some(to_push) = coalesce_same_pts(pending, sample, codec) {
            push_one(
                camera_id,
                clip_id,
                appsrc,
                to_push,
                *base_pts,
                last_pushed_pts,
                last_written_pts_ns,
            )
            .await?;
        }
        Ok(())
    }

    // Local helper: push one sample, updating cursor state. Returns
    // `Ok(())` on success or `Err(())` if the push failed (caller
    // should bail out of the pump). Logging happens inside.
    async fn push_one(
        camera_id: CameraId,
        clip_id: ClipId,
        appsrc: &AppSrc,
        sample: NalSample,
        base_pts: Option<Duration>,
        last_pushed_pts: &mut Option<Duration>,
        last_written_pts_ns: &mut Option<u64>,
    ) -> Result<(), ()> {
        // Set before the first push: by the prepend, or by
        // `handle_sample` at the first live keyframe.
        let base_pts = base_pts.unwrap_or_default();
        let push_appsrc = appsrc.clone();
        let pushed_pts = sample.pts;
        let anchor = *last_written_pts_ns;
        let result = tokio::task::spawn_blocking(move || {
            push_sample(
                &push_appsrc,
                &sample,
                base_pts,
                anchor,
                FALLBACK_FRAME_INTERVAL_NS,
            )
        })
        .await;
        match result {
            Ok(Ok(written_pts_ns)) => {
                *last_written_pts_ns = Some(written_pts_ns);
                if let Some(spts) = pushed_pts {
                    *last_pushed_pts = Some(spts);
                }
                Ok(())
            }
            Ok(Err(e)) => {
                warn!(camera_id, clip_id, error = %e, "live pump push failed; ending pump");
                Err(())
            }
            Err(join_err) => {
                warn!(camera_id, clip_id, error = %join_err, "live pump spawn_blocking panicked; ending pump");
                Err(())
            }
        }
    }

    // ---- Phase 1: buffer until the pre-roll gate opens ----
    //
    // The clip row does not exist yet and the pre-roll prepend still
    // owns the head of the timeline, so we cannot push. We *must*
    // still drain `live_rx`: an unpolled broadcast receiver loses its
    // OLDEST entries when the ring wraps, and the oldest entry is the
    // GOP's IDR.
    let mut gate = gate;
    let gate = loop {
        tokio::select! {
            biased;
            _ = &mut stop => {
                debug!(camera_id, "live pump stopped before the pre-roll gate opened");
                return stats;
            }
            opened = &mut gate => match opened {
                Ok(g) => break g,
                Err(_) => {
                    // open() failed after spawning us and dropped the
                    // sender. Nothing to record.
                    debug!(camera_id, "pre-roll gate dropped; ending pump");
                    return stats;
                }
            },
            recv = live_rx.recv() => match recv {
                Ok(sample) => {
                    if backlog.len() >= PUMP_GATE_BACKLOG_MAX {
                        // Should be unreachable: the gate opens after
                        // one SQLite INSERT plus the pre-roll push, and
                        // the cap is ~2 min of 30 fps video. If we do
                        // hit it, drop-oldest matches broadcast's own
                        // policy and we account for it.
                        backlog.pop_front();
                        stats.dropped += 1;
                    }
                    backlog.push_back(sample);
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    stats.dropped += n;
                    warn!(
                        camera_id, dropped = n,
                        "live pump lagged before the pre-roll gate opened; samples dropped"
                    );
                }
                Err(broadcast::error::RecvError::Closed) => {
                    debug!(camera_id, "live broadcast closed before the gate; ending pump");
                    return stats;
                }
            }
        }
    };
    let PumpGate {
        clip_id,
        mut last_pushed_pts,
        mut last_written_pts_ns,
    } = gate;

    // ---- Phase 2: flush the backlog, then stream ----
    let buffered = backlog.len();
    for sample in backlog.drain(..) {
        if handle_sample(
            camera_id,
            clip_id,
            codec,
            &appsrc,
            sample,
            &mut base_pts,
            &mut pending,
            &mut last_pushed_pts,
            &mut last_written_pts_ns,
            &mut clip_epoch,
            &epoch_ended,
        )
        .await
        .is_err()
        {
            stats.last_written_pts_ns = last_written_pts_ns;
            return stats;
        }
    }
    if buffered > 0 {
        debug!(
            camera_id,
            clip_id,
            buffered,
            dropped = stats.dropped,
            "live pump flushed pre-roll gate backlog"
        );
    }

    loop {
        media_written.fetch_max(
            media_duration_ms(last_written_pts_ns) as u64,
            Ordering::AcqRel,
        );
        tokio::select! {
            biased;
            _ = &mut stop => {
                debug!(camera_id, clip_id, "live pump received stop signal");
                if let Some(last) = pending.take() {
                    if contains_slice_nal(&last.data, codec) {
                        let _ = push_one(
                            camera_id, clip_id, &appsrc, last, base_pts,
                            &mut last_pushed_pts, &mut last_written_pts_ns,
                        ).await;
                    } else {
                        debug!(
                            camera_id, clip_id,
                            size = last.data.len(),
                            "dropping pending tail at stop: header-only stub (no slice NAL)"
                        );
                    }
                }
                break;
            }
            _ = tokio::time::sleep(LIVE_PUMP_FLUSH_AFTER), if pending.is_some() => {
                // Inactivity flush — the pending AU has been
                // sitting here longer than a reasonable inter-
                // frame interval. If it carries a slice, push it
                // as-is. If it's a header-only stub waiting for
                // its slice that never came, drop it rather than
                // letting mp4mux land a "missing picture" 35-byte
                // stub (visible decoder error, smears motion
                // macroblocks in downstream playback until the
                // next IDR).
                if let Some(last) = pending.take() {
                    if !contains_slice_nal(&last.data, codec) {
                        debug!(
                            camera_id, clip_id,
                            size = last.data.len(),
                            "dropping pending tail at inactivity flush: header-only stub (no slice NAL)"
                        );
                    } else if push_one(
                        camera_id, clip_id, &appsrc, last, base_pts,
                        &mut last_pushed_pts, &mut last_written_pts_ns,
                    ).await.is_err() {
                        break;
                    }
                }
            }
            recv = live_rx.recv() => match recv {
                Ok(sample) => {
                    if handle_sample(
                        camera_id, clip_id, codec, &appsrc, sample, &mut base_pts,
                        &mut pending, &mut last_pushed_pts, &mut last_written_pts_ns,
                        &mut clip_epoch, &epoch_ended,
                    ).await.is_err() {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    stats.dropped += n;
                    warn!(camera_id, clip_id, dropped = n, "live pump lagged; samples dropped");
                    // Fall through and keep recv()ing from the new
                    // tail — short glitch in the recording but the
                    // clip continues. The count is stamped on the
                    // clip row at close() so the gap is visible.
                }
                Err(broadcast::error::RecvError::Closed) => {
                    debug!(camera_id, clip_id, "live broadcast closed; ending pump");
                    break;
                }
            }
        }
    }

    stats.last_written_pts_ns = last_written_pts_ns;
    stats
}

/// M-Alert-Clip builder task. Collects the post window off the live tap
/// until the (coalesce-extendable) deadline, splices it after the
/// pre-roll snapshot, and runs the blocking decode -> burn-in ->
/// re-encode on the blocking pool, then stamps the `alert_clips` row
/// ready (or failed). Spawned per burst by
/// [`ClipRecorder::arm_alert_clip`].
///
/// `build_slot` is the caller's admission permit (BUG-168). It is held
/// for the whole function — collection *and* encode — because the window
/// is resident across both, and dropped when this returns.
#[allow(clippy::too_many_arguments)]
async fn run_alert_clip_builder(
    store: Arc<Store>,
    clips_dir: PathBuf,
    inflight: Arc<PlMutex<HashMap<CameraId, AlertInflight>>>,
    cfg: AlertClipsConfig,
    camera_id: CameraId,
    codec: CodecKind,
    alert_clip_id: AlertClipId,
    window_start: DateTime<Utc>,
    pre: Vec<NalSample>,
    mut live_rx: broadcast::Receiver<NalSample>,
    timeline: Option<Arc<PlMutex<BoxTimeline>>>,
    deadline: Arc<AtomicI64>,
    cold_kick: Option<Arc<Notify>>,
    build_slot: OwnedSemaphorePermit,
    health: RecordingAttempt,
) {
    let failure = health.guard("alert recording could not be completed");
    let build_started = std::time::Instant::now();
    // Collect the post window, deduping against the pre snapshot's tail
    // PTS (a sample can straddle the snapshot/live boundary).
    let pre_tail_pts = pre.iter().filter_map(|s| s.pts).next_back();
    // One stream epoch per clip (#375/#376): the pre-roll's, or the first
    // collected keyframe's when the pre-roll is empty. A sample of another
    // epoch ends the collection, so the clip ends early instead of
    // splicing two timelines.
    let mut epoch = pre.first().map(|s| s.epoch);
    let mut ended_on_epoch_change = false;
    // Hard cap on total collection so a continuous stream of coalescing
    // alerts can't extend the deadline forever and starve the encode.
    // Measured from now (~first arm) using the configured build timeout.
    let hard_cap_ms =
        Utc::now().timestamp_millis() + i64::from(cfg.build_timeout_secs.max(1)) * 1000;
    let mut post: Vec<NalSample> = Vec::new();
    let mut deduped: usize = 0;
    loop {
        let now = Utc::now().timestamp_millis();
        let dl = deadline.load(Ordering::Acquire).min(hard_cap_ms);
        if now >= dl {
            break;
        }
        let remaining = Duration::from_millis((dl - now).max(0) as u64);
        match tokio::time::timeout(remaining, live_rx.recv()).await {
            Ok(Ok(sample)) => {
                // Empty pre-roll: the window starts on its first keyframe and
                // takes that keyframe's epoch, as the live pump does.
                if epoch.is_none() && !sample.is_keyframe {
                    continue;
                }
                if sample.epoch != *epoch.get_or_insert(sample.epoch) {
                    ended_on_epoch_change = true;
                    break;
                }
                if let (Some(sp), Some(tp)) = (sample.pts, pre_tail_pts) {
                    if sp <= tp {
                        deduped += 1;
                        continue;
                    }
                }
                post.push(sample);
            }
            // Lagged: the broadcast dropped some samples; the clip has a
            // small gap but is still useful. Keep collecting.
            Ok(Err(broadcast::error::RecvError::Lagged(_))) => {}
            Ok(Err(broadcast::error::RecvError::Closed)) => break,
            // Timeout: re-check the deadline (a coalescing alert may have
            // extended it) and loop.
            Err(_) => {}
        }
    }

    // Splice pre + post into one keyframe-first window.
    // `deduped` separates "the post window collected nothing" from "it was
    // collected and then discarded against a stale pre-roll tail PTS".
    info!(
        camera_id,
        alert_clip_id,
        pre_samples = pre.len(),
        post_samples = post.len(),
        deduped,
        ended_on_epoch_change,
        "alert clip window collected"
    );
    let mut window = pre;
    window.extend(post);

    // Snapshot the box timeline for the encode (frame-aligned raw boxes).
    let box_frames = timeline
        .as_ref()
        .map(|t| t.lock().snapshot())
        .unwrap_or_default();

    let rel = alert_clip_rel_path(camera_id, window_start);
    let final_path = clips_dir.join(&rel);
    let partial_path = alert_clip_inflight_path(&clips_dir, &rel);
    if let Some(parent) = partial_path.parent() {
        let _ = fs::create_dir_all(parent).await;
    }

    let enc_partial = partial_path.clone();
    let max_w = cfg.max_encode_width;
    let result = tokio::task::spawn_blocking(move || {
        encode_alert_clip(
            &window,
            codec,
            &box_frames,
            window_start,
            &enc_partial,
            max_w,
        )
    })
    .await;

    match result {
        Ok(Ok(stats)) => {
            // Existence of the final path == "ready"; rename atomically.
            if let Err(e) = fs::rename(&partial_path, &final_path).await {
                warn!(camera_id, alert_clip_id, "alert clip rename failed: {e}");
                let _ = store.mark_alert_clip_failed(alert_clip_id).await;
            } else {
                // Hash the finalized MP4 so the cold replicator can PUT
                // it and stamp the cloud `clip_replicated` envelope's
                // `sha256_hex`. Alert clips are seconds long, so a
                // post-hoc read+hash is cheap. A hash failure is
                // non-fatal: the clip still serves local sinks; the
                // cold drain simply skips NULL-sha256 rows.
                let sha256 = match hash_file_sha256(&final_path).await {
                    Ok(h) => Some(h),
                    Err(e) => {
                        warn!(
                            camera_id,
                            alert_clip_id,
                            "alert clip sha256 failed; cloud replication will skip: {e}"
                        );
                        None
                    }
                };
                if let Err(e) = store
                    .mark_alert_clip_ready(
                        alert_clip_id,
                        stats.duration_ms,
                        stats.size_bytes,
                        sha256.as_deref(),
                    )
                    .await
                {
                    warn!(
                        camera_id,
                        alert_clip_id, "mark_alert_clip_ready failed: {e}"
                    );
                } else {
                    if sha256.is_some() {
                        health.succeed();
                        failure.complete();
                    }
                    info!(
                        camera_id,
                        alert_clip_id,
                        duration_ms = stats.duration_ms,
                        size_bytes = stats.size_bytes,
                        "alert clip ready"
                    );
                    // Wake the alert-clip uploader so it ships this alert
                    // clip to the cloud now (M-Alert-Clip cloud
                    // delivery) rather than on its 60 s backstop. Only
                    // meaningful when hashed (an un-hashed clip is
                    // skipped by the drain), so gate on `sha256`.
                    if sha256.is_some() {
                        if let Some(kick) = &cold_kick {
                            kick.notify_one();
                        }
                    }
                }
            }
        }
        Ok(Err(e)) => {
            warn!(camera_id, alert_clip_id, "alert clip encode failed: {e}");
            let _ = fs::remove_file(&partial_path).await;
            let _ = store.mark_alert_clip_failed(alert_clip_id).await;
        }
        Err(e) => {
            warn!(
                camera_id,
                alert_clip_id, "alert clip encode task join failed: {e}"
            );
            let _ = store.mark_alert_clip_failed(alert_clip_id).await;
        }
    }

    // Remove our in-flight entry — but only if it's still ours (a later
    // burst that reused the camera slot must not be evicted by us).
    let mut map = inflight.lock();
    if map.get(&camera_id).map(|e| e.alert_clip_id) == Some(alert_clip_id) {
        map.remove(&camera_id);
    }
    drop(map);

    // Free the build slot last, so the ceiling covers this build's
    // entire memory footprint (BUG-168).
    info!(
        camera_id,
        alert_clip_id,
        build_ms = build_started.elapsed().as_millis() as u64,
        "alert clip build finished"
    );
    drop(build_slot);
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_config::{CameraConfig, StoreConfig};
    use std::path::PathBuf;
    use url::Url;

    fn sample(pts_ms: Option<u64>, data: &[u8], is_kf: bool) -> NalSample {
        NalSample {
            pts: pts_ms.map(Duration::from_millis),
            dts: pts_ms.map(Duration::from_millis),
            is_keyframe: is_kf,
            data: bytes::Bytes::copy_from_slice(data),
            epoch: 0,
        }
    }

    /// Header-only AU: `[AUD, SEI]` byte-stream with no slice NAL.
    /// Mirrors the InSight 192.168.1.66 firmware that emits this as
    /// its own appsink callback before the slice arrives.
    fn header_only_au() -> Vec<u8> {
        // start code, NAL type 9 (AUD), AUD payload byte,
        // start code, NAL type 6 (SEI), SEI payload+RBSP trailing.
        vec![
            0, 0, 0, 1, 9, 0xF0, // AUD
            0, 0, 0, 1, 6, 5, 0x10, 0x20, 0x80, // SEI
        ]
    }

    /// Slice-bearing AU: a non-IDR slice NAL (type 1) with a few
    /// bytes of payload. Sufficient to trigger `contains_slice_nal`.
    fn slice_au(payload_size: usize) -> Vec<u8> {
        let mut v = vec![0, 0, 0, 1, 0x41]; // start code + NAL type 1 (non-IDR slice)
        v.extend(std::iter::repeat_n(0xAB, payload_size));
        v
    }

    /// IDR slice (NAL type 5).
    fn idr_au(payload_size: usize) -> Vec<u8> {
        let mut v = vec![0, 0, 0, 1, 0x65]; // start code + NAL type 5 (IDR slice)
        v.extend(std::iter::repeat_n(0xCD, payload_size));
        v
    }

    #[test]
    fn contains_slice_nal_detects_type_1_and_5() {
        assert!(!contains_slice_nal(&header_only_au(), CodecKind::H264));
        assert!(contains_slice_nal(&slice_au(10), CodecKind::H264));
        assert!(contains_slice_nal(&idr_au(10), CodecKind::H264));
        // Mixed: header + slice → has slice.
        let mut mixed = header_only_au();
        mixed.extend_from_slice(&slice_au(10));
        assert!(contains_slice_nal(&mixed, CodecKind::H264));
        // Empty / too short → no slice.
        assert!(!contains_slice_nal(&[], CodecKind::H264));
        assert!(!contains_slice_nal(&[0, 0, 0, 1], CodecKind::H264));
    }

    /// H.265 NAL header is 2 bytes, nal_unit_type = (byte0 >> 1) & 0x3F.
    /// VCL slice types are 0..=31; non-VCL (VPS=32, SPS=33, PPS=34,
    /// AUD=35, SEI_PREFIX=39, SEI_SUFFIX=40, etc.) live in 32..=63.
    #[test]
    fn contains_slice_nal_h265_detects_vcl_range() {
        // VCL slice type 1 (TRAIL_N) -> byte0 = (1 << 1) = 0x02.
        let vcl_trail = vec![0u8, 0, 0, 1, 0x02, 0x01, 0xAA, 0xBB];
        assert!(contains_slice_nal(&vcl_trail, CodecKind::H265));
        // VCL slice type 19 (IDR_W_RADL) -> byte0 = (19 << 1) = 0x26.
        let vcl_idr = vec![0u8, 0, 0, 1, 0x26, 0x01, 0xCC, 0xDD];
        assert!(contains_slice_nal(&vcl_idr, CodecKind::H265));
        // VPS (type 32) -> byte0 = (32 << 1) = 0x40. NOT a slice.
        let vps = vec![0u8, 0, 0, 1, 0x40, 0x01, 0x0C, 0x01];
        assert!(!contains_slice_nal(&vps, CodecKind::H265));
        // SEI prefix (type 39) -> byte0 = (39 << 1) = 0x4E. NOT a slice.
        let sei = vec![0u8, 0, 0, 1, 0x4E, 0x01, 0x05, 0x00];
        assert!(!contains_slice_nal(&sei, CodecKind::H265));
        // Mixed VPS + slice → slice wins.
        let mut mixed = vps.clone();
        mixed.extend_from_slice(&vcl_idr);
        assert!(contains_slice_nal(&mixed, CodecKind::H265));
        // H.265 stream parsed as H.264 with byte 0x02 -> H.264
        // nal_type = 0x02 & 0x1f = 2 (DPA slice partition), NOT
        // 1 or 5 → false. Confirms the dispatch matters.
        assert!(!contains_slice_nal(&vcl_trail, CodecKind::H264));
    }

    #[test]
    fn coalesce_merges_same_pts_pair() {
        // Two samples sharing pts=66ms — the exact InSight 192.168.1.66
        // pathology: an [AUD, SEI] tiny buffer followed by [slice ...].
        let mut pending: Option<NalSample> = None;
        // First arrival: just buffered, nothing to flush yet.
        let header = sample(Some(66), &header_only_au(), false);
        assert!(coalesce_same_pts(&mut pending, header, CodecKind::H264).is_none());
        assert!(pending.is_some());
        // Second arrival with the same pts: merges into pending, still
        // nothing to flush.
        let slice = sample(Some(66), &slice_au(20), true);
        assert!(coalesce_same_pts(&mut pending, slice, CodecKind::H264).is_none());
        let merged = pending.as_ref().unwrap();
        assert_eq!(merged.pts, Some(Duration::from_millis(66)));
        assert!(contains_slice_nal(&merged.data, CodecKind::H264));
        assert!(merged.is_keyframe, "keyframe flag must OR-combine");
    }

    #[test]
    fn coalesce_different_pts_flushes_previous_when_both_have_slices() {
        let mut pending: Option<NalSample> = None;
        let first = sample(Some(33), &slice_au(10), false);
        assert!(coalesce_same_pts(&mut pending, first, CodecKind::H264).is_none());
        // Different PTS — previous gets flushed, new one buffered.
        // Both have slices so the header-only-merge path doesn't fire.
        let second = sample(Some(66), &slice_au(10), false);
        let flushed = coalesce_same_pts(&mut pending, second, CodecKind::H264)
            .expect("must flush previous slice on PTS change");
        assert_eq!(flushed.pts, Some(Duration::from_millis(33)));
        let still_pending = pending.as_ref().unwrap();
        assert_eq!(still_pending.pts, Some(Duration::from_millis(66)));
    }

    #[test]
    fn coalesce_none_pts_never_merges_when_both_have_slices() {
        // Two PTS-less complete frames in a row — must NOT merge
        // (would lose frames if a source ever legitimately emits two
        // PTS-less complete frames back to back). The synthesis path
        // in push_sample handles them individually.
        let mut pending: Option<NalSample> = None;
        let a = sample(None, &slice_au(10), false);
        assert!(coalesce_same_pts(&mut pending, a, CodecKind::H264).is_none());
        let b = sample(None, &slice_au(15), false);
        let flushed = coalesce_same_pts(&mut pending, b, CodecKind::H264)
            .expect("two None-PTS slice samples must NOT merge");
        assert_eq!(flushed.data.len(), 15); // first one was 10+5 header
        assert!(pending.is_some());
    }

    #[test]
    fn coalesce_header_only_then_slice_different_pts_still_merges() {
        // The regression case: ingester synthesizes
        // last_pts + 33ms on the slice half because gst h264parse
        // didn't restamp it, so the two halves arrive with DIFFERENT
        // Some(pts) — but `prev` is a header-only stub so the new
        // rule must still merge them.
        let mut pending: Option<NalSample> = None;
        let header = sample(Some(66), &header_only_au(), false);
        assert!(coalesce_same_pts(&mut pending, header, CodecKind::H264).is_none());
        let slice = sample(Some(99), &slice_au(20), false);
        assert!(
            coalesce_same_pts(&mut pending, slice, CodecKind::H264).is_none(),
            "header-only stub MUST be merged with following slice regardless of PTS"
        );
        let merged = pending.as_ref().unwrap();
        assert!(contains_slice_nal(&merged.data, CodecKind::H264));
        // PTS should still be the original Some(66) (prev's), not
        // overwritten by incoming's — earlier PTS is the source's
        // truth for this AU.
        assert_eq!(merged.pts, Some(Duration::from_millis(66)));
    }

    #[test]
    fn coalesce_header_only_then_slice_pts_none_inherits_pts() {
        // Variation: prev is header-only with Some(pts), slice
        // arrives PTS-less. Merged buffer should keep Some(pts).
        let mut pending: Option<NalSample> = None;
        let header = sample(Some(66), &header_only_au(), false);
        coalesce_same_pts(&mut pending, header, CodecKind::H264);
        let slice = sample(None, &slice_au(20), false);
        assert!(coalesce_same_pts(&mut pending, slice, CodecKind::H264).is_none());
        let merged = pending.as_ref().unwrap();
        assert_eq!(merged.pts, Some(Duration::from_millis(66)));
        assert!(contains_slice_nal(&merged.data, CodecKind::H264));
    }

    #[test]
    fn coalesce_pts_none_header_then_slice_inherits_incoming_pts() {
        // Variation: prev is header-only WITHOUT pts (rare but
        // possible), slice arrives with Some(pts). The merged buffer
        // must adopt incoming's pts so mp4mux can mux it.
        let mut pending: Option<NalSample> = None;
        let header = sample(None, &header_only_au(), false);
        coalesce_same_pts(&mut pending, header, CodecKind::H264);
        let slice = sample(Some(66), &slice_au(20), false);
        assert!(coalesce_same_pts(&mut pending, slice, CodecKind::H264).is_none());
        let merged = pending.as_ref().unwrap();
        assert_eq!(
            merged.pts,
            Some(Duration::from_millis(66)),
            "merged AU must inherit slice's PTS when header had none"
        );
    }

    #[test]
    fn a_clip_with_a_missing_or_stub_file_is_failed() {
        // Samples were pushed but the parser dropped every one, leaving
        // a 0-byte (or missing) file (the SDP-only camera in #358).
        assert!(empty_clip_reason(0).is_some());
        assert!(empty_clip_reason(863).is_some());
        assert!(empty_clip_reason(MIN_PLAYABLE_CLIP_BYTES - 1).is_some());
        // A real file is kept -- even when the pump's stats were lost
        // and the media timeline reads 0; close() then falls back to
        // the wall clock for its duration.
        assert_eq!(empty_clip_reason(MIN_PLAYABLE_CLIP_BYTES), None);
        assert_eq!(empty_clip_reason(5_000_000), None);
    }

    #[test]
    fn media_duration_counts_the_final_frame() {
        // No PTS reported -> 0, which close() replaces with the wall
        // clock (the file, not this, decides whether the clip is empty).
        assert_eq!(media_duration_ms(None), 0);
        // A single sample at PTS 0 is still one frame long, not zero,
        // otherwise every one-frame clip would look empty.
        assert_eq!(media_duration_ms(Some(0)), 33);
        // 10 s of 30 fps video: last sample starts at 9.9667 s and
        // occupies one more frame interval.
        assert_eq!(media_duration_ms(Some(9_966_666_667)), 10_000);
    }

    #[test]
    fn coalesce_dts_keeps_earlier() {
        // When merging same-pts samples, dts should keep the earlier
        // (smaller) value so downstream monotonic expectations still
        // hold.
        let mut pending: Option<NalSample> = None;
        let mut a = sample(Some(66), &header_only_au(), false);
        a.dts = Some(Duration::from_millis(60));
        let mut b = sample(Some(66), &slice_au(10), false);
        b.dts = Some(Duration::from_millis(70));
        coalesce_same_pts(&mut pending, a, CodecKind::H264);
        coalesce_same_pts(&mut pending, b, CodecKind::H264);
        assert_eq!(
            pending.as_ref().unwrap().dts,
            Some(Duration::from_millis(60))
        );
    }

    async fn fixture() -> (Arc<Store>, tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nexus.db");
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!("sqlite:{}?mode=rwc", db_path.display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
            })
            .await
            .unwrap(),
        );
        store
            .upsert_camera(&CameraConfig {
                id: 1,
                name: "front".into(),
                ingest: nexus_config::CameraIngest {
                    url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                    analysis_url: None,
                    enabled: true,
                    max_fps: 0,
                    codec: None,
                },
                detector: nexus_config::CameraDetector::default(),
                behavior: nexus_config::CameraBehavior::default(),
                onvif: Default::default(),
                talk_down: Default::default(),
                zones: vec![],
            })
            .await
            .unwrap();
        let clips_dir = dir.path().join("clips");
        tokio::fs::create_dir_all(&clips_dir).await.unwrap();
        (store, dir, clips_dir)
    }

    #[tokio::test]
    async fn clip_path_is_stable_and_per_camera() {
        let (store, _dir, clips_dir) = fixture().await;
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
        let t = chrono::DateTime::parse_from_rfc3339("2026-05-13T12:34:56.789Z")
            .unwrap()
            .with_timezone(&Utc);
        let p1 = rec.clip_path(1, t);
        let p2 = rec.clip_path(2, t);
        assert!(p1.starts_with(&clips_dir));
        // M2.1 spec layout: {clips_dir}/{camera_id}/{YYYY-MM-DD}/{start_unix_ms}.partial.mp4
        let expected_ms = t.timestamp_millis();
        let s1 = p1.to_string_lossy().to_string();
        let s2 = p2.to_string_lossy().to_string();
        assert!(s1.contains("/1/"), "path missing camera_id component: {s1}");
        assert!(s2.contains("/2/"), "path missing camera_id component: {s2}");
        assert!(
            s1.contains("/2026-05-13/"),
            "path missing UTC date dir: {s1}"
        );
        assert!(
            s1.ends_with(&format!("{expected_ms}.partial.mp4")),
            "path tail wrong: {s1}"
        );
    }

    #[tokio::test]
    async fn panic_flag_refuses_open_but_allows_close() {
        let (store, _dir, clips_dir) = fixture().await;
        // Even with no ingester registered the panic gate fires
        // first — panic is the highest-priority refusal.
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
        rec.set_panic(true);
        assert!(rec.is_panic());
        let res = rec
            .open(OpenClip {
                camera_id: 1,
                started_at: Utc::now(),
                frame_width: 960,
                frame_height: 540,
            })
            .await;
        assert!(matches!(res, Err(RecorderError::Refused)));
        assert_eq!(
            rec.recording_degradations().len(),
            1,
            "refused motion recording must degrade health"
        );
        rec.remove_camera_ingester(1);
        assert!(rec.recording_degradations().is_empty());
    }

    #[tokio::test]
    async fn open_with_no_ingester_for_camera_refuses() {
        let (store, _dir, clips_dir) = fixture().await;
        // Empty ingester map -> camera 1 lookup misses -> Refused.
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
        let res = rec
            .open(OpenClip {
                camera_id: 1,
                started_at: Utc::now(),
                frame_width: 960,
                frame_height: 540,
            })
            .await;
        assert!(matches!(res, Err(RecorderError::Refused)));
        assert_eq!(
            rec.recording_degradations().len(),
            1,
            "refused motion recording must degrade health"
        );
    }

    /// Why the refusal above cannot strand a running camera (BUG-225).
    /// Building an ingester fails only when GStreamer fails to initialise,
    /// and `new` shares that one `OnceLock` result. Boot builds every enabled
    /// camera's ingester before `new`, so if any failed, `new` fails and the
    /// engine exits; and once a recorder exists, a hot-add cannot fail. A
    /// fallible step added to `PreRollIngester::build` would let a camera
    /// refuse every clip with no health issue, and turns this red.
    #[tokio::test]
    async fn a_running_recorder_builds_an_ingester_for_any_camera_url() {
        let (store, _dir, clips_dir) = fixture().await;
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
        for (id, url, codec) in [
            (1, "rtsp://127.0.0.1:1/main", CodecKind::H264),
            (2, "not a url", CodecKind::H265),
            (3, "", CodecKind::H264),
        ] {
            rec.add_camera_ingester(id, url, 5, 15, 512, 288, codec)
                .unwrap_or_else(|e| panic!("camera {id} ({url:?}) got no ingester: {e}"));
            assert!(rec.ingester_registry().read().contains_key(&id));
            rec.remove_camera_ingester(id);
        }
    }

    #[tokio::test]
    async fn auto_codec_fallback_does_not_degrade_recording_health() {
        let (store, _dir, clips_dir) = fixture().await;
        let ing = PreRollIngester::new(1, "rtsp://127.0.0.1:1/main", 0, CodecKind::H264).unwrap();
        ing.shutdown();
        ing.set_stream_codec_for_test(CodecKind::H265);
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::from([(1, ing)])).unwrap();
        assert!(rec.recording_degradations().is_empty());
    }

    #[tokio::test]
    async fn explicit_codec_pin_mismatch_clears_on_correction_auto_and_removal() {
        let (store, _dir, clips_dir) = fixture().await;
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
        rec.add_camera_ingester(
            1,
            "rtsp://127.0.0.1:1/main",
            0,
            15,
            512,
            288,
            CodecKind::H264,
        )
        .unwrap();
        let ing = rec.ingesters.read().get(&1).cloned().unwrap();
        ing.shutdown();
        ing.set_stream_codec_for_test(CodecKind::H265);
        rec.set_camera_codec_pin(1, Some(CodecKind::H264));
        let issues = rec.recording_degradations();
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].kind, RecordingKind::Codec);
        assert!(issues[0]
            .reason
            .contains("configured h264 codec differs from detected h265"));

        rec.set_camera_codec_pin(1, Some(CodecKind::H265Plus));
        assert!(rec.recording_degradations().is_empty());
        rec.set_camera_codec_pin(1, Some(CodecKind::H264));
        rec.set_camera_codec_pin(1, None);
        assert!(rec.recording_degradations().is_empty());

        rec.set_camera_codec_pin(1, Some(CodecKind::H264));
        assert!(rec.resize_camera_rgb_tap(1, 1024, 576).unwrap());
        let resized = rec.ingesters.read().get(&1).cloned().unwrap();
        resized.shutdown();
        resized.set_stream_codec_for_test(CodecKind::H265);
        assert_eq!(
            rec.recording_degradations().len(),
            1,
            "resize lost the explicit pin"
        );
        rec.remove_camera_ingester(1);
        assert!(rec.recording_degradations().is_empty());
        rec.add_camera_ingester(
            1,
            "rtsp://127.0.0.1:1/main",
            0,
            15,
            512,
            288,
            CodecKind::H264,
        )
        .unwrap();
        let replacement = rec.ingesters.read().get(&1).cloned().unwrap();
        replacement.shutdown();
        replacement.set_stream_codec_for_test(CodecKind::H265);
        assert!(
            rec.recording_degradations().is_empty(),
            "retired pin survived re-registration"
        );
    }

    #[tokio::test]
    async fn failed_motion_insert_removes_partial_file() {
        gst_init::ensure().unwrap();
        for name in ["appsrc", "h264parse", "mp4mux", "filesink"] {
            assert!(
                gst::ElementFactory::find(name).is_some(),
                "required GStreamer plugin missing: {name}"
            );
        }
        let (store, _dir, clips_dir) = fixture().await;
        let ing = PreRollIngester::new(1, "rtsp://127.0.0.1:1/main", 0, CodecKind::H264).unwrap();
        ing.shutdown();
        let rec =
            GstClipRecorder::new(store.clone(), &clips_dir, HashMap::from([(1, ing)])).unwrap();
        store.pool().close().await;
        let started_at = Utc::now();
        let result = rec
            .open(OpenClip {
                camera_id: 1,
                started_at,
                frame_width: 512,
                frame_height: 288,
            })
            .await;
        assert!(
            matches!(result, Err(RecorderError::Store(_))),
            "expected failed insert, got {result:?}"
        );
        assert!(rec.open.lock().await.is_empty());
        assert!(
            !rec.clip_path(1, started_at).exists(),
            "failed open left an untracked partial clip"
        );
        assert!(rec
            .recording_degradations()
            .iter()
            .any(|d| d.kind == RecordingKind::Motion));
    }

    /// SPEC-088 Z-4: the reconciler's forced stop aborts a supervisor while
    /// `open` is pending. Once the writer is PLAYING and its row exists the
    /// clip must still end up finalized, and `shutdown` must wait for that.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_open_cancelled_after_its_writer_started_still_finalizes_the_clip() {
        gst_init::ensure().unwrap();
        for name in ["appsrc", "h264parse", "mp4mux", "filesink"] {
            assert!(
                gst::ElementFactory::find(name).is_some(),
                "required GStreamer plugin missing: {name}"
            );
        }
        let (store, _dir, clips_dir) = fixture().await;
        let ing = PreRollIngester::new(1, "rtsp://127.0.0.1:1/main", 0, CodecKind::H264).unwrap();
        ing.shutdown();
        let rec = Arc::new(
            GstClipRecorder::new(store.clone(), &clips_dir, HashMap::from([(1, ing)])).unwrap(),
        );
        let started_at = Utc::now();
        // Holding the open map parks `open` at its last await, after the
        // pipeline went PLAYING and the row was inserted.
        let held = rec.open.lock().await;
        let opener = tokio::spawn({
            let rec = rec.clone();
            async move {
                rec.open(OpenClip {
                    camera_id: 1,
                    started_at,
                    frame_width: 512,
                    frame_height: 288,
                })
                .await
            }
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while store.get_clip(1).await.unwrap().is_none() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "open never inserted its row"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        opener.abort();
        assert!(opener.await.unwrap_err().is_cancelled());
        drop(held);
        rec.shutdown().await;

        assert!(rec.open.lock().await.is_empty(), "clip left registered");
        assert!(
            store
                .get_clip(1)
                .await
                .unwrap()
                .is_none_or(|row| row.ended_at.is_some()),
            "clip row left without an end"
        );
        assert!(
            !rec.clip_path(1, started_at).exists(),
            "an untracked writer's file was left behind"
        );
    }

    /// SPEC-088 Z-4: an aborted supervisor still mid-poll can call `open`
    /// while, or after, `shutdown` runs. An open whose writer task starts
    /// after shutdown began, and any open after shutdown returned, must be
    /// refused before a writer, row or file exists: nothing would finalize it.
    #[tokio::test(flavor = "current_thread")]
    async fn opens_racing_or_after_shutdown_are_refused() {
        gst_init::ensure().unwrap();
        let (store, _dir, clips_dir) = fixture().await;
        let ing = PreRollIngester::new(1, "rtsp://127.0.0.1:1/main", 0, CodecKind::H264).unwrap();
        ing.shutdown();
        let rec =
            GstClipRecorder::new(store.clone(), &clips_dir, HashMap::from([(1, ing)])).unwrap();
        let open = |started_at| {
            rec.open(OpenClip {
                camera_id: 1,
                started_at,
                frame_width: 512,
                frame_height: 288,
            })
        };
        let (raced_at, late_at) = (Utc::now(), Utc::now() + chrono::Duration::seconds(5));

        // On this one thread, drive the open until it hands its writer to a
        // task of its own, which cannot run before this test yields.
        let mut racing = std::pin::pin!(open(raced_at));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while rec.in_flight.is_closed() {
            assert!(
                std::time::Instant::now() < deadline,
                "open never started its writer task"
            );
            let polled = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(racing.as_mut(), cx))
            })
            .await;
            assert!(polled.is_pending(), "open returned before its writer task");
            if rec.in_flight.is_closed() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        // Shutdown begins before that task's first poll.
        let mut shutdown = std::pin::pin!(rec.shutdown());
        let begun = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(shutdown.as_mut(), cx))
        })
        .await;
        assert!(begun.is_pending(), "shutdown ended with an open in flight");
        let raced = tokio::time::timeout(Duration::from_secs(10), racing)
            .await
            .expect("the racing open returns");
        tokio::time::timeout(Duration::from_secs(10), shutdown)
            .await
            .expect("shutdown returns");
        let late = open(late_at).await;

        assert!(
            matches!(raced, Err(RecorderError::Refused)),
            "an open whose writer task started after shutdown began: {raced:?}"
        );
        assert!(
            matches!(late, Err(RecorderError::Refused)),
            "an open after shutdown returned: {late:?}"
        );
        assert!(rec.open.lock().await.is_empty(), "a clip left registered");
        assert!(rec.in_flight.is_closed(), "a writer task outlived shutdown");
        assert!(
            store.get_clip(1).await.unwrap().is_none(),
            "a refused open wrote a row"
        );
        for at in [raced_at, late_at] {
            assert!(!rec.clip_path(1, at).exists(), "a refused open left a file");
        }
    }

    #[tokio::test]
    async fn kind_reports_gstreamer() {
        let (store, _dir, clips_dir) = fixture().await;
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
        assert_eq!(rec.kind(), "gstreamer");
    }

    /// BUG-168: arming must be refused once every build slot is taken.
    /// Without this ceiling the builders accumulate — 144 armed against
    /// 1 completion on the box that OOM-killed itself — because each one
    /// holds its whole window plus a decode and an encode pipeline.
    #[tokio::test]
    async fn alert_clip_arm_is_refused_when_every_build_slot_is_taken() {
        let (store, _dir, clips_dir) = fixture().await;
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
        // Stand in for MAX_CONCURRENT_ALERT_CLIP_BUILDS builders that
        // have been armed and are still encoding.
        let held: Vec<_> = (0..MAX_CONCURRENT_ALERT_CLIP_BUILDS)
            .map(|_| rec.alert_build_slots.clone().try_acquire_owned().unwrap())
            .collect();
        assert_eq!(rec.alert_build_slots.available_permits(), 0);

        assert!(rec.arm_alert_clip(1, Utc::now()).await.is_none());
        assert_eq!(
            rec.alert_clips_shed.load(Ordering::Relaxed),
            1,
            "a refused alert must be counted as shed, not silently dropped"
        );

        assert!(
            rec.recording_degradations()
                .iter()
                .any(|d| d.camera_id == 1),
            "refused alert footage must degrade camera health"
        );

        // Freeing the slots stops the shedding: the next alert reaches
        // the (pre-existing) no-ingester refusal instead.
        drop(held);
        assert!(rec.arm_alert_clip(1, Utc::now()).await.is_none());
        assert_eq!(rec.alert_clips_shed.load(Ordering::Relaxed), 1);
    }

    /// BUG-168: every path that gives up after admission must return its
    /// permit. A leak here is worse than no ceiling — a handful of them
    /// disables alert clips until the process restarts.
    #[tokio::test]
    async fn alert_clip_arm_releases_its_build_slot_when_it_cannot_proceed() {
        let (store, _dir, clips_dir) = fixture().await;
        // Empty ingester map -> arm takes a permit, then bails.
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
        for _ in 0..(MAX_CONCURRENT_ALERT_CLIP_BUILDS * 2) {
            assert!(rec.arm_alert_clip(1, Utc::now()).await.is_none());
        }
        assert_eq!(
            rec.alert_build_slots.available_permits(),
            MAX_CONCURRENT_ALERT_CLIP_BUILDS
        );
        assert_eq!(rec.alert_clips_shed.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn failed_alert_builder_reports_health_and_returns_its_slot() {
        let (store, _dir, clips_dir) = fixture().await;
        let window_start = Utc::now();
        let clip_id = store
            .insert_alert_clip(&NewAlertClip {
                camera_id: 1,
                started_at: window_start,
                path: alert_clip_rel_path(1, window_start)
                    .to_string_lossy()
                    .into_owned(),
            })
            .await
            .unwrap();
        let slots = Arc::new(Semaphore::new(1));
        let permit = slots.clone().try_acquire_owned().unwrap();
        let health = RecordingHealthRegistry::default();
        let (tx, rx) = broadcast::channel(1);
        drop(tx);
        let inflight = Arc::new(PlMutex::new(HashMap::new()));
        run_alert_clip_builder(
            store.clone(),
            clips_dir,
            inflight.clone(),
            AlertClipsConfig::default(),
            1,
            CodecKind::H264,
            clip_id,
            window_start,
            Vec::new(),
            rx,
            None,
            Arc::new(AtomicI64::new(window_start.timestamp_millis())),
            None,
            permit,
            health.begin(1, RecordingKind::Alert),
        )
        .await;
        assert_eq!(
            store.get_alert_clip(clip_id).await.unwrap().unwrap().state,
            "failed"
        );
        assert_eq!(health.degradations().len(), 1);
        assert_eq!(health.degradations()[0].kind, RecordingKind::Alert);
        assert_eq!(slots.available_permits(), 1);
        assert!(inflight.lock().is_empty());
    }

    // -----------------------------------------------------------
    // Live RTSP acceptance test — drives the recorder against a
    // real camera. Skipped by default; opt in by setting
    // NEXUS_RTSP_TEST_URL=rtsp://user:pass@host/path. Asserts:
    //
    //   1. open() succeeds (pipeline reaches Playing).
    //   2. After ~5s of recording, close() returns ClipMeta with
    //      size_bytes > 0 and duration_ms ~5000ms.
    //   3. The on-disk file is a non-empty mp4 whose header bytes
    //      look like ISO BMFF ('ftyp' at offset 4..8).
    //
    // Run:
    //   NEXUS_RTSP_TEST_URL='rtsp://admin:Testing1928!@192.168.1.66/stream1' \
    //     cargo test -p nexus-pipeline --features gstreamer -- --ignored \
    //       live_rtsp_smoke --nocapture
    // -----------------------------------------------------------

    #[tokio::test]
    #[ignore = "requires NEXUS_RTSP_TEST_URL pointing at a live RTSP camera"]
    async fn live_rtsp_smoke() {
        let Ok(url) = std::env::var("NEXUS_RTSP_TEST_URL") else {
            eprintln!(
                "skip: set NEXUS_RTSP_TEST_URL=rtsp://user:pass@host/path to run this acceptance test"
            );
            return;
        };
        let (store, _dir, clips_dir) = fixture().await;
        // Spin up the always-on ingester and wait for it to land at
        // least one keyframe so the pre-roll snapshot is non-empty
        // (otherwise the recording starts only at the first live
        // sample after open(), which is what pre-B8 did).
        let ingester = PreRollIngester::new(1, url, 5, CodecKind::H264).expect("build ingester");
        for _ in 0..50 {
            if ingester.is_buffering() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(
            ingester.is_buffering(),
            "ingester never buffered any keyframe — camera unreachable?"
        );
        let mut ingesters: HashMap<i64, Arc<PreRollIngester>> = HashMap::new();
        ingesters.insert(1, ingester);
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, ingesters).unwrap();

        let started_at = Utc::now();
        let handle = rec
            .open(OpenClip {
                camera_id: 1,
                started_at,
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .expect("open() should succeed against a reachable camera");

        // Let the live pump forward ~5s of additional samples.
        // mp4mux fragments every 5000ms so this guarantees at least
        // one finalised moof/mdat pair lands in the file.
        tokio::time::sleep(Duration::from_secs(5)).await;

        let ended_at = Utc::now();
        let meta = rec
            .close(handle, ClipFinal { ended_at })
            .await
            .expect("close() should return ClipMeta after EOS drain");

        assert!(
            meta.size_bytes > 0,
            "live RTSP clip is empty (0 bytes); pipeline drained nothing"
        );
        assert!(
            meta.duration_ms >= 4500 && meta.duration_ms <= 6000,
            "duration_ms {} outside expected ~5000ms window",
            meta.duration_ms
        );
        assert_eq!(meta.codec, "h264");
        assert_eq!(meta.container, "mp4");

        let bytes = tokio::fs::read(&meta.path).await.expect("clip readable");
        assert!(
            bytes.len() >= 8,
            "clip file too short: {} bytes",
            bytes.len()
        );
        // ISO BMFF: bytes 4..8 are the 'ftyp' atom marker.
        assert_eq!(
            &bytes[4..8],
            b"ftyp",
            "clip is not an ISO BMFF mp4 (missing ftyp marker); first 16 bytes = {:02x?}",
            &bytes[..16.min(bytes.len())]
        );

        eprintln!(
            "live RTSP smoke OK (with pre-roll): {} bytes, {} ms, path = {}",
            meta.size_bytes,
            meta.duration_ms,
            meta.path.display()
        );
    }

    /// M2.1 audit: the recorder MUST be a strict codec passthrough.
    /// We assert that the parse-launch description contains
    /// `h264parse` (mux-side parser only, no decode/re-encode) and
    /// does NOT contain any of the common H.264 encoders or any
    /// raw-video element. If this fires, somebody has sneaked an
    /// encoder into the pipeline and the recorder is no longer
    /// passthrough — that's a CPU-cost regression and a quality
    /// regression and needs a deliberate decision.
    ///
    /// SPEC-069 invariant I1 leans on this too: `analysis_url` gives a
    /// camera a second, lower-resolution session, and the guarantee
    /// that no clip is ever cut from it starts here — a recorder that
    /// cannot decode cannot record an analysis stream.
    #[test]
    fn pipeline_string_is_codec_passthrough() {
        let desc = GstClipRecorder::pipeline_desc(
            Path::new("/var/lib/nexus/clips/1/2026-05-13/1234567890.partial.mp4"),
            CodecKind::H264,
        );
        assert!(desc.contains("appsrc"), "missing appsrc: {desc}");
        assert!(desc.contains("h264parse"), "missing h264parse: {desc}");
        assert!(desc.contains("mp4mux"), "missing mp4mux: {desc}");
        assert!(desc.contains("filesink"), "missing filesink: {desc}");
        for forbidden in [
            "x264enc",
            "avenc_h264",
            "openh264enc",
            "vaapih264enc",
            "vtenc_h264",
            "videoconvert",
            "video/x-raw",
            "decodebin",
            "avdec_h264",
        ] {
            assert!(
                !desc.contains(forbidden),
                "recorder pipeline must be codec-passthrough but contains `{forbidden}`: {desc}"
            );
        }
    }

    /// SPEC-069 invariants I2 and I4. A camera that somehow has only an
    /// analysis session — no main ingester — must produce no frame
    /// source at all, rather than quietly analysing (and, if the maps
    /// were ever confused, recording) the substream. The clip path
    /// resolves from `ingesters`; `analysis_ingesters` is reachable
    /// only from `shared_frame_source`, and this asserts the two never
    /// stand in for each other.
    #[tokio::test]
    async fn an_analysis_only_camera_gets_no_frame_source_and_no_clip_path() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            Store::open(&nexus_config::StoreConfig {
                url: format!("sqlite://{}?mode=rwc", dir.path().join("n.db").display()),
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let rec = GstClipRecorder::new(store, dir.path(), HashMap::new()).unwrap();

        rec.set_camera_analysis_ingester(
            99,
            Some("rtsp://127.0.0.1:1/substream"),
            15,
            512,
            288,
            CodecKind::H264,
        )
        .expect("analysis session registers");

        assert!(
            rec.analysis_ingesters.read().contains_key(&99),
            "the analysis session should have been registered"
        );
        assert!(
            rec.shared_frame_source(99).is_none(),
            "a camera with no main session must get no frame source — analysis \
             alone must never stand in for the stream that clips are cut from"
        );
        assert!(
            !rec.ingesters.read().contains_key(&99),
            "registering an analysis session must never populate the clip path's map"
        );

        rec.set_camera_analysis_ingester(99, None, 15, 512, 288, CodecKind::H264)
            .expect("analysis session detaches");
        assert!(rec.analysis_ingesters.read().is_empty());
    }

    /// SPEC-069 fallback hygiene. When the analysis fallback shuts the
    /// substream session down, the Arc stays in `analysis_ingesters` —
    /// every other holder still has it. If `set_camera_analysis_ingester`
    /// early-returns on a URL/codec match it will never rebuild that dead
    /// session, so the camera can never return to substream analysis: not
    /// on a reconcile, not on a restart, not ever. That contradicts
    /// "retry on the long backoff already used for session rebuilds".
    #[tokio::test]
    async fn a_shut_down_analysis_session_is_rebuilt_rather_than_reused() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            Store::open(&nexus_config::StoreConfig {
                url: format!("sqlite://{}?mode=rwc", dir.path().join("n.db").display()),
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let rec = GstClipRecorder::new(store, dir.path(), HashMap::new()).unwrap();
        const SUB: &str = "rtsp://127.0.0.1:1/substream";

        rec.set_camera_analysis_ingester(99, Some(SUB), 15, 512, 288, CodecKind::H264)
            .expect("analysis session registers");
        let first = rec.analysis_ingesters.read().get(&99).cloned().unwrap();

        // What the fallback does on an unusable substream.
        first.shutdown();
        assert!(first.is_shutdown());

        // Same URL, same codec — the early-return path.
        rec.set_camera_analysis_ingester(99, Some(SUB), 15, 512, 288, CodecKind::H264)
            .expect("analysis session re-registers");
        let second = rec.analysis_ingesters.read().get(&99).cloned().unwrap();

        assert!(
            !std::sync::Arc::ptr_eq(&first, &second),
            "a shut-down analysis session must be rebuilt, not handed back — \
             otherwise the camera never returns to substream analysis"
        );
        assert!(!second.is_shutdown(), "the rebuilt session must be live");
    }

    /// The engine registers every camera's substream again on every
    /// reconcile pass, so for a session that is running the call must be a
    /// no-op: rebuilding it would cut the running frame source off its
    /// substream on every pass.
    #[tokio::test]
    async fn a_running_analysis_session_is_left_alone_by_a_repeat_registration() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            Store::open(&nexus_config::StoreConfig {
                url: format!("sqlite://{}?mode=rwc", dir.path().join("n.db").display()),
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let rec = GstClipRecorder::new(store, dir.path(), HashMap::new()).unwrap();
        const SUB: &str = "rtsp://127.0.0.1:1/substream";

        rec.set_camera_analysis_ingester(99, Some(SUB), 15, 512, 288, CodecKind::H264)
            .expect("analysis session registers");
        let first = rec.analysis_ingesters.read().get(&99).cloned().unwrap();
        rec.set_camera_analysis_ingester(99, Some(SUB), 15, 512, 288, CodecKind::H264)
            .expect("a repeat registration succeeds");
        let second = rec.analysis_ingesters.read().get(&99).cloned().unwrap();
        first.shutdown();

        assert!(
            std::sync::Arc::ptr_eq(&first, &second),
            "a repeat registration rebuilt a running analysis session"
        );
    }

    /// A retry rebuilds a session the SPEC-069 fallback shut down while
    /// analysis still reads the main stream, so the camera's decode counters
    /// still describe the main stream and must survive it. The engine retries
    /// on every pass while the substream stays refused; clearing them each
    /// time wipes the main stream's `decoder_input_drops`, the losing-frames
    /// signal. The running source resets them when it takes the new session
    /// up.
    #[tokio::test]
    async fn a_retried_analysis_session_leaves_the_main_streams_decode_health_alone() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            Store::open(&nexus_config::StoreConfig {
                url: format!("sqlite://{}?mode=rwc", dir.path().join("n.db").display()),
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let health = std::sync::Arc::new(crate::stats::DecodeHealthRegistry::default());
        let rec = GstClipRecorder::new(store, dir.path(), HashMap::new())
            .unwrap()
            .with_decode_health(health.clone());
        const SUB: &str = "rtsp://127.0.0.1:1/substream";

        rec.set_camera_analysis_ingester(7, Some(SUB), 15, 512, 288, CodecKind::H264)
            .expect("analysis session registers");
        // The fallback shuts it down, and analysis reads the main stream,
        // which drops access units.
        rec.analysis_ingesters.read()[&7].shutdown();
        for _ in 0..40 {
            health.observe_decoder_input_drop(7);
        }
        rec.set_camera_analysis_ingester(7, Some(SUB), 15, 512, 288, CodecKind::H264)
            .expect("the retry registers");
        rec.analysis_ingesters.read()[&7].shutdown();

        assert_eq!(
            health.snapshot(7).map(|h| h.decoder_input_drops),
            Some(40),
            "a retry cleared the main stream's decode counters"
        );
    }

    /// Decode health is keyed per camera, and BOTH sessions write to that one
    /// key — `observe_decoder_output` accumulates. Moving analysis between the
    /// main stream and the substream changes the geometry those counters
    /// describe, and Phase 1's capacity model multiplies them by width x
    /// height. Blended counters therefore produce a wrong per-camera verdict
    /// (`losing_frames` / `padded`) on a camera that is behaving correctly.
    #[tokio::test]
    async fn attaching_or_detaching_analysis_resets_the_cameras_decode_health() {
        let dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            Store::open(&nexus_config::StoreConfig {
                url: format!("sqlite://{}?mode=rwc", dir.path().join("n.db").display()),
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let health = std::sync::Arc::new(crate::stats::DecodeHealthRegistry::default());
        let rec = GstClipRecorder::new(store, dir.path(), HashMap::new())
            .unwrap()
            .with_decode_health(health.clone());

        // Main-stream decode has been running for a while.
        for _ in 0..40 {
            health.observe_decoder_output(7);
        }
        assert_eq!(health.snapshot(7).unwrap().decoder_output_frames, 40);

        rec.set_camera_analysis_ingester(
            7,
            Some("rtsp://127.0.0.1:1/substream"),
            15,
            512,
            288,
            CodecKind::H264,
        )
        .expect("analysis session registers");
        assert_eq!(
            health
                .snapshot(7)
                .map(|h| h.decoder_output_frames)
                .unwrap_or(0),
            0,
            "attaching the substream must not leave main-stream frames counted \
             against the substream's geometry"
        );

        // ...and the same on the way back, which is the fallback path.
        for _ in 0..25 {
            health.observe_decoder_output(7);
        }
        rec.set_camera_analysis_ingester(7, None, 15, 512, 288, CodecKind::H264)
            .expect("analysis session detaches");
        assert_eq!(
            health
                .snapshot(7)
                .map(|h| h.decoder_output_frames)
                .unwrap_or(0),
            0,
            "falling back to the main stream must not carry the substream's \
             counters onto a different geometry"
        );
    }

    /// Camera 7's frame source, running, over a main session on a dead URL,
    /// so every frame the source delivers came from a session's rgb tap, which
    /// the test feeds. With `substream_at_start`, a substream session on a
    /// dead URL that has delivered before is registered before the source is
    /// built, so the source starts on it (SPEC-069's start path). The
    /// recorder publishes decode health and analysis-stream status.
    async fn a_running_source_over_a_silent_main_stream(
        dir: &Path,
        substream_at_start: bool,
    ) -> (
        GstClipRecorder,
        Arc<PreRollIngester>,
        tokio::sync::mpsc::Receiver<nexus_types::Frame>,
        tokio::task::JoinHandle<()>,
    ) {
        let store = std::sync::Arc::new(
            Store::open(&nexus_config::StoreConfig {
                url: format!("sqlite://{}?mode=rwc", dir.join("n.db").display()),
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let main = PreRollIngester::new_with_rgb(
            7,
            "rtsp://127.0.0.1:1/main",
            0,
            CodecKind::H264,
            crate::decode::DecodeMode::default(),
            15,
            512,
            288,
            None,
        )
        .unwrap();
        let rec = GstClipRecorder::new(store, dir, HashMap::from([(7, main.clone())]))
            .unwrap()
            .with_decode_health(Arc::new(crate::stats::DecodeHealthRegistry::default()))
            .with_analysis_stream(Arc::new(crate::stats::AnalysisStreamRegistry::new()));
        if substream_at_start {
            rec.set_camera_analysis_ingester(7, Some(SUBSTREAM), 15, 512, 288, CodecKind::H264)
                .expect("analysis session registers");
            rec.analysis_ingesters.read()[&7].mark_delivered();
        }
        let source = rec
            .shared_frame_source(7)
            .expect("camera 7 has a main session with an rgb tap");
        let (tx, frames) = tokio::sync::mpsc::channel(8);
        let task = tokio::spawn(async move {
            let _ = source.run(tx).await;
        });
        (rec, main, frames, task)
    }

    /// The substream URL the source tests register: dead, so every frame a
    /// session delivers is one the test sent.
    const SUBSTREAM: &str = "rtsp://127.0.0.1:1/substream";

    /// Poll `done` every 100 ms for up to `secs` seconds, blocking this worker
    /// while the source runs on the other; whether it came to hold.
    fn within(secs: f64, done: impl Fn() -> bool) -> bool {
        let deadline = std::time::Instant::now() + Duration::from_secs_f64(secs);
        loop {
            if done() {
                return true;
            }
            if std::time::Instant::now() > deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Send a frame into `tap` every `every` from a thread, until the
    /// returned flag is cleared.
    fn feed(
        tap: tokio::sync::broadcast::Sender<nexus_types::Frame>,
        every: Duration,
    ) -> (
        Arc<std::sync::atomic::AtomicBool>,
        std::thread::JoinHandle<()>,
    ) {
        let feeding = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let running = feeding.clone();
        let feeder = std::thread::spawn(move || {
            while running.load(std::sync::atomic::Ordering::SeqCst) {
                let _ = tap.send(rgb_frame());
                std::thread::sleep(every);
            }
        });
        (feeding, feeder)
    }

    fn rgb_frame() -> nexus_types::Frame {
        nexus_types::Frame {
            camera_id: 7,
            frame_id: 0,
            captured_at: chrono::Utc::now(),
            captured_mono: std::time::Instant::now(),
            width: 512,
            height: 288,
            format: nexus_types::PixelFormat::Rgb24,
            data: Arc::new(vec![0; 512 * 288 * 3]),
            trace_id: String::new(),
        }
    }

    /// SPEC-069's retry: a substream session registered while a camera's
    /// frame source already runs, after a fallback or a refused
    /// registration, is what the engine's retry produces. The source must
    /// take it up once it delivers a frame, read it from then on, and valve
    /// the main stream's rgb tap off again, without being rebuilt; a source
    /// that looks for its substream only when it is built never analyses it
    /// again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_substream_session_registered_after_its_source_started_is_taken_up_once_it_delivers()
    {
        let dir = tempfile::tempdir().unwrap();
        let (rec, main, mut frames, task) =
            a_running_source_over_a_silent_main_stream(dir.path(), false).await;

        rec.set_camera_analysis_ingester(
            7,
            Some("rtsp://127.0.0.1:1/substream"),
            15,
            512,
            288,
            CodecKind::H264,
        )
        .expect("analysis session registers");
        let session = rec.analysis_ingesters.read()[&7].clone();
        let tap = session.rgb_tap_sender().expect("rgb tap");
        // The main stream's decode counters, which the registration leaves.
        let health = rec.decode_health.clone().expect("decode health");
        for _ in 0..40 {
            health.observe_decoder_input_drop(7);
        }

        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        let delivered = loop {
            let _ = tap.send(rgb_frame());
            if frames.try_recv().is_ok() {
                break true;
            }
            if std::time::Instant::now() > deadline {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let valved = main.rgb_valve_is_closed();
        let drops = health.snapshot(7).map_or(0, |h| h.decoder_input_drops);
        // From then on analysis reads the session: its later frames reach the
        // source's output too, not only the one that triggered the take-up.
        while frames.try_recv().is_ok() {}
        for _ in 0..6 {
            let _ = tap.send(rgb_frame());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let mut later = 0;
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            while later < 6 && frames.recv().await.is_some() {
                later += 1;
            }
        })
        .await;
        task.abort();
        session.shutdown();
        main.shutdown();
        assert!(
            delivered,
            "the running source never took up the substream session registered after it started"
        );
        assert!(
            valved,
            "analysis reads the substream, so the main stream's rgb tap must be valved off"
        );
        assert_eq!(
            later, 6,
            "the taken-up session delivered 6 more frames and {later} reached analysis: the \
             source must read the session it took up"
        );
        assert_eq!(
            drops, 0,
            "taking the substream up must reset the camera's decode counters, or the main \
             stream's drops read as the substream losing frames"
        );
    }

    /// Taking a substream session up zeroes the camera's decode counters,
    /// which then describe another geometry, but must not retire the camera:
    /// `DecodeHealthRegistry::clear` is for a stopped camera, whose next
    /// ingester claims it back, and nothing claims a running camera back, so
    /// the probes of the session it now reads would go unrecorded until it
    /// restarts. Both registrations a running source takes up: a first one,
    /// which the recorder resets for itself, and a retry of a session the
    /// fallback shut down, which only the take-up resets.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_taken_up_substream_session_keeps_recording_the_cameras_decode_health() {
        for retry in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (rec, main, mut frames, task) =
                a_running_source_over_a_silent_main_stream(dir.path(), false).await;
            if retry {
                // A session the fallback shut down, which stays registered
                // until a retry replaces it. Shut down before it is
                // registered, so the running source never reads it.
                let fell_back = PreRollIngester::new_with_rgb(
                    7,
                    SUBSTREAM,
                    0,
                    CodecKind::H264,
                    crate::decode::DecodeMode::default(),
                    15,
                    512,
                    288,
                    None,
                )
                .unwrap();
                fell_back.shutdown();
                rec.analysis_ingesters.write().insert(7, fell_back);
            }
            rec.set_camera_analysis_ingester(7, Some(SUBSTREAM), 15, 512, 288, CodecKind::H264)
                .expect("analysis session registers");
            let session = rec.analysis_ingesters.read()[&7].clone();
            let tap = session.rgb_tap_sender().expect("rgb tap");
            let health = rec.decode_health.clone().expect("decode health");

            let deadline = std::time::Instant::now() + Duration::from_secs(15);
            let delivered = loop {
                let _ = tap.send(rgb_frame());
                if frames.try_recv().is_ok() {
                    break true;
                }
                if std::time::Instant::now() > deadline {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            // The taken-up session's decoder, as its probe records a frame.
            health.observe_decoder_output(7);
            let recorded = health.snapshot(7).map(|h| h.decoder_output_frames);
            task.abort();
            session.shutdown();
            main.shutdown();
            assert!(
                delivered,
                "retry={retry}: precondition: the running source never took the session up"
            );
            assert_eq!(
                recorded,
                Some(1),
                "retry={retry}: taking the session up retired the camera, so the decode \
                 health of the session analysis now reads is never recorded"
            );
        }
    }

    /// The same retry when the substream stays silent: the source must keep
    /// analysing the main stream while it waits, and give the session up
    /// (shut it down, and report it unavailable) once the first-frame grace
    /// runs out, so a retry that fails leaves analysis on the main stream and
    /// does not leave a second session reconnecting for the life of the
    /// camera.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_silent_substream_session_is_given_up_while_the_main_stream_keeps_analysis() {
        let dir = tempfile::tempdir().unwrap();
        let (rec, main, _frames, task) =
            a_running_source_over_a_silent_main_stream(dir.path(), false).await;

        rec.set_camera_analysis_ingester(
            7,
            Some("rtsp://127.0.0.1:1/substream"),
            15,
            512,
            288,
            CodecKind::H264,
        )
        .expect("analysis session registers");
        let session = rec.analysis_ingesters.read()[&7].clone();
        let tap = session.rgb_tap_sender().expect("rgb tap");
        let health = rec.decode_health.clone().expect("decode health");
        for _ in 0..40 {
            health.observe_decoder_input_drop(7);
        }

        let wait = |what: &'static str, secs: u64, done: &dyn Fn() -> bool| {
            let deadline = std::time::Instant::now() + Duration::from_secs(secs);
            let ok = loop {
                if done() {
                    break true;
                }
                if std::time::Instant::now() > deadline {
                    break false;
                }
                std::thread::sleep(Duration::from_millis(100));
            };
            (what, ok)
        };
        let watched = wait("the source never watched the new session", 15, &|| {
            tap.receiver_count() > 0
        });
        let open_while_waiting = !main.rgb_valve_is_closed();
        let given_up = wait("the silent session was never given up", 40, &|| {
            session.is_shutdown()
        });
        let open_after = !main.rgb_valve_is_closed();
        let drops = health.snapshot(7).map_or(0, |h| h.decoder_input_drops);
        let status = rec
            .analysis_stream
            .as_ref()
            .and_then(|r| r.snapshot(7))
            .map(|s| (s.mode, s.state, s.reason));
        task.abort();
        session.shutdown();
        main.shutdown();
        for (what, ok) in [watched, given_up] {
            assert!(ok, "{what}");
        }
        assert_eq!(
            status,
            Some((
                "mainstream".to_string(),
                "unavailable".to_string(),
                Some("refused".to_string())
            )),
            "a given-up substream must be reported unavailable, with why"
        );
        assert!(
            open_while_waiting,
            "waiting on a silent substream valved the main stream off: analysis sees nothing"
        );
        assert!(
            open_after,
            "giving the substream up must leave analysis on the main stream"
        );
        assert_eq!(
            drops, 40,
            "analysis never left the main stream, so its decode counters must survive"
        );
    }

    /// While a substream stays refused, each pass's retry is given up in turn
    /// and the next pass registers another. A give-up must leave the source
    /// watching the registry, so the next retry's session is read beside the
    /// main stream and taken up once it delivers. A source that kept the
    /// given-up session would judge the dead one on every tick and never look
    /// again: each later retry would reconnect, or decode with no reader, for
    /// the life of the camera, and analysis would stay on the main stream.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retry_registered_after_a_give_up_is_watched_and_taken_up() {
        let dir = tempfile::tempdir().unwrap();
        let (rec, main, mut frames, task) =
            a_running_source_over_a_silent_main_stream(dir.path(), false).await;

        rec.set_camera_analysis_ingester(7, Some(SUBSTREAM), 15, 512, 288, CodecKind::H264)
            .expect("the retry registers");
        let given_up = rec.analysis_ingesters.read()[&7].clone();
        let gave_up = within(35.0, || given_up.is_shutdown());
        // The next pass's retry.
        rec.set_camera_analysis_ingester(7, Some(SUBSTREAM), 15, 512, 288, CodecKind::H264)
            .expect("the next retry registers");
        let retry = rec.analysis_ingesters.read()[&7].clone();
        let tap = retry.rgb_tap_sender().expect("rgb tap");
        let watched = within(7.0, || tap.receiver_count() > 0);
        let _ = tap.send(rgb_frame());
        let delivered = tokio::time::timeout(Duration::from_millis(2500), frames.recv())
            .await
            .is_ok_and(|f| f.is_some());
        let valved = main.rgb_valve_is_closed();

        task.abort();
        given_up.shutdown();
        retry.shutdown();
        main.shutdown();
        assert!(
            gave_up,
            "precondition: the source never gave the first retry's silent session up"
        );
        assert!(
            !Arc::ptr_eq(&given_up, &retry),
            "the next retry must start a new session"
        );
        assert!(
            watched,
            "the source never watched the retry registered after it gave one up"
        );
        assert!(
            delivered && valved,
            "the next retry's session delivered, and the source did not take it up \
             (frame delivered: {delivered}, main valve closed: {valved})"
        );
    }

    /// The crowd resize rebuilds a camera's frame source while the engine's
    /// retry of a refused substream is registered: a session that has not
    /// delivered a frame. The rebuilt source must not start on it, since
    /// that valves the main stream off and analyses nothing for the whole
    /// first-frame grace; it starts on the main stream and leaves the retry
    /// to its watch, as the source it replaced did.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_source_rebuilt_while_an_unproven_retry_is_registered_keeps_analysing_the_main_stream(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (rec, _main, _frames, task) =
            a_running_source_over_a_silent_main_stream(dir.path(), false).await;
        rec.set_camera_analysis_ingester(7, Some(SUBSTREAM), 15, 512, 288, CodecKind::H264)
            .expect("the retry registers");
        // The crowd resize, then the supervisor's rebuild of its source.
        assert!(
            rec.resize_camera_rgb_tap(7, 640, 360).expect("resize"),
            "precondition: the resize must ask for a rebuilt source"
        );
        task.abort();
        let main = rec.ingesters.read()[&7].clone();
        let retry = rec.analysis_ingesters.read()[&7].clone();
        let source = rec.shared_frame_source(7).expect("the rebuilt source");
        let (tx, mut frames) = tokio::sync::mpsc::channel(8);
        let task = tokio::spawn(async move {
            let _ = source.run(tx).await;
        });
        let (feeding, feeder) = feed(
            main.rgb_tap_sender().expect("rgb tap"),
            Duration::from_millis(50),
        );
        let reached = tokio::time::timeout(Duration::from_secs(3), frames.recv())
            .await
            .is_ok_and(|f| f.is_some());
        let open = !main.rgb_valve_is_closed();
        let reported = rec
            .analysis_stream
            .as_ref()
            .and_then(|r| r.snapshot(7))
            .map(|s| (s.mode, s.state));

        feeding.store(false, std::sync::atomic::Ordering::SeqCst);
        task.abort();
        retry.shutdown();
        main.shutdown();
        let _ = feeder.join();
        assert!(
            reached,
            "the main stream delivered and none of its frames reached analysis: the rebuilt \
             source started on a retry's session that has never delivered"
        );
        assert!(
            open,
            "the rebuilt source valved the main stream off for a session that has never delivered"
        );
        assert_eq!(
            reported,
            Some(("substream".to_string(), "probing".to_string())),
            "a substream session is registered and not yet judged: the camera is probing it, \
             not reading the main stream by design"
        );
    }

    /// The SPEC-069 start path, for the session it is right for: one that has
    /// delivered. A running source takes a substream session up once it
    /// delivers; a source the crowd resize then rebuilds starts on the
    /// resized session, with the main stream valved off, rather than decoding
    /// the main stream until the new session's first frame.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_source_rebuilt_after_its_substream_delivered_starts_on_the_substream_again() {
        let dir = tempfile::tempdir().unwrap();
        let (rec, _main, mut frames, task) =
            a_running_source_over_a_silent_main_stream(dir.path(), false).await;
        rec.set_camera_analysis_ingester(7, Some(SUBSTREAM), 15, 512, 288, CodecKind::H264)
            .expect("analysis session registers");
        let session = rec.analysis_ingesters.read()[&7].clone();
        let tap = session.rgb_tap_sender().expect("rgb tap");
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        let read = loop {
            let _ = tap.send(rgb_frame());
            if frames.try_recv().is_ok() {
                break true;
            }
            if std::time::Instant::now() > deadline {
                break false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert!(
            rec.resize_camera_rgb_tap(7, 640, 360).expect("resize"),
            "precondition: the resize must ask for a rebuilt source"
        );
        task.abort();
        let main = rec.ingesters.read()[&7].clone();
        let resized = rec.analysis_ingesters.read()[&7].clone();
        let source = rec.shared_frame_source(7).expect("the rebuilt source");
        let (tx, mut frames) = tokio::sync::mpsc::channel(8);
        let task = tokio::spawn(async move {
            let _ = source.run(tx).await;
        });
        // Before the resized session sends anything: a source that started on
        // the main stream would valve it off only once that session delivers.
        let valved = within(2.0, || main.rgb_valve_is_closed());
        let (feeding, feeder) = feed(
            resized.rgb_tap_sender().expect("rgb tap"),
            Duration::from_millis(50),
        );
        let reached = tokio::time::timeout(Duration::from_secs(3), frames.recv())
            .await
            .is_ok_and(|f| f.is_some());

        feeding.store(false, std::sync::atomic::Ordering::SeqCst);
        task.abort();
        resized.shutdown();
        main.shutdown();
        let _ = feeder.join();
        assert!(
            read,
            "precondition: the running source never read its substream"
        );
        assert!(
            reached && valved,
            "the rebuilt source did not start on the resized substream session (frame reached \
             analysis: {reached}, main valve closed before it delivered: {valved})"
        );
    }

    /// SPEC-069's retry from the state it exists for: a source that started
    /// on its substream session, fell back from it, and has analysed the main
    /// stream since. The session it fell back from stays in the recorder's
    /// registry, shut down, until the engine's retry replaces it, and the
    /// source must not read it again. The retry's session must then be taken
    /// up in its place and judged from its own first frame: reported probing,
    /// with the camera's decode counters reset, and a rate that counts its
    /// frames, not the main stream's before it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retry_after_a_fallback_is_taken_up_in_place_of_the_session_that_fell_back() {
        let dir = tempfile::tempdir().unwrap();
        let (rec, main, _frames, task) =
            a_running_source_over_a_silent_main_stream(dir.path(), true).await;
        let status = rec.analysis_stream.clone().expect("analysis stream");
        let health = rec.decode_health.clone().expect("decode health");
        let fallen = rec.analysis_ingesters.read()[&7].clone();
        let fallen_tap = fallen.rgb_tap_sender().expect("rgb tap");
        let now = || status.snapshot(7).map(|s| (s.mode, s.state, s.reason));

        // The source's own fallback: its session delivers nothing inside the
        // first-frame grace. Then the main stream delivers, 20 frames a second.
        let fell_back = within(35.0, || {
            fallen.is_shutdown() && fallen_tap.receiver_count() == 0
        });
        let after_fallback = (main.rgb_valve_is_closed(), now());
        let (feeding_main, main_feeder) = feed(
            main.rgb_tap_sender().expect("rgb tap"),
            Duration::from_millis(50),
        );
        // Two health ticks with only the fallen-back session in the registry.
        let read_again = within(7.0, || fallen_tap.receiver_count() > 0);

        // The engine's retry, and the main stream's decode counters it leaves.
        rec.set_camera_analysis_ingester(7, Some(SUBSTREAM), 15, 512, 288, CodecKind::H264)
            .expect("the retry registers");
        let retry = rec.analysis_ingesters.read()[&7].clone();
        let retry_tap = retry.rgb_tap_sender().expect("rgb tap");
        for _ in 0..40 {
            health.observe_decoder_input_drop(7);
        }
        let watched = within(7.0, || retry_tap.receiver_count() > 0);
        let open_while_waiting = !main.rgb_valve_is_closed();
        // One frame, just after the health tick that started reading the
        // session, so the next tick is about 5 s away.
        let _ = retry_tap.send(rgb_frame());
        let taken_up = within(2.5, || {
            main.rgb_valve_is_closed() && now().is_some_and(|(mode, _, _)| mode == "substream")
        });
        let drops = health.snapshot(7).map_or(0, |h| h.decoder_input_drops);
        feeding_main.store(false, std::sync::atomic::Ordering::SeqCst);
        // Two health ticks later the rate reported is the retry's alone: one
        // frame over at least 5 s.
        std::thread::sleep(Duration::from_millis(10_500));
        let judged = status.snapshot(7);

        task.abort();
        retry.shutdown();
        main.shutdown();
        let _ = main_feeder.join();
        assert!(
            fell_back,
            "precondition: the source never fell back from its silent substream session"
        );
        assert_eq!(
            after_fallback,
            (
                false,
                Some((
                    "mainstream".to_string(),
                    "unavailable".to_string(),
                    Some("refused".to_string())
                ))
            ),
            "precondition: the fallback reopens the main valve and reports why"
        );
        assert!(
            !read_again,
            "the source read the session it fell back from again, which the fallback shut down"
        );
        assert!(
            !Arc::ptr_eq(&fallen, &retry),
            "the retry must start a new session"
        );
        assert!(watched, "the source never watched the retry's session");
        assert!(
            open_while_waiting,
            "waiting on the retry's session valved the main stream off"
        );
        assert!(
            taken_up,
            "the retry's session delivered, and the source did not take it up at once, valve \
             the main stream off and report it probing"
        );
        assert_eq!(
            drops, 0,
            "taking the retry's session up must reset the camera's decode counters"
        );
        let judged = judged.expect("status");
        assert_eq!(
            (judged.mode.as_str(), judged.state.as_str()),
            ("substream", "active"),
            "the retry's session, one frame in, is inside its rate settle"
        );
        assert!(
            judged.fps < 1.0,
            "the retry's session delivered one frame, but the source reported {} fps: it counted \
             frames from before it took the session up",
            judged.fps
        );
    }

    /// A session taken up by a retry is the session analysis reads: judged at
    /// its own advertised rate, and the one its fallback shuts down.
    /// Registered at 30 fps and delivering about 10, it is below half its
    /// rate, so once the rate settles the source must fall back from it and
    /// shut it down. Judged at the default 15 fps it would pass; a fallback
    /// that shut another session down would leave it decoding with no reader,
    /// the double decode SPEC-069 exists to remove.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_taken_up_session_is_judged_at_its_own_rate_and_is_the_one_its_fallback_shuts_down() {
        let dir = tempfile::tempdir().unwrap();
        let (rec, main, _frames, task) =
            a_running_source_over_a_silent_main_stream(dir.path(), false).await;
        let status = rec.analysis_stream.clone().expect("analysis stream");

        rec.set_camera_analysis_ingester(7, Some(SUBSTREAM), 30, 512, 288, CodecKind::H264)
            .expect("the retry registers");
        let session = rec.analysis_ingesters.read()[&7].clone();
        let tap = session.rgb_tap_sender().expect("rgb tap");
        let watched = within(7.0, || tap.receiver_count() > 0);
        let (feeding, feeder) = feed(tap, Duration::from_millis(100));
        let taken_up = within(2.0, || main.rgb_valve_is_closed());
        let fell_back = within(80.0, || session.is_shutdown());
        let open_after = !main.rgb_valve_is_closed();
        let after = status.snapshot(7).map(|s| (s.state, s.reason));

        feeding.store(false, std::sync::atomic::Ordering::SeqCst);
        let _ = feeder.join();
        task.abort();
        session.shutdown();
        main.shutdown();
        assert!(
            watched,
            "precondition: the source never watched the session"
        );
        assert!(
            taken_up,
            "precondition: the source never took the session up"
        );
        assert!(
            fell_back,
            "the session analysis read delivered below half its advertised rate and was not \
             shut down"
        );
        assert!(
            open_after,
            "falling back must reopen the main stream's rgb tap"
        );
        assert_eq!(
            after,
            Some(("unavailable".to_string(), Some("unhealthy".to_string()))),
            "the fallback must report the session unhealthy"
        );
    }

    /// SPEC-069 invariant I2, the other half of the fixture already covering
    /// I2/I4 for an analysis-only camera: when a camera has BOTH a main
    /// ingester and an analysis ingester registered — the normal converted-
    /// camera case, not the edge case — `open()` must still resolve the
    /// **main** session. It never even looks at `analysis_ingesters`
    /// (`shared_frame_source` is the only reader of that map, and it only
    /// feeds the detector's `SharedRtspSource`, not clips), so registering
    /// an analysis session at a different codec must not change what gets
    /// recorded.
    ///
    /// Reverted-and-confirmed-red: temporarily making `open()` resolve
    /// `self.analysis_ingesters` instead of (or in preference to)
    /// `self.ingesters` flips the recorded `ClipMeta.codec` from `h264` to
    /// `h265` and this test fails on the codec assert.
    #[tokio::test]
    async fn a_camera_with_both_sessions_records_from_the_main_ingester_only() {
        let (store, _dir, clips_dir) = fixture().await;
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();

        rec.add_camera_ingester(
            1,
            "rtsp://127.0.0.1:1/main",
            5,
            15,
            960,
            540,
            CodecKind::H264,
        )
        .expect("main ingester registers");
        rec.set_camera_analysis_ingester(
            1,
            Some("rtsp://127.0.0.1:1/substream"),
            15,
            512,
            288,
            CodecKind::H265,
        )
        .expect("analysis session registers");

        let handle = rec
            .open(OpenClip {
                camera_id: 1,
                started_at: Utc::now(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .expect(
                "open() must resolve the main ingester even though an \
                     analysis session is also registered for this camera",
            );
        let meta = rec
            .close(
                handle,
                ClipFinal {
                    ended_at: Utc::now(),
                },
            )
            .await
            .expect("close() succeeds");
        assert_eq!(
            meta.codec, "h264",
            "the clip must be cut from the main session's codec (h264), not \
             the analysis session's (h265) — got {meta:?}"
        );
    }

    /// M_PERF_CROWD E2 under SPEC-069. While a camera's analysis session is
    /// live, the supervisor reads its frames from that session, with the
    /// main RGB tap valved off, and `SharedRtspSource` falls back to the
    /// main tap without telling the supervisor. The crowd resize has to move
    /// both taps to the new frame: without the analysis one the supervisor
    /// keeps getting frames at the old size while it believes they are
    /// downscaled, and without the main one a fallback does the same.
    #[tokio::test]
    async fn a_crowd_resize_moves_both_taps_while_an_analysis_session_is_live() {
        let (store, _dir, clips_dir) = fixture().await;
        let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
        rec.add_camera_ingester(
            1,
            "rtsp://127.0.0.1:1/main",
            5,
            15,
            1024,
            576,
            CodecKind::H264,
        )
        .expect("main ingester registers");
        rec.set_camera_analysis_ingester(
            1,
            Some("rtsp://127.0.0.1:1/substream"),
            15,
            1024,
            576,
            CodecKind::H265,
        )
        .expect("analysis session registers");
        let analysis_before = rec.analysis_ingesters.read().get(&1).cloned().unwrap();

        assert!(
            rec.resize_camera_rgb_tap(1, 512, 288).expect("resize"),
            "the supervisor must be told to rebuild its source"
        );

        let analysis_after = rec.analysis_ingesters.read().get(&1).cloned().unwrap();
        assert_eq!(
            (analysis_after.rgb_w(), analysis_after.rgb_h()),
            (512, 288),
            "the analysis session is the tap the supervisor reads, so it takes the new dims"
        );
        assert!(
            !analysis_after.is_shutdown(),
            "the rebuilt session must be live"
        );
        assert!(
            analysis_before.is_shutdown(),
            "the old session must be shut down"
        );
        assert_eq!(analysis_after.url(), "rtsp://127.0.0.1:1/substream");
        assert_eq!(analysis_after.codec(), CodecKind::H265);
        assert_eq!(analysis_after.max_fps(), 15);
        assert_eq!(analysis_after.pre_roll_secs(), 0);
        let main_after = rec.ingesters.read().get(&1).cloned().unwrap();
        assert_eq!(
            (main_after.rgb_w(), main_after.rgb_h()),
            (512, 288),
            "the main tap is what a fallback reads, so it takes the new dims too"
        );
        assert_eq!(main_after.pre_roll_secs(), 5);
    }

    /// The other side of the rule above: with no analysis session, or one
    /// the SPEC-069 fallback shut down, the supervisor reads the main tap,
    /// so that is the tap the crowd resize rebuilds, and a dead analysis
    /// session is left as it is.
    #[tokio::test]
    async fn a_crowd_resize_rebuilds_the_main_tap_when_no_live_analysis_session_feeds_the_supervisor(
    ) {
        for fallen_back in [false, true] {
            let (store, _dir, clips_dir) = fixture().await;
            let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
            rec.add_camera_ingester(
                1,
                "rtsp://127.0.0.1:1/main",
                5,
                15,
                1024,
                576,
                CodecKind::H264,
            )
            .expect("main ingester registers");
            if fallen_back {
                rec.set_camera_analysis_ingester(
                    1,
                    Some("rtsp://127.0.0.1:1/substream"),
                    15,
                    1024,
                    576,
                    CodecKind::H265,
                )
                .expect("analysis session registers");
                // What the fallback does to an unusable substream.
                rec.analysis_ingesters.read().get(&1).unwrap().shutdown();
            }
            let analysis_before = rec.analysis_ingesters.read().get(&1).cloned();

            assert!(rec.resize_camera_rgb_tap(1, 512, 288).expect("resize"));

            let main_after = rec.ingesters.read().get(&1).cloned().unwrap();
            assert_eq!(
                (main_after.rgb_w(), main_after.rgb_h()),
                (512, 288),
                "fallen_back={fallen_back}: the main tap is the one the supervisor reads"
            );
            assert_eq!(main_after.pre_roll_secs(), 5);
            let analysis_after = rec.analysis_ingesters.read().get(&1).cloned();
            assert_eq!(
                analysis_before.map(|a| Arc::as_ptr(&a)),
                analysis_after.as_ref().map(Arc::as_ptr),
                "fallen_back={fallen_back}: a dead analysis session must not be rebuilt"
            );
            if let Some(a) = analysis_after {
                assert_eq!((a.rgb_w(), a.rgb_h()), (1024, 576));
            }
        }
    }

    /// E2 under SPEC-069's retry. The crowd resize moves the main tap to the
    /// supervisor's new frame and leaves a session the fallback shut down as
    /// it was, and the engine's retry passes the frame the camera started
    /// at. The session the retry builds is the one the running source takes
    /// up next, so it must come back at the main tap's frame, the one the
    /// supervisor runs at, whether the fallback came before the resize or
    /// after it: at the start's frame the supervisor would read frames of
    /// one size while it believes they are another.
    #[tokio::test]
    async fn a_retried_analysis_session_is_built_at_the_frame_the_crowd_resize_left() {
        for fell_back_first in [true, false] {
            let (store, _dir, clips_dir) = fixture().await;
            let rec = GstClipRecorder::new(store, &clips_dir, HashMap::new()).unwrap();
            rec.add_camera_ingester(
                1,
                "rtsp://127.0.0.1:1/main",
                5,
                15,
                1024,
                576,
                CodecKind::H264,
            )
            .expect("main ingester registers");
            let register = || {
                rec.set_camera_analysis_ingester(
                    1,
                    Some("rtsp://127.0.0.1:1/substream"),
                    15,
                    1024,
                    576,
                    CodecKind::H265,
                )
            };
            register().expect("analysis session registers");
            // What the fallback does to an unusable substream.
            let fall_back = || rec.analysis_ingesters.read().get(&1).unwrap().shutdown();
            if fell_back_first {
                fall_back();
            }
            assert!(rec.resize_camera_rgb_tap(1, 512, 288).expect("resize"));
            if !fell_back_first {
                fall_back();
            }

            // The engine's retry, at the frame the camera started at.
            register().expect("the retry registers");

            let retried = rec.analysis_ingesters.read().get(&1).cloned().unwrap();
            assert!(
                !retried.is_shutdown(),
                "fell_back_first={fell_back_first}: the retry must build a live session"
            );
            assert_eq!(
                (retried.rgb_w(), retried.rgb_h()),
                (512, 288),
                "fell_back_first={fell_back_first}: the retried session must run at the main \
                 tap's frame, which the crowd resize moved with the supervisor"
            );
        }
    }
}

// #358 regression fixture: a stream that carries SPS/PPS once per session
// (what `rtph264depay` injects from the SDP sprop) and a clip whose
// snapshot starts at the second GOP. Needs `x264enc` + `avdec_h264`
// (the Linux CI `gstreamer` job, local dev); skips without them.
#[cfg(test)]
mod sdp_only_param_set_tests {
    use super::*;
    use crate::param_sets::ParamSetCache;
    use gstreamer_app::AppSink;

    fn has_elements(names: &[&str]) -> bool {
        gst::init().is_ok() && names.iter().all(|n| gst::ElementFactory::find(n).is_some())
    }

    /// Four GOPs of H.264, AU-aligned, with SPS/PPS on every IDR.
    fn gen_aus() -> Vec<NalSample> {
        let desc = "videotestsrc num-buffers=60 is-live=false \
             ! video/x-raw,width=320,height=240,framerate=30/1 \
             ! x264enc key-int-max=15 tune=zerolatency \
             ! h264parse config-interval=-1 \
             ! video/x-h264,stream-format=byte-stream,alignment=au \
             ! appsink name=out sync=false";
        let pipeline = gst::parse::launch(desc)
            .unwrap()
            .downcast::<gst::Pipeline>()
            .unwrap();
        let sink = pipeline
            .by_name("out")
            .unwrap()
            .downcast::<AppSink>()
            .unwrap();
        pipeline.set_state(gst::State::Playing).unwrap();
        let mut out = Vec::new();
        while let Ok(sample) = sink.pull_sample() {
            let buffer = sample.buffer().unwrap();
            let pts = buffer.pts().map(|t| Duration::from_nanos(t.nseconds()));
            out.push(NalSample {
                pts,
                dts: pts,
                is_keyframe: !buffer.flags().contains(gst::BufferFlags::DELTA_UNIT),
                data: bytes::Bytes::copy_from_slice(&buffer.map_readable().unwrap()),
                epoch: 0,
            });
        }
        pipeline.set_state(gst::State::Null).unwrap();
        out
    }

    /// Mux `samples` through the recorder's own pipeline; return the file
    /// size and whether it decodes to EOS.
    fn record(samples: &[NalSample]) -> (u64, bool) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("clip.mp4");
        let (pipeline, appsrc) = GstClipRecorder::build_pipeline(&path, CodecKind::H264).unwrap();
        pipeline.set_state(gst::State::Playing).unwrap();
        let base = samples[0].pts.unwrap();
        let mut last = None;
        for s in samples {
            last = Some(push_sample(&appsrc, s, base, last, FALLBACK_FRAME_INTERVAL_NS).unwrap());
        }
        let _ = appsrc.end_of_stream();
        let bus = pipeline.bus().unwrap();
        let _ = bus.timed_pop_filtered(
            Some(gst::ClockTime::from_seconds(10)),
            &[gst::MessageType::Eos, gst::MessageType::Error],
        );
        pipeline.set_state(gst::State::Null).unwrap();
        let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let loc = path.to_string_lossy().replace('"', "");
        let check = gst::parse::launch(&format!(
            "filesrc location=\"{loc}\" ! qtdemux ! h264parse ! avdec_h264 ! fakesink sync=false"
        ))
        .unwrap()
        .downcast::<gst::Pipeline>()
        .unwrap();
        let decoded = check.set_state(gst::State::Playing).is_ok()
            && matches!(
                check
                    .bus()
                    .unwrap()
                    .timed_pop_filtered(
                        Some(gst::ClockTime::from_seconds(10)),
                        &[gst::MessageType::Eos, gst::MessageType::Error],
                    )
                    .map(|m| m.type_()),
                Some(gst::MessageType::Eos)
            );
        check.set_state(gst::State::Null).unwrap();
        (size, decoded)
    }

    /// Drop every in-band SPS/PPS after the first AU, which is what an
    /// SDP-only camera looks like downstream of `rtph264depay`.
    fn strip_repeated_params(mut samples: Vec<NalSample>) -> Vec<NalSample> {
        for s in samples.iter_mut().skip(1) {
            let d = &s.data;
            let mut starts = Vec::new();
            let mut i = 0;
            while i + 3 < d.len() {
                if d[i..i + 4] == [0, 0, 0, 1] {
                    starts.push(i);
                    i += 4;
                } else {
                    i += 1;
                }
            }
            let mut kept = Vec::with_capacity(d.len());
            for (n, &st) in starts.iter().enumerate() {
                let end = starts.get(n + 1).copied().unwrap_or(d.len());
                if !matches!(d[st + 4] & 0x1f, 7 | 8) {
                    kept.extend_from_slice(&d[st..end]);
                }
            }
            s.data = kept.into();
        }
        samples
    }

    fn from_second_gop(samples: Vec<NalSample>) -> Vec<NalSample> {
        let second = samples
            .iter()
            .enumerate()
            .filter(|(_, s)| s.is_keyframe)
            .nth(1)
            .map(|(i, _)| i)
            .expect("fixture has a second GOP");
        samples[second..].to_vec()
    }

    fn through_cache(samples: Vec<NalSample>) -> Vec<NalSample> {
        let mut cache = ParamSetCache::new(false);
        samples
            .into_iter()
            .map(|mut s| {
                if let Some(data) = cache.process(&s.data) {
                    s.data = data.into();
                }
                s
            })
            .collect()
    }

    #[test]
    fn a_second_gop_clip_from_an_sdp_only_stream_plays_back() {
        if !has_elements(&["x264enc", "avdec_h264", "mp4mux"]) {
            eprintln!("skipping: x264enc/avdec_h264/mp4mux not available");
            return;
        }
        let aus = strip_repeated_params(gen_aus());
        // Without re-injection the second GOP has no SPS/PPS: the
        // recorder writes nothing playable (the #358 0-byte clips).
        let (_, decoded) = record(&from_second_gop(aus.clone()));
        assert!(!decoded, "fixture must reproduce the bare-IDR failure");
        let (size, decoded) = record(&from_second_gop(through_cache(aus)));
        assert!(decoded, "re-injected clip must decode");
        assert!(size >= MIN_PLAYABLE_CLIP_BYTES, "clip is {size} bytes");
    }

    #[test]
    fn a_stream_with_params_on_every_idr_is_byte_identical() {
        if !has_elements(&["x264enc"]) {
            eprintln!("skipping: x264enc not available");
            return;
        }
        let aus = gen_aus();
        let mut cache = ParamSetCache::new(false);
        for s in &aus {
            assert_eq!(cache.process(&s.data), None, "no AU may be rewritten");
        }
    }
}

/// #375 / #376: a clip never splices two stream epochs into one file, and a
/// clip whose header overwrote its first fragment is caught at close.
#[cfg(test)]
mod epoch_tests {
    use super::*;
    use crate::preroll::NalRingBuffer;
    use gstreamer_app::AppSink;
    use nexus_config::{CameraConfig, StoreConfig};

    fn has_elements(names: &[&str]) -> bool {
        gst::init().is_ok() && names.iter().all(|n| gst::ElementFactory::find(n).is_some())
    }

    /// `n` AUs of `profile` H.264 at `fps`, a keyframe every second, stamped
    /// `start`, `start + 1/fps`, ... — the way the #376 repro encodes them.
    fn encode(fps: u32, profile: &str, n: u32, start: Duration) -> Vec<NalSample> {
        encode_with_sps_id(fps, profile, n, start, 0)
    }

    /// [`encode`] with x264's `sps-id` option, which numbers the SPS (and
    /// the PPS that refers to it) `sps_id` instead of 0.
    fn encode_with_sps_id(
        fps: u32,
        profile: &str,
        n: u32,
        start: Duration,
        sps_id: u32,
    ) -> Vec<NalSample> {
        let desc = format!(
            "videotestsrc num-buffers={n} pattern=ball \
             ! video/x-raw,width=320,height=240,framerate={fps}/1 \
             ! x264enc bframes=0 key-int-max={fps} tune=zerolatency \
               option-string=sps-id={sps_id} \
             ! video/x-h264,profile={profile},stream-format=byte-stream,alignment=au \
             ! appsink name=out sync=false"
        );
        let pipeline = gst::parse::launch(&desc)
            .unwrap()
            .downcast::<gst::Pipeline>()
            .unwrap();
        let sink = pipeline
            .by_name("out")
            .unwrap()
            .downcast::<AppSink>()
            .unwrap();
        pipeline.set_state(gst::State::Playing).unwrap();
        let mut out = Vec::new();
        while let Ok(sample) = sink.pull_sample() {
            let buffer = sample.buffer().unwrap();
            let pts = start + Duration::from_secs(1) * out.len() as u32 / fps;
            out.push(NalSample {
                pts: Some(pts),
                dts: Some(pts),
                is_keyframe: !buffer.flags().contains(gst::BufferFlags::DELTA_UNIT),
                data: bytes::Bytes::copy_from_slice(&buffer.map_readable().unwrap()),
                epoch: 0,
            });
        }
        pipeline.set_state(gst::State::Null).unwrap();
        out
    }

    /// `(type, offset, size)` of each top-level box `bytes` holds.
    fn top_level_boxes(bytes: &[u8]) -> Vec<([u8; 4], usize, usize)> {
        let mut out = Vec::new();
        let mut off = 0;
        while let Some(h) = bytes.get(off..off + 8) {
            let size = u32::from_be_bytes([h[0], h[1], h[2], h[3]]) as usize;
            out.push(([h[4], h[5], h[6], h[7]], off, size));
            if size < 8 {
                break;
            }
            off += size;
        }
        out
    }

    /// Type of the box after `moov`, or `None` when nothing follows it.
    fn box_after_moov(bytes: &[u8]) -> Option<[u8; 4]> {
        let boxes = top_level_boxes(bytes);
        let moov = boxes.iter().position(|b| &b.0 == b"moov")?;
        boxes.get(moov + 1).map(|b| b.0)
    }

    /// Sample entries in the video track's `stsd`.
    fn stsd_entries(bytes: &[u8]) -> u32 {
        fn find(bytes: &[u8], path: &[&[u8; 4]]) -> Option<usize> {
            let mut off = 0;
            while let Some(h) = bytes.get(off..off + 8) {
                let size = u32::from_be_bytes([h[0], h[1], h[2], h[3]]) as usize;
                if size < 8 {
                    return None;
                }
                if &h[4..8] == path[0] {
                    return if path.len() == 1 {
                        Some(off)
                    } else {
                        find(&bytes[off + 8..off + size], &path[1..]).map(|o| off + 8 + o)
                    };
                }
                off += size;
            }
            None
        }
        let stsd = find(
            bytes,
            &[b"moov", b"trak", b"mdia", b"minf", b"stbl", b"stsd"],
        )
        .expect("file has an stsd");
        u32::from_be_bytes(bytes[stsd + 12..stsd + 16].try_into().unwrap())
    }

    /// Whether `path` decodes to EOS from offset 0.
    fn decodes(path: &Path) -> bool {
        let loc = path.to_string_lossy().replace('"', "");
        let check = gst::parse::launch(&format!(
            "filesrc location=\"{loc}\" ! qtdemux ! h264parse ! avdec_h264 ! fakesink sync=false"
        ))
        .unwrap()
        .downcast::<gst::Pipeline>()
        .unwrap();
        let eos = check.set_state(gst::State::Playing).is_ok()
            && matches!(
                check
                    .bus()
                    .unwrap()
                    .timed_pop_filtered(
                        Some(gst::ClockTime::from_seconds(10)),
                        &[gst::MessageType::Eos, gst::MessageType::Error],
                    )
                    .map(|m| m.type_()),
                Some(gst::MessageType::Eos)
            );
        check.set_state(gst::State::Null).unwrap();
        eos
    }

    /// Send EOS and wait for the muxer to finish the file.
    fn finish(pipeline: &gst::Pipeline, appsrc: &AppSrc) {
        let _ = appsrc.end_of_stream();
        let _ = pipeline.bus().unwrap().timed_pop_filtered(
            Some(gst::ClockTime::from_seconds(10)),
            &[gst::MessageType::Eos, gst::MessageType::Error],
        );
        pipeline.set_state(gst::State::Null).unwrap();
    }

    struct Recorded {
        path: PathBuf,
        bytes: Vec<u8>,
        /// The pump stopped on its own, before the stop signal.
        pump_ended: bool,
        /// What the pump reported to the supervisor.
        ended_on_epoch_change: bool,
        stats: PumpStats,
        /// Buffers that left appsrc: what the prepend and the pump pushed.
        pushed: usize,
        /// The media the pump reported written while it still ran.
        media_ms: u64,
        _dir: tempfile::TempDir,
    }

    /// Record a clip the way `open()` + `close()` do: prepend `snapshot`,
    /// then run the live pump over `live` as the ingester broadcasts it.
    async fn record_through_pump(snapshot: Vec<NalSample>, live: Vec<NalSample>) -> Recorded {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("clip.mp4");
        let (pipeline, appsrc) = GstClipRecorder::build_pipeline(&path, CodecKind::H264).unwrap();
        let pushed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = pushed.clone();
        appsrc
            .static_pad("src")
            .unwrap()
            .add_probe(gst::PadProbeType::BUFFER, move |_, _| {
                counter.fetch_add(1, Ordering::Relaxed);
                gst::PadProbeReturn::Ok
            });
        pipeline.set_state(gst::State::Playing).unwrap();
        let base_pts = snapshot
            .iter()
            .find_map(|s| s.pts)
            .unwrap_or(Duration::ZERO);
        let mut last_written = None;
        for s in &snapshot {
            last_written = Some(
                push_sample(
                    &appsrc,
                    s,
                    base_pts,
                    last_written,
                    FALLBACK_FRAME_INTERVAL_NS,
                )
                .unwrap(),
            );
        }
        let (tx, rx) = broadcast::channel(1024);
        let (gate_tx, gate_rx) = oneshot::channel();
        let (stop_tx, stop_rx) = oneshot::channel();
        let epoch_ended = Arc::new(AtomicBool::new(false));
        let media_written = Arc::new(AtomicU64::new(0));
        let mut pump = tokio::spawn(run_live_pump(
            1,
            CodecKind::H264,
            appsrc.clone(),
            rx,
            (!snapshot.is_empty()).then_some(base_pts),
            gate_rx,
            stop_rx,
            snapshot.first().map(|s| s.epoch),
            epoch_ended.clone(),
            media_written.clone(),
        ));
        gate_tx
            .send(PumpGate {
                clip_id: 1,
                last_pushed_pts: snapshot.iter().filter_map(|s| s.pts).next_back(),
                last_written_pts_ns: last_written,
            })
            .unwrap();
        for s in live {
            tx.send(s).unwrap();
        }
        let (pump_ended, stats, media_ms) =
            match tokio::time::timeout(Duration::from_millis(1500), &mut pump).await {
                Ok(stats) => (true, stats.unwrap(), media_written.load(Ordering::Acquire)),
                Err(_) => {
                    let media_ms = media_written.load(Ordering::Acquire);
                    let _ = stop_tx.send(());
                    (false, pump.await.unwrap(), media_ms)
                }
            };
        finish(&pipeline, &appsrc);
        let bytes = std::fs::read(&path).unwrap();
        Recorded {
            path,
            bytes,
            pump_ended,
            ended_on_epoch_change: epoch_ended.load(Ordering::Acquire),
            stats,
            pushed: pushed.load(Ordering::Relaxed),
            media_ms,
            _dir: dir,
        }
    }

    /// One stsd entry, `moof` right after `moov`, decodes from offset 0.
    fn assert_one_clean_timeline(clip: &Recorded, what: &str) {
        assert_eq!(stsd_entries(&clip.bytes), 1, "{what}: stsd entries");
        assert_eq!(
            box_after_moov(&clip.bytes).as_ref(),
            Some(b"moof"),
            "{what}: box after moov"
        );
        assert!(decodes(&clip.path), "{what}: decodes from offset 0");
    }

    /// #376: the camera re-sends its SPS (15 -> 20 fps, then Main -> High)
    /// while a clip is open. The ingester begins an epoch before that AU, so
    /// the open clip stops at it and asks to rotate, and the next clip, cut
    /// from the ring, starts on the new SPS. Neither file carries a second
    /// sample entry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_clip_open_across_an_sps_change_ends_at_it_and_the_next_starts_on_the_new_sps() {
        if !has_elements(&["x264enc", "avdec_h264", "mp4mux"]) {
            eprintln!("skipping: x264enc/avdec_h264/mp4mux not available");
            return;
        }
        for (change, (fps_a, profile_a), (fps_b, profile_b)) in [
            ("frame rate", (15, "main"), (20, "main")),
            ("profile", (20, "main"), (20, "high")),
        ] {
            let a = encode(fps_a, profile_a, 3 * fps_a, Duration::ZERO);
            let b = encode(fps_b, profile_b, 3 * fps_b, Duration::from_secs(3));
            let mut ring = NalRingBuffer::new(Duration::from_secs(5));
            let gop = fps_a as usize;
            for s in &a[..gop] {
                ring.push(s.clone());
            }
            let snapshot = ring.snapshot();
            let mut live: Vec<NalSample> = a[gop..].iter().map(|s| ring.push(s.clone())).collect();
            // What the ingester does before an AU carrying a changed SPS.
            ring.begin_epoch();
            live.extend(b.iter().map(|s| ring.push(s.clone())));

            let clip = record_through_pump(snapshot, live).await;
            assert!(
                clip.pump_ended,
                "{change}: the pump must stop at the epoch change"
            );
            assert!(clip.ended_on_epoch_change, "{change}: and ask to rotate");
            assert_one_clean_timeline(&clip, &format!("{change}: clip open across it"));

            let next = ring.snapshot();
            assert!(next[0].is_keyframe && next.iter().all(|s| s.epoch == ring.epoch()));
            let next = record_through_pump(next, Vec::new()).await;
            assert!(!next.ended_on_epoch_change);
            assert_one_clean_timeline(&next, &format!("{change}: clip opened after it"));
        }
    }

    /// PR #379 review: the camera goes A (SPS id 0, 15 fps) -> B (SPS id 1,
    /// 20 fps) -> back to A. Each rotated clip has a fresh muxer that knows
    /// only its own epoch's SPS, so the return to A must rotate as well.
    /// Epochs are decided by a real `ParamSetCache` and the ring, the way
    /// the ingester's `push_tap_sample` decides them (mirrored here: it is
    /// private to `preroll_ingester`; PTS never step back in this stream).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_return_to_an_earlier_sps_rotates_again_and_every_clip_has_one_sample_entry() {
        if !has_elements(&["x264enc", "avdec_h264", "mp4mux"]) {
            eprintln!("skipping: x264enc/avdec_h264/mp4mux not available");
            return;
        }
        let a = encode_with_sps_id(15, "main", 30, Duration::ZERO, 0);
        let b = encode_with_sps_id(20, "main", 40, Duration::from_secs(2), 1);
        let a_again = encode_with_sps_id(15, "main", 30, Duration::from_secs(4), 0);
        let mut cache = crate::param_sets::ParamSetCache::new(false);
        let mut ring = NalRingBuffer::new(Duration::from_secs(5));
        let stamped: Vec<NalSample> = a
            .iter()
            .chain(&b)
            .chain(&a_again)
            .map(|s| {
                let data = cache
                    .process(&s.data)
                    .map_or_else(|| s.data.clone(), bytes::Bytes::from);
                // A changed SPS begins the epoch before its AU is pushed.
                if cache.sps_changed() {
                    ring.begin_epoch();
                }
                ring.push(NalSample { data, ..s.clone() })
            })
            .collect();

        // Each epoch is recorded by its own clip, as the supervisor rotates:
        // cut from the ring at the epoch's head (its first GOP), the rest
        // arriving live until the pump stops at the next epoch.
        let mut clips = 0;
        let mut start = 0;
        while start < stamped.len() {
            let epoch = stamped[start].epoch;
            let end = stamped[start..]
                .iter()
                .position(|s| s.epoch != epoch)
                .map_or(stamped.len(), |p| start + p);
            let gop = stamped[start + 1..end]
                .iter()
                .position(|s| s.is_keyframe)
                .map_or(end, |p| start + 1 + p);
            let clip =
                record_through_pump(stamped[start..gop].to_vec(), stamped[gop..].to_vec()).await;
            clips += 1;
            assert_one_clean_timeline(&clip, &format!("clip {clips}"));
            let last = end == stamped.len();
            assert_eq!(
                clip.ended_on_epoch_change, !last,
                "clip {clips}: rotates at the next transition"
            );
            start = end;
        }
        assert_eq!(clips, 3, "a rotation at both transitions");
    }

    /// #375: the camera reconnects and its PTS restart near zero. The open
    /// clip keeps nothing of the new session and asks to rotate; the next
    /// clip's media duration is what it holds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_clip_open_across_a_pts_reset_ends_at_it_and_the_next_is_timed_by_its_content() {
        if !has_elements(&["x264enc", "avdec_h264", "mp4mux"]) {
            eprintln!("skipping: x264enc/avdec_h264/mp4mux not available");
            return;
        }
        let a = encode(20, "main", 60, Duration::from_secs(1000));
        let b = encode(20, "main", 100, Duration::from_millis(500));
        let mut ring = NalRingBuffer::new(Duration::from_secs(5));
        for s in &a[..20] {
            ring.push(s.clone());
        }
        let snapshot = ring.snapshot();
        // The ring begins the new epoch itself when PTS step back.
        let live: Vec<NalSample> = a[20..]
            .iter()
            .chain(&b)
            .map(|s| ring.push(s.clone()))
            .collect();

        let clip = record_through_pump(snapshot, live).await;
        assert!(clip.pump_ended, "the pump must stop at the epoch change");
        assert!(
            clip.ended_on_epoch_change,
            "and ask the supervisor to rotate"
        );
        assert_one_clean_timeline(&clip, "clip open across the reset");
        let ms = media_duration_ms(clip.stats.last_written_pts_ns);
        assert!((ms - 3000).abs() <= 50, "old session only: {ms} ms");

        let next = ring.snapshot();
        assert_eq!(next.len(), 100, "the ring holds the new session");
        let next = record_through_pump(next, Vec::new()).await;
        assert_one_clean_timeline(&next, "clip opened after the reset");
        let ms = media_duration_ms(next.stats.last_written_pts_ns);
        assert!((ms - 5000).abs() <= 50, "new session's 100 frames: {ms} ms");
    }

    /// Samples the file's fragments carry: the sum of every `trun` count.
    fn fragment_samples(bytes: &[u8]) -> u32 {
        let children = |off: usize, size: usize, kind: &'static [u8; 4]| {
            top_level_boxes(&bytes[off + 8..off + size])
                .into_iter()
                .filter(move |b| &b.0 == kind)
                .map(move |(_, o, s)| (off + 8 + o, s))
        };
        top_level_boxes(bytes)
            .into_iter()
            .filter(|b| &b.0 == b"moof")
            .flat_map(|(_, off, size)| children(off, size, b"traf"))
            .flat_map(|(off, size)| children(off, size, b"trun"))
            .map(|(off, _)| u32::from_be_bytes(bytes[off + 12..off + 16].try_into().unwrap()))
            .sum()
    }

    /// #375: right after an epoch change the ring is empty until the new
    /// epoch's first keyframe, but the broadcast already carries its delta
    /// frames, so a clip rotated in then opens on an empty snapshot. The
    /// pump drops those deltas and rebases the clip on the keyframe: the
    /// clip starts decodable and its duration is its content, not the
    /// epoch's raw PTS (here ~3600 s).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_empty_preroll_clip_starts_on_the_first_keyframe_and_is_timed_from_it() {
        if !has_elements(&["x264enc", "avdec_h264", "mp4mux"]) {
            eprintln!("skipping: x264enc/avdec_h264/mp4mux not available");
            return;
        }
        // Keyframes at frames 0, 20 and 40; the broadcast starts at frame 5.
        let a = encode(20, "main", 60, Duration::from_secs(3600));
        let mut ring = NalRingBuffer::new(Duration::from_secs(5));
        let live: Vec<NalSample> = a[5..].iter().map(|s| ring.push(s.clone())).collect();
        assert!(!live[0].is_keyframe && live[15].is_keyframe);

        let clip = record_through_pump(Vec::new(), live).await;
        assert!(!clip.ended_on_epoch_change);
        assert_one_clean_timeline(&clip, "empty pre-roll clip");
        assert_eq!(clip.pushed, 40, "the pump pushes no leading delta");
        assert_eq!(
            fragment_samples(&clip.bytes),
            40,
            "the keyframe and what follows it, no leading delta"
        );
        assert_eq!(clip.stats.dropped, 0, "leading deltas are not lag");
        let ms = media_duration_ms(clip.stats.last_written_pts_ns);
        assert!((ms - 2000).abs() <= 50, "40 frames at 20 fps: {ms} ms");
        // SPEC-089: what the minimum-duration hold reads while the clip records.
        assert_eq!(
            clip.media_ms, ms as u64,
            "live media readable before the close"
        );
    }

    /// #375: an empty-snapshot clip takes its epoch from its first keyframe.
    /// A delta of the previous epoch still on the broadcast must not set it:
    /// the pump drops that delta, so the clip would end at the keyframe
    /// having pushed nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_empty_preroll_clip_takes_its_epoch_from_its_first_keyframe() {
        if !has_elements(&["x264enc", "avdec_h264", "mp4mux"]) {
            eprintln!("skipping: x264enc/avdec_h264/mp4mux not available");
            return;
        }
        let old = encode(20, "main", 20, Duration::ZERO);
        let new = encode(20, "main", 40, Duration::from_secs(1));
        assert!(!old[5].is_keyframe && new[0].is_keyframe);
        let live: Vec<NalSample> = std::iter::once(NalSample {
            epoch: 0,
            ..old[5].clone()
        })
        .chain(new.iter().map(|s| NalSample {
            epoch: 1,
            ..s.clone()
        }))
        .collect();

        let clip = record_through_pump(Vec::new(), live).await;
        assert!(
            !clip.ended_on_epoch_change && !clip.pump_ended,
            "the stale delta does not end the clip"
        );
        assert_eq!(clip.pushed, 40, "the new epoch's frames are recorded");
        assert_one_clean_timeline(&clip, "empty pre-roll clip after a stale delta");
    }

    /// #375: an alert clip armed right after an epoch change has an empty
    /// pre-roll while the broadcast carries the new epoch's deltas, possibly
    /// behind a delta of the old one. Its window starts on the first keyframe
    /// and takes that keyframe's epoch, as an empty-snapshot clip does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_empty_preroll_alert_clip_starts_on_the_first_keyframe() {
        if !has_elements(&["x264enc", "avdec_h264", "mp4mux"]) {
            eprintln!("skipping: x264enc/avdec_h264/mp4mux not available");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        // Keyframes at frames 0, 20 and 40; the broadcast starts at frame 5.
        let a = encode(20, "main", 60, Duration::from_secs(3600));
        assert!(!a[5].is_keyframe && a[20].is_keyframe);
        let stale = NalSample {
            epoch: 0,
            ..encode(20, "main", 10, Duration::ZERO)[5].clone()
        };
        for (n, (what, lead)) in [
            ("leading deltas", None),
            ("a stale delta first", Some(stale)),
        ]
        .into_iter()
        .enumerate()
        {
            let (tx, live_rx) = broadcast::channel(1024);
            for s in lead.into_iter().chain(a[5..].iter().map(|s| NalSample {
                epoch: 1,
                ..s.clone()
            })) {
                tx.send(s).unwrap();
            }
            let window_start = Utc::now() - chrono::Duration::seconds(10 * n as i64);
            let alert_clip_id = store
                .insert_alert_clip(&NewAlertClip {
                    camera_id: 1,
                    started_at: window_start,
                    path: alert_clip_rel_path(1, window_start)
                        .to_string_lossy()
                        .into_owned(),
                })
                .await
                .unwrap();
            let slot = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
            run_alert_clip_builder(
                store.clone(),
                dir.path().to_path_buf(),
                Arc::new(PlMutex::new(HashMap::new())),
                AlertClipsConfig::default(),
                1,
                CodecKind::H264,
                alert_clip_id,
                window_start,
                Vec::new(),
                live_rx,
                None,
                Arc::new(AtomicI64::new(Utc::now().timestamp_millis() + 3000)),
                None,
                slot,
                RecordingHealthRegistry::default().begin(1, RecordingKind::Alert),
            )
            .await;
            let row = store.get_alert_clip(alert_clip_id).await.unwrap().unwrap();
            assert_eq!(row.state, "ready", "{what}");
            // First to last frame from the keyframe on: 39 / 20 s.
            assert!(
                (row.duration_ms - 1950).abs() <= 70,
                "{what}: the keyframe and what follows it: {} ms",
                row.duration_ms
            );
        }
    }

    /// The alert-clip post window stops at the first sample of another
    /// epoch: the clip ends early rather than splicing the new SPS's frames
    /// onto its pre-roll.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_alert_clip_ends_its_post_window_at_an_epoch_change() {
        if !has_elements(&["x264enc", "avdec_h264", "mp4mux"]) {
            eprintln!("skipping: x264enc/avdec_h264/mp4mux not available");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let a = encode(15, "main", 60, Duration::ZERO);
        let b = encode(20, "main", 40, Duration::from_secs(4));
        let mut ring = NalRingBuffer::new(Duration::from_secs(5));
        for s in &a[..15] {
            ring.push(s.clone());
        }
        let pre = ring.snapshot();
        let (tx, live_rx) = broadcast::channel(1024);
        for s in &a[15..] {
            tx.send(ring.push(s.clone())).unwrap();
        }
        ring.begin_epoch();
        for s in &b {
            tx.send(ring.push(s.clone())).unwrap();
        }
        let window_start = Utc::now();
        let alert_clip_id = store
            .insert_alert_clip(&NewAlertClip {
                camera_id: 1,
                started_at: window_start,
                path: alert_clip_rel_path(1, window_start)
                    .to_string_lossy()
                    .into_owned(),
            })
            .await
            .unwrap();
        let slot = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        let health = RecordingHealthRegistry::default();
        health
            .begin(1, RecordingKind::Alert)
            .fail("previous build failed");
        run_alert_clip_builder(
            store.clone(),
            dir.path().to_path_buf(),
            Arc::new(PlMutex::new(HashMap::new())),
            AlertClipsConfig::default(),
            1,
            CodecKind::H264,
            alert_clip_id,
            window_start,
            pre,
            live_rx,
            None,
            Arc::new(AtomicI64::new(Utc::now().timestamp_millis() + 3000)),
            None,
            slot,
            health.begin(1, RecordingKind::Alert),
        )
        .await;
        assert!(
            health.degradations().is_empty(),
            "successful real encoding recovers health"
        );
        let row = store.get_alert_clip(alert_clip_id).await.unwrap().unwrap();
        assert_eq!(row.state, "ready");
        // First to last frame of the 15 fps segment: 59 / 15 s.
        assert!(
            (row.duration_ms - 3933).abs() <= 70,
            "the 15 fps segment only: {} ms",
            row.duration_ms
        );
    }

    /// The close-time check over the head of a real fragmented clip: as
    /// written, with its `moov` grown by one sample entry (166 B) over the
    /// start of the first `moof` (the #376 shape), and cut right after `moov`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_layout_check_wants_moof_right_after_moov() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let good = record_through_pump(encode(15, "main", 30, Duration::ZERO), Vec::new())
            .await
            .bytes;
        assert_eq!(clip_layout_fault(&good), None);

        let (_, moov_off, moov_size) = top_level_boxes(&good)[1];
        let moov_end = moov_off + moov_size;
        let mut grown = good[..moov_end].to_vec();
        grown[moov_off..moov_off + 4].copy_from_slice(&(moov_size as u32 + 166).to_be_bytes());
        grown.extend([0u8; 166]);
        grown.extend(&good[moov_end + 166..]);
        assert_eq!(
            clip_layout_fault(&grown),
            Some("box after moov is not moof")
        );

        assert_eq!(
            clip_layout_fault(&good[..moov_end]),
            Some("nothing readable after moov")
        );
    }

    /// A store with cameras 1, 2 and 3.
    async fn store_with_camera(dir: &Path) -> Arc<Store> {
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!("sqlite:{}?mode=rwc", dir.join("nexus.db").display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
            })
            .await
            .unwrap(),
        );
        for id in 1..=3 {
            store
                .upsert_camera(&CameraConfig {
                    id,
                    name: "front".into(),
                    ingest: nexus_config::CameraIngest {
                        url: url::Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                        analysis_url: None,
                        enabled: true,
                        max_fps: 0,
                        codec: None,
                    },
                    detector: nexus_config::CameraDetector::default(),
                    behavior: nexus_config::CameraBehavior::default(),
                    onvif: Default::default(),
                    talk_down: Default::default(),
                    zones: vec![],
                })
                .await
                .unwrap();
        }
        store
    }

    /// Register a clip of `camera_id` holding four seconds of media, the way
    /// `open` leaves one, with `pump_handle` as its live pump. Returns its
    /// handle, in-flight path and writer.
    async fn register_clip(
        rec: &GstClipRecorder,
        store: &Store,
        clips_dir: &Path,
        camera_id: CameraId,
        started_at: DateTime<Utc>,
        pump_handle: Option<tokio::task::JoinHandle<PumpStats>>,
    ) -> (ClipHandle, PathBuf, gst::Pipeline) {
        let samples = encode(15, "main", 60, Duration::ZERO);
        register_samples(
            rec,
            store,
            clips_dir,
            camera_id,
            started_at,
            pump_handle,
            &samples,
        )
        .await
    }

    /// [`register_clip`] holding `samples`.
    async fn register_samples(
        rec: &GstClipRecorder,
        store: &Store,
        clips_dir: &Path,
        camera_id: CameraId,
        started_at: DateTime<Utc>,
        pump_handle: Option<tokio::task::JoinHandle<PumpStats>>,
        samples: &[NalSample],
    ) -> (ClipHandle, PathBuf, gst::Pipeline) {
        let path = crate::recorder::inflight_clip_path(clips_dir, camera_id, started_at);
        fs::create_dir_all(path.parent().unwrap()).await.unwrap();
        let (clip_id, ownership) = store
            .open_owned_clip(&NewClip {
                camera_id,
                started_at,
                hot_path: crate::recorder::clip_rel_path(clips_dir, &path),
                codec: "h264".into(),
                container: CONTAINER.into(),
                hot_handle: "local".into(),
                frame_width: 320,
                frame_height: 240,
            })
            .await
            .unwrap();
        let (pipeline, appsrc) = GstClipRecorder::build_pipeline(&path, CodecKind::H264).unwrap();
        pipeline.set_state(gst::State::Playing).unwrap();
        let mut last = None;
        for s in samples {
            last = Some(
                push_sample(&appsrc, s, Duration::ZERO, last, FALLBACK_FRAME_INTERVAL_NS).unwrap(),
            );
        }
        let writer = pipeline.clone();
        rec.open.lock().await.insert(
            clip_id,
            OpenState {
                ownership,
                health: rec.recording_health.begin(camera_id, RecordingKind::Motion),
                camera_id,
                started_at,
                path: path.clone(),
                effective_dir: clips_dir.to_path_buf(),
                hot_handle: "local".into(),
                codec: CodecKind::H264,
                pipeline,
                appsrc,
                pump_stop: None,
                pump_handle,
                preroll_last_written_pts_ns: last,
            },
        );
        (ClipHandle { clip_id, camera_id }, path, writer)
    }

    /// Whether `clip_id`'s row is closed and its final file decodes.
    async fn finalized_playable(store: &Store, clips_dir: &Path, clip_id: ClipId) -> bool {
        let row = store.get_clip(clip_id).await.unwrap().unwrap();
        row.ended_at.is_some() && row.hot_path.is_some_and(|p| decodes(&clips_dir.join(p)))
    }

    /// Wait up to 10 s for `clip_id`'s row to be closed.
    async fn wait_until_closed(store: &Store, clip_id: ClipId) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while store
            .get_clip(clip_id)
            .await
            .unwrap()
            .unwrap()
            .ended_at
            .is_none()
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "clip {clip_id} never closed"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Start closing `handle` from a caller that is then aborted, not joined,
    /// as `main` aborts supervisors, once the close took the clip.
    async fn close_then_abort_caller(rec: &Arc<GstClipRecorder>, handle: ClipHandle) {
        let closer = tokio::spawn({
            let rec = rec.clone();
            async move {
                rec.close(
                    handle,
                    ClipFinal {
                        ended_at: Utc::now(),
                    },
                )
                .await
            }
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while rec.open.lock().await.contains_key(&handle.clip_id) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "close never took the clip"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        closer.abort();
    }

    /// SPEC-088 Z-4: `main` gives shutdown 15 s. A close stalled on its
    /// writer (here its pump, which never stops) must not hold back another
    /// camera's clip: that one is finalized while the stalled close runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_close_does_not_hold_back_another_cameras_clip_at_shutdown() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec =
            Arc::new(GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap());
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (stalled, _, stalled_writer) = register_clip(
            &rec,
            &store,
            &clips_dir,
            1,
            started_at,
            Some(tokio::spawn(std::future::pending::<PumpStats>())),
        )
        .await;
        let (healthy, _, _) = register_clip(&rec, &store, &clips_dir, 2, started_at, None).await;
        close_then_abort_caller(&rec, stalled).await;

        let shutdown = tokio::spawn({
            let rec = rec.clone();
            async move { rec.shutdown().await }
        });
        wait_until_closed(&store, healthy.clip_id).await;
        assert_eq!(
            stalled_writer.current_state(),
            gst::State::Playing,
            "camera 2's clip waited for camera 1's stalled close"
        );
        shutdown.await.unwrap();

        assert_eq!(stalled_writer.current_state(), gst::State::Null);
        assert!(finalized_playable(&store, &clips_dir, healthy.clip_id).await);
        assert!(finalized_playable(&store, &clips_dir, stalled.clip_id).await);
    }

    /// SPEC-088 Z-4: shutdown reads `idle` before its snapshot. An aborted
    /// supervisor's close registered after that read can take the last clip
    /// out of `open` before the snapshot; the snapshot is then empty while
    /// that close still owns the writer, and shutdown must wait for it.
    #[tokio::test(flavor = "current_thread")]
    async fn shutdown_waits_for_a_close_that_took_its_clip_after_the_idle_read() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec =
            Arc::new(GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap());
        // The late close waits at its pump until the test lets it finish.
        let (finish, pump_gate) = oneshot::channel::<()>();
        let pump = tokio::spawn(async move {
            let _ = pump_gate.await;
            PumpStats::default()
        });
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (clip, _, writer) =
            register_clip(&rec, &store, &clips_dir, 1, started_at, Some(pump)).await;

        // With this poll's coop budget spent, shutdown's map lock yields
        // without queueing: shutdown stops after reading `idle`, before its
        // snapshot.
        let mut shutdown = std::pin::pin!(rec.shutdown());
        let begun = std::future::poll_fn(|cx| {
            for _ in 0..1024 {
                let spend = std::pin::pin!(tokio::task::consume_budget());
                if std::future::Future::poll(spend, cx).is_pending() {
                    break;
                }
            }
            std::task::Poll::Ready(std::future::Future::poll(shutdown.as_mut(), cx))
        })
        .await;
        assert!(begun.is_pending() && *rec.shutting_down.lock());
        assert!(
            rec.in_flight.is_closed() && rec.open.lock().await.contains_key(&clip.clip_id),
            "shutdown took its snapshot before the late close began"
        );

        close_then_abort_caller(&rec, clip).await;
        let returned = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(shutdown.as_mut(), cx))
        })
        .await
        .is_ready();
        let _ = finish.send(());
        assert!(
            !returned,
            "shutdown returned while the late close still owned the writer"
        );
        tokio::time::timeout(Duration::from_secs(10), shutdown)
            .await
            .expect("shutdown returns");

        assert_eq!(writer.current_state(), gst::State::Null);
        assert!(finalized_playable(&store, &clips_dir, clip.clip_id).await);
    }

    /// SPEC-089 Task 3: the recording controller drives the real recorder
    /// over an encoded pre-roll. Its open reports that pre-roll as media
    /// while it records, a resize rotates the file and the stop finalizes
    /// the last one; every finalized MP4 decodes from offset 0 and hashes to
    /// its row, and nothing is registered or in flight once the recorder
    /// has shut down.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_recording_controller_finalizes_every_clip_playable() {
        use crate::recording_activity::AnalysisOutcome;
        use crate::recording_controller::{
            ControllerConfig, EpochChange, EvidenceProducer, Motion, RecordingCommand,
            COMMAND_TIMEOUT,
        };
        use sha2::{Digest, Sha256};
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let ing = PreRollIngester::new(1, "rtsp://127.0.0.1:1/main", 10, CodecKind::H264).unwrap();
        ing.shutdown();
        for sample in encode(15, "main", 60, Duration::ZERO) {
            ing.push_preroll_for_test(sample);
        }
        let rec = Arc::new(
            GstClipRecorder::new(store.clone(), &clips_dir, HashMap::from([(1, ing)])).unwrap(),
        );
        let (stop, stop_rx) = watch::channel(false);
        let (control, _guard) = crate::recording_controller::spawn(
            ControllerConfig {
                camera_id: 1,
                generation: 1,
                policy: None,
                policy_revision: String::new(),
                tracker: "bytetrack".into(),
                post_roll_secs: 10,
                pre_roll_secs: 10,
                max_clip_bytes: 0,
                record_motion_clip_on_alert: false,
                frame_width: 320,
                frame_height: 240,
            },
            rec.clone(),
            store.clone(),
            Arc::new(crate::stats::FrameStatsRegistry::new()),
            stop_rx,
        );
        let mut evidence = EvidenceProducer::new(1, None);
        let (t0, w0) = (std::time::Instant::now(), Utc::now());
        let mut frame = |secs: u64, born: bool| {
            evidence.analysed(
                t0 + Duration::from_secs(secs),
                w0 + chrono::Duration::seconds(secs as i64),
                AnalysisOutcome::Success,
                Default::default(),
                Some(Motion {
                    live: true,
                    born,
                    ..Motion::default()
                }),
            )
        };
        let first = control
            .request(RecordingCommand::Evidence(frame(0, true)), COMMAND_TIMEOUT)
            .await
            .unwrap()
            .clip
            .expect("a born track opens a clip");
        let media = rec.inflight_media_ms(first).unwrap();
        assert!(media >= 3_000, "four seconds of pre-roll: {media} ms");
        let resized = EpochChange {
            captured_at: w0 + chrono::Duration::seconds(5),
            frame_width: 320,
            frame_height: 240,
        };
        let rotated = control
            .request(
                RecordingCommand::StreamEpochChanged(resized),
                COMMAND_TIMEOUT,
            )
            .await
            .unwrap();
        assert!(rotated.clip.is_none());
        let second = control
            .request(RecordingCommand::Evidence(frame(6, false)), COMMAND_TIMEOUT)
            .await
            .unwrap()
            .clip
            .expect("the live track reopens after the rotation");
        assert_ne!(first.clip_id, second.clip_id);
        let stopped = control
            .request(RecordingCommand::Stop, COMMAND_TIMEOUT)
            .await
            .unwrap();
        assert!(stopped.clip.is_none());
        tokio::time::timeout(Duration::from_secs(10), stop.closed())
            .await
            .expect("the controller ends once it finalized");
        rec.shutdown().await;

        assert!(rec.open.lock().await.is_empty(), "a clip left registered");
        for clip in [first, second] {
            assert!(finalized_playable(&store, &clips_dir, clip.clip_id).await);
            let row = store.get_clip(clip.clip_id).await.unwrap().unwrap();
            let bytes = std::fs::read(clips_dir.join(row.hot_path.unwrap())).unwrap();
            let hash = format!("{:x}", Sha256::digest(&bytes));
            assert_eq!(
                row.sha256.as_deref(),
                Some(hash.as_str()),
                "clip {}",
                clip.clip_id
            );
        }
        let day = clips_dir.join("1").join(w0.format("%Y-%m-%d").to_string());
        let in_flight: Vec<_> = std::fs::read_dir(&day)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".partial.mp4"))
            .collect();
        assert!(in_flight.is_empty(), "in-flight files left: {in_flight:?}");
    }

    /// SPEC-088 Z-4: an open cancelled after its writer started, with four
    /// seconds of pre-roll in the ring, keeps that footage: its clip is
    /// closed, finalized and plays back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_open_cancelled_after_its_writer_started_keeps_its_preroll_playable() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let ing = PreRollIngester::new(1, "rtsp://127.0.0.1:1/main", 10, CodecKind::H264).unwrap();
        ing.shutdown();
        for sample in encode(15, "main", 60, Duration::ZERO) {
            ing.push_preroll_for_test(sample);
        }
        let rec = Arc::new(
            GstClipRecorder::new(store.clone(), &clips_dir, HashMap::from([(1, ing)])).unwrap(),
        );
        let started_at = Utc::now();
        // Holding the open map parks `open` at its last await, after the
        // pre-roll was pushed and the row was inserted.
        let held = rec.open.lock().await;
        let opener = tokio::spawn({
            let rec = rec.clone();
            async move {
                rec.open(OpenClip {
                    camera_id: 1,
                    started_at,
                    frame_width: 320,
                    frame_height: 240,
                })
                .await
            }
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while store.get_clip(1).await.unwrap().is_none() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "open never inserted its row"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        opener.abort();
        assert!(opener.await.unwrap_err().is_cancelled());
        drop(held);
        rec.shutdown().await;

        assert!(rec.open.lock().await.is_empty(), "clip left registered");
        assert!(
            store.get_clip(1).await.unwrap().is_some(),
            "the cancelled open discarded its pre-roll"
        );
        assert!(
            !rec.clip_path(1, started_at).exists(),
            "the in-flight file was left behind"
        );
        assert!(finalized_playable(&store, &clips_dir, 1).await);
    }

    /// SPEC-088 Z-4: a supervisor aborted while it held an open clip (wedged
    /// in a store write past the reconciler's stop deadline) never closes it.
    /// Before the camera's ingester goes and a replacement opens, the
    /// reconciler drains the camera: its clip is finalized once (row ended,
    /// file renamed, playable) and no longer recording, while another
    /// camera's clip stays open.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn draining_a_camera_finalizes_the_clip_its_aborted_supervisor_held() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let ing = PreRollIngester::new(1, "rtsp://127.0.0.1:1/main", 10, CodecKind::H264).unwrap();
        ing.shutdown();
        for sample in encode(15, "main", 60, Duration::ZERO) {
            ing.push_preroll_for_test(sample);
        }
        let rec = Arc::new(
            GstClipRecorder::new(store.clone(), &clips_dir, HashMap::from([(1, ing)])).unwrap(),
        );
        let started_at = Utc::now();
        let held = rec
            .open(OpenClip {
                camera_id: 1,
                started_at,
                frame_width: 320,
                frame_height: 240,
            })
            .await
            .expect("the supervisor took its clip");
        let (other, _, _) = register_clip(&rec, &store, &clips_dir, 2, started_at, None).await;

        tokio::time::timeout(Duration::from_secs(15), rec.drain_camera(1))
            .await
            .expect("the drain returns")
            .expect("the drain succeeds");

        let open = rec.open.lock().await.keys().copied().collect::<Vec<_>>();
        assert_eq!(open, [other.clip_id], "only camera 1's clip is drained");
        assert!(
            finalized_playable(&store, &clips_dir, held.clip_id).await,
            "the held clip was not finalized playable"
        );
        assert!(
            !rec.clip_path(1, started_at).exists(),
            "the in-flight file was left behind"
        );
        let late = rec
            .close(
                held,
                ClipFinal {
                    ended_at: Utc::now(),
                },
            )
            .await;
        assert!(
            matches!(late, Err(RecorderError::UnknownClip(_))),
            "the clip was closed twice: {late:?}"
        );
        rec.shutdown().await;
    }

    /// SPEC-088 Z-4: the supervisor is aborted at the stop deadline while its
    /// open, writer already started, waits on the store to insert the row.
    /// Nothing is registered yet, but that open is the camera's recorder
    /// work: the drain must wait for it and for its clip to be finalized.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn draining_a_camera_waits_for_an_open_yet_to_register_its_clip() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let ing = PreRollIngester::new(1, "rtsp://127.0.0.1:1/main", 10, CodecKind::H264).unwrap();
        ing.shutdown();
        for sample in encode(15, "main", 60, Duration::ZERO) {
            ing.push_preroll_for_test(sample);
        }
        let rec = Arc::new(
            GstClipRecorder::new(store.clone(), &clips_dir, HashMap::from([(1, ing)])).unwrap(),
        );
        // Every pooled connection taken: the open's row insert waits.
        let mut held = Vec::new();
        for _ in 0..store.pool().options().get_max_connections() {
            held.push(store.pool().acquire().await.unwrap());
        }
        let started_at = Utc::now();
        let opener = tokio::spawn({
            let rec = rec.clone();
            async move {
                rec.open(OpenClip {
                    camera_id: 1,
                    started_at,
                    frame_width: 320,
                    frame_height: 240,
                })
                .await
            }
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !rec.clip_path(1, started_at).exists() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "open never started its writer"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        opener.abort();
        assert!(opener.await.unwrap_err().is_cancelled());

        let drain = tokio::spawn({
            let rec = rec.clone();
            async move { rec.drain_camera(1).await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let returned_early = drain.is_finished();
        let registered_early = !rec.open.lock().await.is_empty();
        drop(held);
        let drained = tokio::time::timeout(Duration::from_secs(15), drain)
            .await
            .expect("the drain returns")
            .unwrap();

        assert!(
            !registered_early,
            "precondition: the open had not registered"
        );
        assert!(
            !returned_early,
            "the drain returned while the open still owned its writer"
        );
        assert!(drained.is_ok(), "{drained:?}");
        assert!(rec.open.lock().await.is_empty(), "clip left registered");
        assert!(
            finalized_playable(&store, &clips_dir, 1).await,
            "the open's clip was not finalized before the drain returned"
        );
        assert!(
            !rec.clip_path(1, started_at).exists(),
            "the in-flight file was left behind"
        );
    }

    /// SPEC-088 Z-4: the supervisor is aborted while its close, which already
    /// took the clip out of `open`, waits on its writer. The drain must not
    /// return before that close has finalized the clip.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn draining_a_camera_waits_for_a_close_that_took_its_clip() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec =
            Arc::new(GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap());
        // The close waits at its pump until the test lets it finish.
        let (finish, pump_gate) = oneshot::channel::<()>();
        let pump = tokio::spawn(async move {
            let _ = pump_gate.await;
            PumpStats::default()
        });
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (clip, _, writer) =
            register_clip(&rec, &store, &clips_dir, 1, started_at, Some(pump)).await;
        close_then_abort_caller(&rec, clip).await;

        let drain = tokio::spawn({
            let rec = rec.clone();
            async move { rec.drain_camera(1).await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let returned_early = drain.is_finished();
        let _ = finish.send(());
        let drained = tokio::time::timeout(Duration::from_secs(15), drain)
            .await
            .expect("the drain returns")
            .unwrap();

        assert!(
            !returned_early,
            "the drain returned while the close still owned the writer"
        );
        assert!(drained.is_ok(), "{drained:?}");
        assert_eq!(writer.current_state(), gst::State::Null);
        assert!(finalized_playable(&store, &clips_dir, clip.clip_id).await);
    }

    /// SPEC-088 Z-4: a clip the drain could not finalize (here the store
    /// rejects its row) is reported, so the engine does not
    /// count the camera as drained; its writer is stopped all the same.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn draining_a_camera_reports_a_clip_it_could_not_finalize() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (_, _, writer) = register_clip(&rec, &store, &clips_dir, 1, started_at, None).await;
        fail_clip_writes(&store).await;

        let drained = tokio::time::timeout(Duration::from_secs(15), rec.drain_camera(1))
            .await
            .expect("the drain returns");

        assert!(
            matches!(drained, Err(RecorderError::Store(_))),
            "the failed finalization was not reported: {drained:?}"
        );
        assert_eq!(writer.current_state(), gst::State::Null);
        assert!(rec.open.lock().await.is_empty(), "clip left registered");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ownership_survives_cancelled_close_and_failed_finalization() {
        assert!(has_elements(&["x264enc", "mp4mux", "avdec_h264"]));
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec =
            Arc::new(GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap());
        let (release, wait) = oneshot::channel();
        let pump = tokio::spawn(async move {
            let _ = wait.await;
            PumpStats {
                last_written_pts_ns: Some(4_000_000_000),
                ..Default::default()
            }
        });
        let started_at = Utc::now() - chrono::Duration::hours(1);
        let (clip, _, _) = register_clip(&rec, &store, &clips_dir, 1, started_at, Some(pump)).await;
        assert!(
            store
                .clip_operation_lock(clip.clip_id)
                .try_write_owned()
                .is_err(),
            "open clip has no ownership"
        );
        fail_clip_writes(&store).await;
        close_then_abort_caller(&rec, clip).await;
        assert!(
            store
                .clip_operation_lock(clip.clip_id)
                .try_write_owned()
                .is_err(),
            "cancelled close released ownership while EOS is pending"
        );
        let _ = release.send(());
        tokio::time::timeout(Duration::from_secs(10), async {
            while !rec.unfinalized.lock().contains_key(&clip.clip_id) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        for _ in 0..4 {
            let _ = rec.drain_camera(1).await;
        }
        assert!(
            store
                .clip_operation_lock(clip.clip_id)
                .try_write_owned()
                .is_err(),
            "released camera's pending retry lost ownership"
        );
        restore_clip_writes(&store).await;
        let step = rec.unfinalized.lock()[&clip.clip_id].step.clone();
        assert!(retry_finalize(&store, &rec.unfinalized, clip.clip_id, 1, &step).await);
        assert!(finalized_playable(&store, &clips_dir, clip.clip_id).await);
        assert!(store
            .clip_operation_lock(clip.clip_id)
            .try_write_owned()
            .is_ok());
        rec.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ownership_failed_discard_survives_camera_drain_until_retry() {
        assert!(has_elements(&["x264enc", "mp4mux"]));
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::hours(1);
        let (clip, path, _) =
            register_samples(&rec, &store, &clips_dir, 1, started_at, None, &[]).await;
        fs::write(crate::stills::stills_path(&path), b"stills")
            .await
            .unwrap();
        fail_clip_writes(&store).await;
        assert!(rec
            .close(
                clip,
                ClipFinal {
                    ended_at: Utc::now()
                }
            )
            .await
            .is_err());
        for _ in 0..4 {
            let _ = rec.drain_camera(1).await;
        }
        assert!(
            store
                .clip_operation_lock(clip.clip_id)
                .try_write_owned()
                .is_err(),
            "failed discard lost its owner after camera drain"
        );
        restore_clip_writes(&store).await;
        let step = rec.unfinalized.lock()[&clip.clip_id].step.clone();
        assert!(tokio::time::timeout(
            Duration::from_secs(2),
            retry_finalize(&store, &rec.unfinalized, clip.clip_id, 1, &step)
        )
        .await
        .unwrap());
        assert!(store.get_clip(clip.clip_id).await.unwrap().is_none());
        assert!(!crate::stills::stills_path(&path).exists());
        store.pool().begin_with(format!("BEGIN; CREATE TEMP TABLE check_discard (ok INTEGER CHECK(ok = 1)); INSERT INTO check_discard VALUES (COALESCE((SELECT media_unlink = 'removed' AND stills_unlink = 'removed' FROM motion_clip_deletions WHERE clip_id = {}), 0)); DROP TABLE check_discard;", clip.clip_id))
            .await.expect("actual discard outcomes must survive metadata retries").commit().await.unwrap();

        assert!(store
            .clip_operation_lock(clip.clip_id)
            .try_write_owned()
            .is_ok());
        rec.shutdown().await;
    }

    /// SPEC-088 review 9: a clip whose row could not be stamped (another
    /// writer held the store) keeps its camera stopping: the next drain
    /// retries the stamp, never the writer, and fails while the store is
    /// still held. Once a retry stamps the row the drain succeeds, the
    /// reconciler may start a replacement and nothing stays reported.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_finalization_holds_its_camera_until_a_retry_stamps_the_row() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (clip, _, writer) = register_clip(&rec, &store, &clips_dir, 1, started_at, None).await;
        // Every row write fails once SQLite's busy timeout runs out.
        let held = store.pool().begin_with("BEGIN IMMEDIATE").await.unwrap();

        let first = rec.drain_camera(1).await;
        let second = rec.drain_camera(1).await;
        held.rollback().await.unwrap();
        let third = rec.drain_camera(1).await;
        rec.remove_camera_ingester(1);

        assert!(first.is_err(), "the failed close was not reported");
        assert!(second.is_err(), "the next drain forgot the failed close");
        assert!(third.is_ok(), "a retry that stamped the row: {third:?}");
        assert_eq!(writer.current_state(), gst::State::Null);
        assert!(
            finalized_playable(&store, &clips_dir, clip.clip_id).await,
            "the retry did not stamp the row with the close's final file"
        );
        assert!(
            rec.recording_degradations().is_empty(),
            "a recovered clip is still reported: {:?}",
            rec.recording_degradations()
        );
    }

    /// SPEC-088 review 9: a clip that stays unfinalizable (the store rejects
    /// its row) holds its camera stopping for three drains, the fourth
    /// releases it so recording resumes, and recording health keeps reporting
    /// it after the reconciler removed the camera's ingester. The same holds
    /// for the reconciler's later passes, which poll a drain once and do not
    /// wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_persistent_finalization_failure_releases_its_camera_after_three_drains() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        for camera_id in [1, 2] {
            register_clip(&rec, &store, &clips_dir, camera_id, started_at, None).await;
        }
        fail_clip_writes(&store).await;

        let mut drained = Vec::new();
        for _ in 0..4 {
            drained.push(rec.drain_camera(1).await.is_ok());
        }
        let mut passes = vec![rec.drain_camera(2).await.is_ok()];
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let pass = tokio::time::timeout(Duration::ZERO, rec.drain_camera(2)).await;
            passes.push(matches!(pass, Ok(Ok(()))));
        }
        rec.remove_camera_ingester(1);
        rec.remove_camera_ingester(2);

        assert_eq!(
            drained,
            [false, false, false, true],
            "drains 1-3 must hold the camera stopping, the fourth release it"
        );
        assert_eq!(
            passes,
            [false, false, false, true],
            "unwaited passes must release the camera after three failed attempts too"
        );
        for camera_id in [1, 2] {
            assert!(
                rec.recording_degradations()
                    .iter()
                    .any(|d| d.camera_id == camera_id && d.kind == RecordingKind::Motion),
                "camera {camera_id}'s unfinalized clip vanished from recording health"
            );
        }
    }

    /// SPEC-088 review 9: the close's caller is aborted and the drain waiting
    /// for that close runs out of time before the close fails. The failure
    /// lives in the recorder, not in either future, so the next drain still
    /// reports it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_finalization_failing_after_its_drain_timed_out_reaches_the_next_drain() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec =
            Arc::new(GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap());
        // The close waits at its pump until the test lets it finish.
        let (finish, pump_gate) = oneshot::channel::<()>();
        let pump = tokio::spawn(async move {
            let _ = pump_gate.await;
            PumpStats::default()
        });
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (clip, _, _) = register_clip(&rec, &store, &clips_dir, 1, started_at, Some(pump)).await;
        fail_clip_writes(&store).await;
        close_then_abort_caller(&rec, clip).await;

        let timed_out = tokio::time::timeout(Duration::from_millis(300), rec.drain_camera(1))
            .await
            .is_err();
        let _ = finish.send(());
        let next = tokio::time::timeout(Duration::from_secs(15), rec.drain_camera(1))
            .await
            .expect("the drain returns");

        assert!(timed_out, "precondition: the first drain timed out");
        assert!(next.is_err(), "the failed close was lost: {next:?}");
    }

    /// Make every update or delete of a clip row fail at once, as a store
    /// that rejects writes does, until [`restore_clip_writes`]. This crate
    /// has no `sqlx`: a custom BEGIN statement runs the DDL in its own
    /// transaction.
    async fn fail_clip_writes(store: &Store) {
        for op in ["UPDATE", "DELETE"] {
            let ddl = format!(
                "BEGIN; CREATE TRIGGER fail_clip_{op} BEFORE {op} ON motion_clips \
                 BEGIN SELECT RAISE(ABORT, 'storage unavailable'); END;"
            );
            store
                .pool()
                .begin_with(ddl)
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
        }
    }

    async fn restore_clip_writes(store: &Store) {
        for op in ["UPDATE", "DELETE"] {
            let ddl = format!("BEGIN; DROP TRIGGER fail_clip_{op};");
            store
                .pool()
                .begin_with(ddl)
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
        }
    }

    /// Poll `done` for at most `limit`; whether it held.
    async fn wait_for(limit: Duration, done: impl Fn() -> bool) -> bool {
        let deadline = tokio::time::Instant::now() + limit;
        while !done() {
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        true
    }

    /// Register a clip of camera 1, make its row writes fail and drain the
    /// camera until the fourth drain releases it, as the reconciler's passes
    /// do, then tear the camera down as the reconciler does before starting
    /// its replacement. No drain of the camera comes after.
    async fn release_an_unfinalized_clip(
        rec: &GstClipRecorder,
        store: &Store,
        clips_dir: &Path,
    ) -> ClipHandle {
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (clip, _, _) = register_clip(rec, store, clips_dir, 1, started_at, None).await;
        fail_clip_writes(store).await;
        let mut drained = Vec::new();
        for _ in 0..4 {
            drained.push(rec.drain_camera(1).await.is_ok());
        }
        rec.remove_camera_ingester(1);
        assert_eq!(
            drained,
            [false, false, false, true],
            "precondition: the fourth drain released the camera"
        );
        clip
    }

    fn attempts(rec: &GstClipRecorder, clip: ClipHandle) -> Option<u32> {
        rec.unfinalized
            .lock()
            .get(&clip.clip_id)
            .map(|u| u.attempts)
    }

    /// SPEC-088 review 10: once its camera is released no drain retries a
    /// clip, so it retries on its own, 5 s after its close failed and then
    /// backing off. The first of those fails too; once the store recovers,
    /// the next one, not at once and not never, stamps the row with no drain
    /// called, and recording health, which reported the clip until then,
    /// clears.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_released_clip_finalizes_on_its_own_once_the_store_recovers() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let clip = release_an_unfinalized_clip(&rec, &store, &clips_dir).await;

        let retried_on_its_own =
            wait_for(Duration::from_secs(10), || attempts(&rec, clip) == Some(4)).await;
        let failed = tokio::time::Instant::now();
        let reported = rec.recording_degradations();
        restore_clip_writes(&store).await;
        let settled = wait_for(Duration::from_secs(20), || attempts(&rec, clip).is_none()).await;
        let waited = failed.elapsed();

        assert!(
            retried_on_its_own,
            "precondition: the released clip's own retry failed"
        );
        assert!(
            reported
                .iter()
                .any(|d| d.camera_id == 1 && d.reason == UNFINALIZED),
            "the unfinalized clip vanished from recording health: {reported:?}"
        );
        assert!(
            settled,
            "no retry finalized the clip once the store recovered"
        );
        assert!(
            waited >= Duration::from_secs(4),
            "the schedule retried without backing off: {waited:?}"
        );
        assert!(
            finalized_playable(&store, &clips_dir, clip.clip_id).await,
            "the retry did not stamp the row with the close's final file"
        );
        assert!(
            rec.recording_degradations().is_empty(),
            "a recovered clip is still reported: {:?}",
            rec.recording_degradations()
        );
    }

    /// SPEC-088 review 10: a close the supervisor runs while its camera keeps
    /// recording (a rotation) is never followed by a drain; its failure
    /// retries on its own once the store recovers. Review 13: recording
    /// health reports the clip until then, and not after.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_close_of_a_recording_camera_retries_on_its_own() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (clip, _, _) = register_clip(&rec, &store, &clips_dir, 1, started_at, None).await;
        fail_clip_writes(&store).await;

        let closed = rec
            .close(
                clip,
                ClipFinal {
                    ended_at: Utc::now(),
                },
            )
            .await;
        let reported = rec.recording_degradations();
        restore_clip_writes(&store).await;
        let settled = wait_for(Duration::from_secs(10), || attempts(&rec, clip).is_none()).await;

        assert!(closed.is_err(), "precondition: the close failed");
        assert!(
            reported
                .iter()
                .any(|d| d.camera_id == 1 && d.reason == UNFINALIZED),
            "the unfinalized clip is missing from recording health: {reported:?}"
        );
        assert!(settled, "no retry finalized the clip");
        assert!(
            finalized_playable(&store, &clips_dir, clip.clip_id).await,
            "the retry did not stamp the row with the close's final file"
        );
        assert!(
            rec.recording_degradations().is_empty(),
            "a recovered clip is still reported: {:?}",
            rec.recording_degradations()
        );
    }

    /// SPEC-088 review 13: the store rejected every write of a damaged
    /// (#376) clip's close, its quarantine's too. The retry once the store
    /// recovers closes the clip quarantined, never eligible for cold upload.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_damaged_clips_retried_close_keeps_it_out_of_cold_upload() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        // Two SPS in one file: the layout the damaged-clip fixture records.
        let mut mixed = encode(15, "main", 60, Duration::ZERO);
        mixed.extend(encode(20, "main", 60, Duration::from_secs(4)));
        let (clip, _, _) =
            register_samples(&rec, &store, &clips_dir, 1, started_at, None, &mixed).await;
        fail_clip_writes(&store).await;

        let closed = rec
            .close(
                clip,
                ClipFinal {
                    ended_at: started_at + chrono::Duration::seconds(8),
                },
            )
            .await;
        restore_clip_writes(&store).await;
        let settled = wait_for(Duration::from_secs(10), || attempts(&rec, clip).is_none()).await;
        let row = store.get_clip(clip.clip_id).await.unwrap().unwrap();
        let pending: Vec<ClipId> = store
            .clips_pending_cold_upload(10, None)
            .await
            .unwrap()
            .iter()
            .map(|c| c.id)
            .collect();

        assert!(closed.is_err(), "precondition: the close failed");
        assert!(settled, "no retry finalized the clip");
        assert!(
            row.ended_at.is_some() && row.sha256.is_some(),
            "the retry did not close the clip"
        );
        assert!(
            row.cold_quarantined,
            "the retry dropped the clip's quarantine"
        );
        assert_eq!(
            row.cold_last_error.as_deref(),
            Some("clip layout: box after moov is not moof")
        );
        assert!(
            pending.is_empty(),
            "damaged footage is upload-eligible: {pending:?}"
        );
        // The retry clears the clip's finalization failure, not its damage.
        let reasons: Vec<String> = rec
            .recording_degradations()
            .into_iter()
            .map(|d| d.reason)
            .collect();
        assert_eq!(
            reasons,
            ["recording has missing samples or a damaged media layout"]
        );
    }

    /// SPEC-088 review 10: shutdown does not wait out a retry schedule, and
    /// the schedule makes no attempt after it; shutdown makes one last
    /// attempt itself, which fails on the store still rejecting writes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_ends_a_released_clips_retry_schedule() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let clip = release_an_unfinalized_clip(&rec, &store, &clips_dir).await;

        let shut = tokio::time::timeout(Duration::from_secs(1), rec.shutdown())
            .await
            .is_ok();
        // Past the schedule's first delay.
        tokio::time::sleep(Duration::from_secs(6)).await;

        assert!(
            shut,
            "shutdown waited for a retry schedule between attempts"
        );
        assert_eq!(
            attempts(&rec, clip),
            Some(4),
            "shutdown made no last attempt, or the schedule retried after it"
        );
    }

    /// SPEC-088 review 11: a clip's own retries come 5 s after its close
    /// failed, then twice as far apart after each failed attempt, and never
    /// more than five minutes apart.
    #[test]
    fn a_clips_own_retries_double_up_to_five_minutes_apart() {
        let secs: Vec<u64> = finalize_retry_delays()
            .take(9)
            .map(|d| d.as_secs())
            .collect();
        assert_eq!(secs, [5, 10, 20, 40, 80, 160, 300, 300, 300]);
    }

    /// SPEC-088 review 11: shutdown waits for a scheduled attempt under way,
    /// here blocked on a store with no free connection, and once it ended
    /// the schedule makes no other.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_waits_for_a_blocked_scheduled_attempt_and_ends_the_schedule() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let clip = release_an_unfinalized_clip(&rec, &store, &clips_dir).await;
        let idle = rec.in_flight.is_closed();
        // Every connection held: the schedule's first attempt, 5 s on, blocks.
        let mut held = Vec::new();
        for _ in 0..store.pool().options().get_max_connections() {
            held.push(store.pool().acquire().await.unwrap());
        }

        let under_way = wait_for(Duration::from_secs(10), || !rec.in_flight.is_closed()).await;
        // Past the attempt's shutdown check, into the store.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let early = tokio::time::timeout(Duration::from_millis(500), rec.shutdown())
            .await
            .is_ok();
        drop(held);
        let shut = tokio::time::timeout(Duration::from_secs(10), rec.shutdown())
            .await
            .is_ok();
        let attempted = attempts(&rec, clip);
        // Past the schedule's next delay.
        tokio::time::sleep(Duration::from_secs(11)).await;

        assert!(
            idle,
            "precondition: nothing was in flight after the release"
        );
        assert!(under_way, "precondition: the schedule's attempt began");
        assert!(
            !early,
            "shutdown returned while a scheduled attempt was under way"
        );
        assert!(shut, "shutdown did not return once the attempt ended");
        // The blocked attempt ran to its end, then shutdown's last one.
        assert_eq!(
            attempted,
            Some(5),
            "the blocked attempt did not run to its end before shutdown's last one"
        );
        assert_eq!(
            attempts(&rec, clip),
            Some(5),
            "the schedule retried after shutdown"
        );
    }

    /// PR #405 review: a clip whose close failed at its row step retries 5 s
    /// on, and a restart before then (an OTA) must not lose it: no boot step
    /// closes the row, and an unclosed row never replicates. Shutdown makes a
    /// last attempt at every retained step, so both rows close, the damaged
    /// clip's quarantined with it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_finalizes_retained_clips_before_their_retry_is_due() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (plain, _, _) = register_clip(&rec, &store, &clips_dir, 1, started_at, None).await;
        // Two SPS in one file: the layout the damaged-clip fixture records.
        let mut mixed = encode(15, "main", 60, Duration::ZERO);
        mixed.extend(encode(20, "main", 60, Duration::from_secs(4)));
        let (damaged, _, _) =
            register_samples(&rec, &store, &clips_dir, 2, started_at, None, &mixed).await;
        fail_clip_writes(&store).await;
        let ended_at = started_at + chrono::Duration::seconds(8);
        let failed = [
            rec.close(plain, ClipFinal { ended_at }).await.is_err(),
            rec.close(damaged, ClipFinal { ended_at }).await.is_err(),
        ];
        restore_clip_writes(&store).await;

        let shut = tokio::time::timeout(Duration::from_secs(4), rec.shutdown())
            .await
            .is_ok();
        let row = store.get_clip(damaged.clip_id).await.unwrap().unwrap();
        let pending = store.clips_pending_cold_upload(10, None).await.unwrap();

        assert_eq!(failed, [true, true], "precondition: both closes failed");
        assert!(shut, "shutdown did not return within its budget");
        assert!(
            finalized_playable(&store, &clips_dir, plain.clip_id).await,
            "shutdown returned with a retained clip's row unclosed"
        );
        assert!(
            row.ended_at.is_some() && row.sha256.is_some(),
            "shutdown returned with a retained damaged clip's row unclosed"
        );
        assert!(
            row.cold_quarantined,
            "the last attempt dropped the quarantine"
        );
        assert!(
            pending.iter().all(|c| c.id != damaged.clip_id),
            "damaged footage is upload-eligible"
        );
        assert!(
            rec.unfinalized.lock().is_empty(),
            "a clip is still retained"
        );
    }

    /// PR #405 review: shutdown's last attempt is bounded. On a store with no
    /// free connection, whose acquire waits 30 s, shutdown still returns well
    /// inside the engine's 15 s budget, the clip still retained.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdowns_last_attempt_at_a_retained_clip_is_bounded() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (clip, _, _) = register_clip(&rec, &store, &clips_dir, 1, started_at, None).await;
        fail_clip_writes(&store).await;
        let ended_at = started_at + chrono::Duration::seconds(8);
        let closed = rec.close(clip, ClipFinal { ended_at }).await;
        let mut held = Vec::new();
        for _ in 0..store.pool().options().get_max_connections() {
            held.push(store.pool().acquire().await.unwrap());
        }

        let began = tokio::time::Instant::now();
        let shut = tokio::time::timeout(Duration::from_secs(15), rec.shutdown())
            .await
            .is_ok();
        let took = began.elapsed();
        drop(held);

        assert!(closed.is_err(), "precondition: the close failed");
        assert!(
            shut && took < Duration::from_secs(10),
            "shutdown waited {took:?} on its last attempt"
        );
        assert_eq!(
            attempts(&rec, clip),
            Some(1),
            "the clip is no longer retained"
        );
    }

    /// Time out a drain of camera 1, as a reconciler stop pass does, on its
    /// clip's close blocked at the row step on a store with no free
    /// connection, then free the store. Each later pass drains the camera
    /// with no wait, polled once: do so every 50 ms, at most 100 times, until
    /// one succeeds. Whether the first drain timed out, and the answers.
    async fn zero_bound_drains_after_a_timed_out_one(
        rec: &GstClipRecorder,
        store: &Store,
        clips_dir: &Path,
    ) -> (bool, Vec<bool>) {
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        register_clip(rec, store, clips_dir, 1, started_at, None).await;
        let mut held = Vec::new();
        for _ in 0..store.pool().options().get_max_connections() {
            held.push(store.pool().acquire().await.unwrap());
        }
        let timed_out = tokio::time::timeout(Duration::from_millis(500), rec.drain_camera(1))
            .await
            .is_err();
        drop(held);
        let mut answers = Vec::new();
        for _ in 0..100 {
            let drained = tokio::time::timeout(Duration::ZERO, rec.drain_camera(1)).await;
            answers.push(matches!(drained, Ok(Ok(()))));
            if answers.last() == Some(&true) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        (timed_out, answers)
    }

    /// PR #405 review (reconciler): the close that timed a drain out ends
    /// shortly after, and finalizes the clip; the next zero-bound drain
    /// succeeds, so the camera does not stay stopping.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_zero_bound_drain_succeeds_once_the_timed_out_close_ends() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();

        let (timed_out, answers) =
            zero_bound_drains_after_a_timed_out_one(&rec, &store, &clips_dir).await;

        assert!(timed_out, "precondition: the first drain timed out");
        assert_eq!(
            answers.last(),
            Some(&true),
            "no drain succeeded: {answers:?}"
        );
        assert!(rec.unfinalized.lock().is_empty(), "the clip is retained");
    }

    /// PR #405 review (reconciler): the close that timed a drain out fails at
    /// its row step, the store rejecting writes. Zero-bound drains keep the
    /// camera stopping while the clip has failed fewer than `FINALIZE_DRAINS`
    /// attempts, each starting the clip's next retry, and the drain that
    /// releases it succeeds: the hold ends, polled once per pass.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn zero_bound_drains_hold_a_failed_clip_for_its_attempts_then_release_it() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        fail_clip_writes(&store).await;

        let (timed_out, answers) =
            zero_bound_drains_after_a_timed_out_one(&rec, &store, &clips_dir).await;
        let attempted: Vec<u32> = rec
            .unfinalized
            .lock()
            .values()
            .map(|u| u.attempts)
            .collect();

        assert!(timed_out, "precondition: the first drain timed out");
        assert!(
            answers.len() > 1 && answers.last() == Some(&true),
            "the clip did not hold the camera, or never released it: {answers:?}"
        );
        assert!(
            matches!(attempted[..], [n] if n >= FINALIZE_DRAINS),
            "released after {attempted:?} attempts"
        );
    }

    /// SPEC-088 review 10: deleting a recording camera cascades its clip rows
    /// before the reconciler stops it, so its clip's close, the supervisor's
    /// or the drain's, finds no row to stamp, nor to discard (camera 3's clip
    /// recorded nothing). Nothing is left to finalize: every stop succeeds,
    /// no clip is retained and no camera reads unfinalized, however many
    /// cameras are deleted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deleting_recording_cameras_leaves_nothing_unfinalized() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::seconds(30);

        for camera_id in 1..=3 {
            let (clip, path, _) =
                register_clip(&rec, &store, &clips_dir, camera_id, started_at, None).await;
            if camera_id == 3 {
                fs::remove_file(&path).await.unwrap();
            }
            store.delete_camera(camera_id).await.unwrap();
            let closed = if camera_id == 1 {
                rec.close(
                    clip,
                    ClipFinal {
                        ended_at: Utc::now(),
                    },
                )
                .await
                .map(|_| ())
            } else {
                Ok(())
            };
            let drained = rec.drain_camera(camera_id).await;
            let degraded = rec.recording_degradations();
            rec.remove_camera_ingester(camera_id);

            assert!(closed.is_ok(), "camera {camera_id}'s close: {closed:?}");
            assert!(drained.is_ok(), "camera {camera_id}'s drain: {drained:?}");
            assert!(
                !degraded.iter().any(|d| d.reason == UNFINALIZED),
                "deleting camera {camera_id} left it unfinalized: {degraded:?}"
            );
        }
        assert!(
            rec.unfinalized.lock().is_empty(),
            "a deleted camera's clip is retained"
        );
    }

    /// SPEC-088 review 10: a clip retained for a store error whose camera is
    /// deleted next is not kept for good: its next retry finds no row, so
    /// nothing is left to finalize, and the drain lets the camera go.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retained_clip_of_a_deleted_camera_is_let_go() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        register_clip(&rec, &store, &clips_dir, 1, started_at, None).await;
        fail_clip_writes(&store).await;

        let failed = rec.drain_camera(1).await;
        restore_clip_writes(&store).await;
        store.delete_camera(1).await.unwrap();
        let drained = rec.drain_camera(1).await;
        rec.remove_camera_ingester(1);

        assert!(failed.is_err(), "precondition: the close failed");
        assert!(drained.is_ok(), "the deleted camera's drain: {drained:?}");
        assert!(
            rec.unfinalized.lock().is_empty(),
            "a deleted camera's clip is retained"
        );
        assert!(
            rec.recording_degradations().is_empty(),
            "a deleted camera is still reported: {:?}",
            rec.recording_degradations()
        );
    }

    /// SPEC-088 review 10: a clip that recorded nothing is discarded, its
    /// alerts detached rather than deleted with it. When the store rejects
    /// that discard the clip is retained at its discard step, and the retry
    /// that completes it still keeps the alert and its undelivered outbox
    /// row.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retried_discard_keeps_the_clips_alerts() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (clip, path, _) = register_clip(&rec, &store, &clips_dir, 1, started_at, None).await;
        let alert = nexus_types::AlertEvent {
            event_id: uuid::Uuid::now_v7(),
            camera_id: 1,
            rule_id: "r1".into(),
            track_id: Some(7),
            label: "person".into(),
            severity: nexus_types::Severity::High,
            bbox: None,
            frame_id: 1,
            captured_at: Utc::now(),
            trace_id: "trace".into(),
            artifacts: nexus_types::Artifacts::default(),
            context: serde_json::Map::new(),
            frame_w: 0,
            frame_h: 0,
        };
        let event_id = alert.event_id.to_string();
        store
            .record_event_and_enqueue(&alert, &["webhook:slack"])
            .await
            .unwrap();
        store
            .link_event_to_clip(&event_id, clip.clip_id)
            .await
            .unwrap();
        // The clip recorded nothing, so its close discards it.
        fs::remove_file(&path).await.unwrap();
        fail_clip_writes(&store).await;

        let failed = rec.drain_camera(1).await;
        let retained_step = rec
            .unfinalized
            .lock()
            .get(&clip.clip_id)
            .map(|u| matches!(u.step, FinalStep::Discard { .. }));
        let linked_meanwhile = store.get_event_clip_id(&event_id).await.unwrap();
        restore_clip_writes(&store).await;
        let drained = rec.drain_camera(1).await;

        assert!(failed.is_err(), "precondition: the discard failed");
        assert_eq!(
            retained_step,
            Some(true),
            "the failed discard was not retained at its discard step"
        );
        assert_eq!(
            linked_meanwhile,
            Some(clip.clip_id),
            "the failed discard detached the alert from a clip it kept"
        );
        assert!(drained.is_ok(), "the retried discard: {drained:?}");
        assert!(
            store.get_clip(clip.clip_id).await.unwrap().is_none(),
            "the retry did not discard the clip's row"
        );
        assert!(
            store.get_event(&event_id).await.unwrap().is_some(),
            "the alert went with its discarded clip"
        );
        assert_eq!(store.get_event_clip_id(&event_id).await.unwrap(), None);
        assert_eq!(
            store.outbox_for_event(&event_id).await.unwrap().len(),
            1,
            "the alert's undelivered outbox row went with its discarded clip"
        );
    }

    /// SPEC-088 Z-4 in `main`'s order: every supervisor is aborted, none is
    /// joined, then the recorder shuts down. One was closing (stalled on its
    /// pump), one held a clip, and one still mid-poll starts an open after
    /// the drain began, which is refused. Shutdown must outlast the others
    /// and leave no writer and no in-flight file behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_after_mains_aborts_leaves_no_writer_behind() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let ing = PreRollIngester::new(3, "rtsp://127.0.0.1:1/main", 0, CodecKind::H264).unwrap();
        ing.shutdown();
        let rec = Arc::new(
            GstClipRecorder::new(store.clone(), &clips_dir, HashMap::from([(3, ing)])).unwrap(),
        );
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        let (stalled, _, stalled_writer) = register_clip(
            &rec,
            &store,
            &clips_dir,
            1,
            started_at,
            Some(tokio::spawn(std::future::pending::<PumpStats>())),
        )
        .await;
        let (held, _, _) = register_clip(&rec, &store, &clips_dir, 2, started_at, None).await;
        close_then_abort_caller(&rec, stalled).await;

        let shutdown = tokio::spawn({
            let rec = rec.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(15), rec.shutdown())
                    .await
                    .is_ok()
            }
        });
        wait_until_closed(&store, held.clip_id).await;
        // The drain is under way and the stalled close keeps it going.
        let late_at = Utc::now();
        let late = rec
            .open(OpenClip {
                camera_id: 3,
                started_at: late_at,
                frame_width: 512,
                frame_height: 288,
            })
            .await;
        assert!(
            !shutdown.is_finished(),
            "shutdown ended before the late open"
        );
        assert!(shutdown.await.unwrap(), "shutdown overran main's 15 s");

        assert!(rec.open.lock().await.is_empty(), "a clip left registered");
        assert_eq!(stalled_writer.current_state(), gst::State::Null);
        assert!(finalized_playable(&store, &clips_dir, held.clip_id).await);
        assert!(finalized_playable(&store, &clips_dir, stalled.clip_id).await);
        assert!(
            matches!(late, Err(RecorderError::Refused)),
            "an open after the drain began: {late:?}"
        );
        assert!(
            store.get_clip(held.clip_id + 1).await.unwrap().is_none(),
            "the late open wrote a row"
        );
        assert!(
            !rec.clip_path(3, late_at).exists(),
            "the late open's writer was left behind"
        );
    }

    /// #376 at close: muxing two SPS into one file makes mp4mux rewrite a
    /// larger `moov` over the first `moof` at EOS. `close()` keeps that clip
    /// (its later fragments are recoverable) but takes it out of cold
    /// replication; a clean clip closes as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_reports_media_and_pump_failures_until_a_clean_recording_recovers() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        let a = encode(15, "main", 60, Duration::ZERO);
        let b = encode(20, "main", 60, Duration::from_secs(4));
        let mixed: Vec<NalSample> = a.iter().chain(&b).cloned().collect();

        let mut closed = Vec::new();
        for (n, samples) in [a.clone(), mixed, a.clone(), a.clone(), a]
            .into_iter()
            .enumerate()
        {
            let started_at = Utc::now() - chrono::Duration::seconds(60 - 10 * n as i64);
            let path = crate::recorder::inflight_clip_path(&clips_dir, 1, started_at);
            fs::create_dir_all(path.parent().unwrap()).await.unwrap();
            let (clip_id, ownership) = store
                .open_owned_clip(&NewClip {
                    camera_id: 1,
                    started_at,
                    hot_path: crate::recorder::clip_rel_path(&clips_dir, &path),
                    codec: "h264".into(),
                    container: CONTAINER.into(),
                    hot_handle: "local".into(),
                    frame_width: 320,
                    frame_height: 240,
                })
                .await
                .unwrap();
            let (pipeline, appsrc) =
                GstClipRecorder::build_pipeline(&path, CodecKind::H264).unwrap();
            pipeline.set_state(gst::State::Playing).unwrap();
            let mut last = None;
            for s in &samples {
                last = Some(
                    push_sample(&appsrc, s, Duration::ZERO, last, FALLBACK_FRAME_INTERVAL_NS)
                        .unwrap(),
                );
            }
            let handle = ClipHandle {
                clip_id,
                camera_id: 1,
            };
            // The pump of a clip that ended on an epoch change sets this.
            rec.epoch_ended
                .write()
                .insert(clip_id, Arc::new(AtomicBool::new(true)));
            assert!(rec.ended_on_epoch_change(handle));
            rec.open.lock().await.insert(
                clip_id,
                OpenState {
                    ownership,
                    health: rec.recording_health.begin(1, RecordingKind::Motion),
                    camera_id: 1,
                    started_at,
                    path,
                    effective_dir: clips_dir.clone(),
                    hot_handle: "local".into(),
                    codec: CodecKind::H264,
                    pipeline,
                    appsrc,
                    pump_stop: None,
                    pump_handle: (n == 3)
                        .then(|| tokio::spawn(async { panic!("injected writer failure") })),
                    preroll_last_written_pts_ns: last,
                },
            );
            let meta = rec
                .close(
                    handle,
                    ClipFinal {
                        ended_at: started_at + chrono::Duration::seconds(8),
                    },
                )
                .await
                .unwrap();
            assert!(!meta.discarded && meta.path.exists(), "clip {n} kept");
            assert_eq!(
                rec.recording_degradations().is_empty(),
                n != 1 && n != 3,
                "media and writer faults stay degraded until a new clean clip closes"
            );
            assert!(!rec.ended_on_epoch_change(handle), "close forgets the clip");
            closed.push((clip_id, std::fs::read(&meta.path).unwrap()));
        }
        let (clean, clean_bytes) = &closed[0];
        let (damaged, damaged_bytes) = &closed[1];
        // The fixture reproduces the field shape.
        assert_eq!(box_after_moov(clean_bytes).as_ref(), Some(b"moof"));
        assert_eq!(stsd_entries(damaged_bytes), 2);
        assert_ne!(box_after_moov(damaged_bytes).as_ref(), Some(b"moof"));

        let row = store.get_clip(*damaged).await.unwrap().unwrap();
        assert!(
            row.ended_at.is_some() && row.sha256.is_some(),
            "closed normally"
        );
        assert!(row.cold_quarantined, "damaged clip quarantined");
        assert_eq!(
            row.cold_last_error.as_deref(),
            Some("clip layout: box after moov is not moof")
        );
        assert!(
            !store
                .get_clip(*clean)
                .await
                .unwrap()
                .unwrap()
                .cold_quarantined
        );
        let pending: Vec<ClipId> = store
            .clips_pending_cold_upload(10, None)
            .await
            .unwrap()
            .iter()
            .map(|c| c.id)
            .collect();
        assert_eq!(
            pending,
            [*clean, closed[2].0, closed[3].0, closed[4].0],
            "only clean clips are replicated"
        );
    }

    /// SPEC-088 Z-4: the reconciler's forced stop aborts a supervisor while
    /// `close` waits on its writer, after the clip left the open map. The
    /// close must still finish, and `shutdown` must wait for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_close_cancelled_after_it_took_the_clip_still_finalizes_it() {
        assert!(
            has_elements(&["x264enc", "mp4mux", "avdec_h264"]),
            "required GStreamer plugins missing: x264enc/mp4mux/avdec_h264"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec =
            Arc::new(GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap());
        let started_at = Utc::now() - chrono::Duration::seconds(30);
        // A pump that never stops parks `close` in its 2 s pump wait, after
        // it took the clip out of the open map.
        let (handle, path, writer) = register_clip(
            &rec,
            &store,
            &clips_dir,
            1,
            started_at,
            Some(tokio::spawn(std::future::pending::<PumpStats>())),
        )
        .await;
        let clip_id = handle.clip_id;
        let closer = tokio::spawn({
            let rec = rec.clone();
            async move {
                rec.close(
                    handle,
                    ClipFinal {
                        ended_at: started_at + chrono::Duration::seconds(8),
                    },
                )
                .await
            }
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !rec.open.lock().await.is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "close never took the clip"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        closer.abort();
        assert!(closer.await.unwrap_err().is_cancelled());
        rec.shutdown().await;

        assert_eq!(
            writer.current_state(),
            gst::State::Null,
            "writer left running"
        );
        assert!(!path.exists(), "in-flight file never finalized");
        assert!(
            finalized_playable(&store, &clips_dir, clip_id).await,
            "the finalized clip does not decode"
        );
    }

    /// #375/#376: two epoch changes under 3 s apart leave a short clip
    /// between them whose footage is in no other clip (`begin_epoch` emptied
    /// the ring), so `close()` keeps it. A short clip that did not end on an
    /// epoch change is still discarded, and a stub file is still failed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_short_clip_is_kept_only_when_it_ended_on_an_epoch_change() {
        assert!(
            has_elements(&["x264enc", "mp4mux"]),
            "required GStreamer plugins missing: x264enc/mp4mux"
        );
        let dir = tempfile::tempdir().unwrap();
        let store = store_with_camera(dir.path()).await;
        let clips_dir = dir.path().join("clips");
        let rec = GstClipRecorder::new(store.clone(), &clips_dir, HashMap::new()).unwrap();
        // Two seconds of media.
        let short = encode(15, "main", 30, Duration::ZERO);

        for (n, (what, samples, epoch_ended, kept)) in [
            ("short, ended on an epoch change", &short[..], true, true),
            ("short, did not", &short[..], false, false),
            ("stub file, ended on an epoch change", &[][..], true, false),
            ("missing file", &short[..], true, false),
            ("recovered recording", &short[..], true, true),
        ]
        .into_iter()
        .enumerate()
        {
            let started_at = Utc::now() - chrono::Duration::seconds(60 - 10 * n as i64);
            let path = crate::recorder::inflight_clip_path(&clips_dir, 1, started_at);
            fs::create_dir_all(path.parent().unwrap()).await.unwrap();
            let (clip_id, ownership) = store
                .open_owned_clip(&NewClip {
                    camera_id: 1,
                    started_at,
                    hot_path: crate::recorder::clip_rel_path(&clips_dir, &path),
                    codec: "h264".into(),
                    container: CONTAINER.into(),
                    hot_handle: "local".into(),
                    frame_width: 320,
                    frame_height: 240,
                })
                .await
                .unwrap();
            let (pipeline, appsrc) =
                GstClipRecorder::build_pipeline(&path, CodecKind::H264).unwrap();
            pipeline.set_state(gst::State::Playing).unwrap();
            let mut last = None;
            for s in samples {
                last = Some(
                    push_sample(&appsrc, s, Duration::ZERO, last, FALLBACK_FRAME_INTERVAL_NS)
                        .unwrap(),
                );
            }
            if what == "missing file" {
                fs::remove_file(&path).await.unwrap();
            }
            rec.epoch_ended
                .write()
                .insert(clip_id, Arc::new(AtomicBool::new(epoch_ended)));
            rec.open.lock().await.insert(
                clip_id,
                OpenState {
                    ownership,
                    health: rec.recording_health.begin(1, RecordingKind::Motion),
                    camera_id: 1,
                    started_at,
                    path,
                    effective_dir: clips_dir.clone(),
                    hot_handle: "local".into(),
                    codec: CodecKind::H264,
                    pipeline,
                    appsrc,
                    pump_stop: None,
                    pump_handle: None,
                    preroll_last_written_pts_ns: last,
                },
            );
            let meta = rec
                .close(
                    ClipHandle {
                        clip_id,
                        camera_id: 1,
                    },
                    ClipFinal {
                        ended_at: started_at + chrono::Duration::seconds(8),
                    },
                )
                .await
                .unwrap();
            let row = store.get_clip(clip_id).await.unwrap();
            assert_eq!(
                rec.recording_degradations().is_empty(),
                !samples.is_empty() && what != "missing file",
                "only missing media, not policy discard, degrades health"
            );
            if kept {
                assert!(meta.duration_ms < crate::recorder::MIN_CLIP_DURATION_MS);
                assert!(!meta.discarded && meta.path.exists(), "{what}: file kept");
                assert!(
                    row.is_some_and(|r| r.ended_at.is_some()),
                    "{what}: row closed"
                );
            } else {
                assert!(meta.discarded && !meta.path.exists(), "{what}: file gone");
                assert!(row.is_none(), "{what}: row gone");
            }
        }
    }
}
