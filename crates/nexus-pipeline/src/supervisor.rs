//! Per-camera supervisor task. Wires source → gate → DetectorPool → tracker
//! → RuleEvaluator → store + bus + LatestFrameCache.
//!
//! Every per-frame work block is wrapped in a `tracing::info_span!("frame.lifecycle", …)`
//! that opens child spans for `decode/gate/infer/track/rules`. That's how
//! the `trace_id` field on [`nexus_types::Frame`] is actually backed.

use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use nexus_bus::{topic, Bus, BusExt};
use nexus_config::{
    AlprMode, AnnotatorConfig, CameraConfig, ClipsConfig, EffectiveTiling, StaticObjectConfig,
    UnmovedObjectConfig,
};
use nexus_inference::{label_matches_any_prompt, Detector};
use nexus_rules::{
    PlateListGate, PlateListValue, RuleEvaluator, TrackFinal, TrackPlateState,
    PLATE_LIST_SUPERSEDES_KEY, PLATE_LIST_SUPPRESSED_KEY,
};
use nexus_store::{PlateSuppression, Store};
use nexus_tracker::{
    filter_excluded_zones, filter_zone_min_area, is_object_static, MotionEventEmitter, MotionKind,
    StaticObjectFilter, TrackAnnotator, Tracker, UnmovedObjectFilter,
};
use nexus_types::{
    AlertEvent, BBox, CameraId, Frame, FrameMetadata, FrameMetadataLite, PipelineState,
    PipelineStatus, PixelFormat, TraceId, TrackLite, TrackedObject,
};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, info_span, warn, Instrument};

use crate::alpr_feed::{AlprFeed, AlprFeedGate, NoopAlprFeed};
use crate::cache::LatestFrameCache;
use crate::crowd_hysteresis::CrowdHysteresis;
use crate::entity_sighting::{
    EntityLocalPersist, EntityLocalSeed, SightingHook, SightingScheduler,
};
use crate::gate::MotionGate;
use crate::recorder::ClipRecorder;
use crate::recording_activity::AnalysisOutcome;
use crate::recording_controller::{
    Alert, ControllerConfig, ControllerGuard, EpochChange, Motion, RecordingCommand,
    RecordingControl, RecordingReceipt, COMMAND_TIMEOUT,
};
use crate::recording_diagnostics::{evidence_counts, tracker_backend, EvidenceCounts};
use crate::sink_router::{AlertClipScheduleGate, SinkRouter, CLOUD_SINK_PREFIX};
use crate::skip_policy::DetectorSkipPolicy;
use crate::source::{FrameSource, VirtualSource};
use crate::static_clear::StaticAnchorClearRegistry;
use crate::stats::FrameStatsRegistry;

/// JPEG quality for alert snapshot thumbnails written at rule-fire.
/// Matches the live-view low-bitrate encoder — high enough for a
/// recognisable console thumbnail, small enough to keep the blob cheap.
const SNAPSHOT_JPEG_QUALITY: u8 = 72;

/// Encode an alert's supervisor frame to JPEG and persist it at
/// `<snapshots_dir>/<event_id>.jpg`.
///
/// The path is deterministic in `event_id`, so the cloud-console alert
/// sink can locate the file for SAS upload without the path travelling
/// through the durable outbox. Best-effort: any encode/write failure is
/// logged and yields `None` so a missing thumbnail never blocks the
/// alert. Encoding runs on the blocking pool because JPEG of a
/// 720p frame is a few milliseconds of CPU we keep off the async loop.
///
/// When `bbox` is `Some`, the object's bounding box is drawn onto the
/// frame before encoding so the snapshot the operator (and downstream
/// email/SureView sinks) sees is annotated, matching the "annotated
/// snapshot" contract on [`nexus_types::Artifacts::snapshot`].
async fn write_alert_snapshot(
    snapshots_dir: &Path,
    event_id: &str,
    frame: &Arc<Frame>,
    bbox: Option<BBox>,
    label: &str,
    confidence: Option<f32>,
) -> Option<String> {
    // The supervisor frame is guaranteed RGB24 (see source.rs); guard
    // anyway so a future format change fails closed rather than writing
    // a corrupt JPEG.
    if frame.format != PixelFormat::Rgb24 {
        return None;
    }
    let dir = snapshots_dir.to_path_buf();
    let frame = Arc::clone(frame);
    let id = event_id.to_string();
    let label = label.to_string();
    let join = tokio::task::spawn_blocking(move || {
        let path = dir.join(format!("{id}.jpg"));
        let out = alert_snapshot_jpeg(&frame, bbox, &label, confidence)?;
        std::fs::write(&path, &out).map_err(|e| format!("write {}: {e}", path.display()))?;
        Ok::<PathBuf, String>(path)
    })
    .await;
    match join {
        Ok(Ok(path)) => Some(path.to_string_lossy().into_owned()),
        Ok(Err(e)) => {
            warn!(event = %event_id, "alert snapshot encode/write failed: {e}");
            None
        }
        Err(e) => {
            warn!(event = %event_id, "alert snapshot task join failed: {e}");
            None
        }
    }
}

/// Burn the alert's box and label chip into a copy of `frame` and
/// JPEG-encode it. Blocking; [`write_alert_snapshot`] runs it on the
/// blocking pool.
fn alert_snapshot_jpeg(
    frame: &Frame,
    bbox: Option<BBox>,
    label: &str,
    confidence: Option<f32>,
) -> Result<Vec<u8>, String> {
    // The frame buffer is shared (Arc<Frame>); copy it so the
    // bbox stroke doesn't mutate pixels other subscribers see.
    let mut pixels = frame.data.to_vec();
    if let Some(bbox) = bbox {
        let (stroke, radius) = crate::overlay::box_metrics(frame.width, frame.height);
        crate::overlay::draw_box_rgb24(
            &mut pixels,
            frame.width,
            frame.height,
            bbox.x1.round() as i64,
            bbox.y1.round() as i64,
            bbox.x2.round() as i64,
            bbox.y2.round() as i64,
            stroke,
            radius,
            crate::overlay::ALERT_RGB,
        );
        // Label chip ("person 0.96") anchored to the box top-left,
        // burned into the JPEG so the email / SureView copies show
        // it too — identical to the burned-in alert clip.
        let chip = crate::overlay::label_text(label, confidence);
        crate::overlay::draw_label_chip_rgb24(
            &mut pixels,
            frame.width,
            frame.height,
            bbox.x1.round() as i64,
            bbox.y1.round() as i64,
            &chip,
            crate::alert_clip::label_px(frame.width),
        );
    }
    crate::jpeg::encode_rgb24(&pixels, frame.width, frame.height, SNAPSHOT_JPEG_QUALITY)
        .map_err(|e| format!("jpeg encode: {e}"))
}

/// The non-static tracks that rules, sightings, alert-clip boxes and the
/// motion lifecycle see, borrowed from the frame's single tracked set. The
/// moving tracks are not contiguous in that set, whose order the cache and
/// `FRAME_METADATA` publish, so a static track is skipped rather than the
/// rest copied into a slice of their own.
fn dynamic_tracks(
    tracked: &[TrackedObject],
    static_filter_active: bool,
) -> impl Iterator<Item = &TrackedObject> + Clone {
    tracked
        .iter()
        .filter(move |t| !(static_filter_active && is_object_static(t)))
}

/// Most alert snapshots one frame encodes at once. Each holds its own copy
/// of the frame (~4 MB at 1536x864) and a blocking-pool thread, so a crowd
/// scene firing many rules must not take them all at the same time.
const ALERT_SNAPSHOT_CONCURRENCY: usize = 4;

/// Write one snapshot per event and stamp its path onto
/// `artifacts.snapshot`. The writes for one frame run concurrently, up to
/// [`ALERT_SNAPSHOT_CONCURRENCY`] at a time (each is its own blocking-pool
/// encode, since every snapshot burns in its own box + label), and all
/// complete before this returns, so the caller's record/enqueue/publish
/// still sees every path it would have serially.
async fn stamp_alert_snapshots<F, Fut>(events: &mut [AlertEvent], write: F)
where
    F: Fn(&AlertEvent) -> Fut,
    Fut: std::future::Future<Output = Option<String>>,
{
    use futures::StreamExt;
    let paths: Vec<_> = futures::stream::iter(events.iter().map(&write))
        .buffered(ALERT_SNAPSHOT_CONCURRENCY)
        .collect()
        .await;
    for (ev, path) in events.iter_mut().zip(paths) {
        if let Some(path) = path {
            ev.artifacts.snapshot = Some(path);
        }
    }
}

/// Tunables for the per-camera [`SightingScheduler`]. Constructed
/// at the engine boot site so all per-camera supervisors share the
/// same cadence + minimum-stability thresholds. Passed by value into
/// [`spawn_camera`].
#[derive(Debug, Clone, Copy)]
pub struct SightingSchedulerConfig {
    pub min_track_age_frames: u32,
    pub emit_interval: std::time::Duration,
    /// M_PERF_CROWD B2 — above this concurrent-track count the
    /// scheduler swaps the periodic re-emit cadence to
    /// [`crowded_emit_interval`]. `0` disables crowded mode.
    pub crowded_track_threshold: u32,
    /// M_PERF_CROWD B2 — cadence used while the per-camera
    /// tracked-object count exceeds [`crowded_track_threshold`].
    pub crowded_emit_interval: std::time::Duration,
    /// SPEC-232 — see [`SightingScheduler::with_max_overlap_iou`]. `0.0`
    /// disables the overlap check.
    pub max_overlap_iou: f32,
}

impl Default for SightingSchedulerConfig {
    fn default() -> Self {
        Self {
            min_track_age_frames: 5,
            emit_interval: std::time::Duration::from_secs(5),
            crowded_track_threshold: 15,
            crowded_emit_interval: std::time::Duration::from_secs(15),
            max_overlap_iou: 0.0,
        }
    }
}

pub struct CameraHandle {
    pub camera_id: CameraId,
    pub task: JoinHandle<()>,
    /// Send `true` to stop the supervisor gracefully: it finishes the frame
    /// it is on (a detect still running is dropped), its recording controller
    /// closes the open motion clip, and it returns. Aborting `task` leaves
    /// that close to the controller, which decides nothing more and finalizes
    /// the clip once `true` is sent here or this sender is dropped (SPEC-089).
    /// `closed()` resolves once both have ended: each holds a receiver.
    pub stop: watch::Sender<bool>,
    /// SPEC-088 — the zone generation this supervisor runs, which the
    /// reconciler names when it stops it.
    pub zone_generation: u64,
    /// SPEC-077 — the same for the parking tuple, in its own registry.
    pub parking_generation: u64,
    /// SPEC-089 — the camera's recording controller, for a live
    /// `recording_policy` change.
    pub recording: RecordingControl,
}

/// Aborts its task on drop, so a task the supervisor spawns ends with it —
/// dropping a bare `JoinHandle` detaches the task instead.
///
/// The live-view tap holds the source's `Receiver`, so it has to die with the
/// supervisor task, or a source that watches `tx.closed()` would decode at
/// full rate forever (BUG-136). The source task is held the same way, because
/// not every source watches: `VirtualSource` never looks, and a
/// `SharedRtspSource` parked on a shut-down ingester never wakes to. Detached,
/// each outlived its supervisor, one per camera restart (BUG-223).
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Build and launch one camera pipeline. Returns a join handle. If the source
/// fails, the supervisor logs and exits — the engine owns restart policy.
///
/// `supervisor_w` / `supervisor_h` are the per-camera RGB analysis
/// frame size (derived from the camera's resolved detector input
/// size via [`crate::source::supervisor_frame_for`] at the engine
/// spawn site). The dims are baked into the freshly-built
/// `RtspSource` when the recorder does NOT provide a shared frame
/// source; with the shared source, the recorder owns the same
/// dims via [`crate::recorder::ClipRecorder::add_camera_ingester`].
///
/// `tiling` is the camera's tiling resolved by the engine with
/// [`nexus_config::CameraBehavior::effective_tiling`] against the same
/// detector the dims came from; the supervisor never reads the raw
/// tiling fields of `cfg.behavior`.
#[allow(clippy::too_many_arguments)]
pub fn spawn_camera(
    cfg: CameraConfig,
    detector: Arc<dyn Detector>,
    detector_low_res: Option<Arc<dyn Detector>>,
    tracker: Arc<dyn Tracker>,
    annotator_cfg: AnnotatorConfig,
    static_object_cfg: StaticObjectConfig,
    unmoved_object_cfg: UnmovedObjectConfig,
    clips_cfg: ClipsConfig,
    state_dir: PathBuf,
    evaluator: Arc<RuleEvaluator>,
    store: Arc<Store>,
    recorder: Arc<dyn ClipRecorder>,
    bus: Arc<dyn Bus>,
    cache: Arc<LatestFrameCache>,
    stats: Arc<FrameStatsRegistry>,
    static_clear: Arc<StaticAnchorClearRegistry>,
    supervisor_w: u32,
    supervisor_h: u32,
    tiling: EffectiveTiling,
    sighting_hook: Arc<dyn SightingHook>,
    sighting_cfg: SightingSchedulerConfig,
    sighting_seed: Vec<EntityLocalSeed>,
    sighting_persist: Arc<dyn EntityLocalPersist>,
    // Effective `model.top_k` for this camera (per-camera `model_override`
    // wins over the global `inference.model.top_k`). Used by the G1 tile
    // cascade to re-truncate the merged stage-1 + stage-2 detection vector
    // so the operator's `top_k` is honoured GLOBALLY across stages rather
    // than per-stage. `None` disables the post-merge re-cap (matches the
    // pre-B2.1 behaviour for cameras without a configured cap).
    effective_top_k: Option<usize>,
    // M7 per-rule sink routing. Resolves, per firing rule, which
    // alert-delivery sinks each recorded alert is enqueued into the
    // `alert_sink_outbox` for. A `NoopSinkRouter` routes to nothing,
    // degrading the enqueue path to a plain event-record (pre-M7
    // behaviour) for harnesses that don't wire the dispatcher.
    sink_router: Arc<dyn SinkRouter>,
    // M-Event-Audit: gates alert-clip arming (and the `events.alerted`
    // stamp) on the live delivery schedule, so an off-schedule match is
    // logged + linked to its motion clip but builds no alert clip.
    // `NoopAlertClipScheduleGate` always arms (pre-M-Event-Audit
    // behaviour) for harnesses that don't wire the delivery cascade.
    alert_clip_gate: Arc<dyn AlertClipScheduleGate>,
) -> CameraHandle {
    spawn_camera_with_alpr_feed(
        cfg,
        detector,
        detector_low_res,
        tracker,
        annotator_cfg,
        static_object_cfg,
        unmoved_object_cfg,
        clips_cfg,
        state_dir,
        evaluator,
        store,
        recorder,
        bus,
        cache,
        stats,
        static_clear,
        supervisor_w,
        supervisor_h,
        tiling,
        sighting_hook,
        sighting_cfg,
        sighting_seed,
        sighting_persist,
        effective_top_k,
        sink_router,
        alert_clip_gate,
        Arc::new(NoopAlprFeed),
    )
}

/// [`spawn_camera`] with the SPEC-252 plate pipeline's feed, which gets the
/// camera's vehicle tracks while its `alpr_mode` is not off.
#[allow(clippy::too_many_arguments)]
pub fn spawn_camera_with_alpr_feed(
    cfg: CameraConfig,
    detector: Arc<dyn Detector>,
    detector_low_res: Option<Arc<dyn Detector>>,
    tracker: Arc<dyn Tracker>,
    annotator_cfg: AnnotatorConfig,
    static_object_cfg: StaticObjectConfig,
    unmoved_object_cfg: UnmovedObjectConfig,
    clips_cfg: ClipsConfig,
    state_dir: PathBuf,
    evaluator: Arc<RuleEvaluator>,
    store: Arc<Store>,
    recorder: Arc<dyn ClipRecorder>,
    bus: Arc<dyn Bus>,
    cache: Arc<LatestFrameCache>,
    stats: Arc<FrameStatsRegistry>,
    static_clear: Arc<StaticAnchorClearRegistry>,
    supervisor_w: u32,
    supervisor_h: u32,
    tiling: EffectiveTiling,
    sighting_hook: Arc<dyn SightingHook>,
    sighting_cfg: SightingSchedulerConfig,
    sighting_seed: Vec<EntityLocalSeed>,
    sighting_persist: Arc<dyn EntityLocalPersist>,
    effective_top_k: Option<usize>,
    sink_router: Arc<dyn SinkRouter>,
    alert_clip_gate: Arc<dyn AlertClipScheduleGate>,
    alpr_feed: Arc<dyn AlprFeed>,
) -> CameraHandle {
    let camera_id = cfg.id;
    let (stop, stop_rx) = watch::channel(false);
    // SPEC-088 — the revision of the zones this task freezes, and the
    // generation that must acknowledge it, both fixed before the task runs.
    let zone_revision = crate::zone_application::zone_revision(&cfg.zones);
    let zone_generation = stats.zone_application().start(camera_id, &zone_revision);
    // SPEC-077 — likewise for the zones, parking mode and policy it freezes.
    let parking_revision = crate::zone_application::parking_revision(&cfg);
    let parking_generation = stats
        .parking_application()
        .start(camera_id, &parking_revision);
    // SPEC-089 — the only owner of this generation's motion clips.
    let (recording, recording_guard) = crate::recording_controller::spawn(
        ControllerConfig {
            camera_id,
            generation: zone_generation,
            policy: cfg.behavior.recording_policy,
            policy_revision: cfg.behavior.recording_policy_revision.clone(),
            tracker: tracker.name().to_owned(),
            post_roll_secs: clips_cfg.post_roll_secs,
            pre_roll_secs: clips_cfg.pre_roll_secs,
            max_clip_bytes: clips_cfg.max_clip_bytes,
            record_motion_clip_on_alert: clips_cfg.record_motion_clip_on_alert,
            frame_width: supervisor_w,
            frame_height: supervisor_h,
        },
        recorder.clone(),
        store.clone(),
        stats.clone(),
        stop_rx.clone(),
    );
    let task = tokio::spawn(run_camera(
        cfg,
        detector,
        detector_low_res,
        tracker,
        annotator_cfg,
        static_object_cfg,
        unmoved_object_cfg,
        clips_cfg,
        state_dir,
        evaluator,
        store,
        recorder,
        bus,
        cache,
        stats,
        static_clear,
        supervisor_w,
        supervisor_h,
        tiling,
        sighting_hook,
        sighting_cfg,
        sighting_seed,
        sighting_persist,
        effective_top_k,
        sink_router,
        alert_clip_gate,
        alpr_feed,
        stop_rx,
        zone_generation,
        zone_revision,
        parking_generation,
        parking_revision,
        recording.clone(),
        recording_guard,
    ));
    CameraHandle {
        camera_id,
        task,
        stop,
        zone_generation,
        parking_generation,
        recording,
    }
}

enum Wake {
    Frame,
    /// A vehicle waited long enough for its plate (SPEC-255).
    PlateDeadline,
}

/// Wait for the analysis loop's next frame, or for `deadline`. `None` ends the
/// loop: the source is gone, or [`CameraHandle::stop`] asked the supervisor to
/// stop. A stop wins over a frame that is ready at the same time, and a dropped
/// stop sender never ends the loop. A deadline that passed wins over a frame:
/// frames that leave the loop early may come without end.
async fn next_wake(
    latest: &mut watch::Receiver<Option<Frame>>,
    stop: &mut watch::Receiver<bool>,
    deadline: Option<Instant>,
) -> Option<Wake> {
    tokio::select! {
        biased;
        () = stop_requested(stop) => None,
        () = reached(deadline) => Some(Wake::PlateDeadline),
        changed = latest.changed() => changed.ok().map(|()| Wake::Frame),
    }
}

/// Resolves at `deadline`, at once if it has passed; never without one.
async fn reached(deadline: Option<Instant>) {
    match deadline {
        // Not left to the timer: until it has fired, a ready frame would win.
        Some(at) if at <= Instant::now() => {}
        Some(at) => tokio::time::sleep_until(at.into()).await,
        None => std::future::pending().await,
    }
}

/// Resolves once a stop is requested; never for a dropped stop sender.
async fn stop_requested(stop: &mut watch::Receiver<bool>) {
    if stop.wait_for(|requested| *requested).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// SPEC-089 — hand one command to the camera's recording controller and
/// wait for its receipt. A controller that does not answer is reported, and
/// the frame goes on: analysis never waits on recording without bound.
async fn record(
    control: &RecordingControl,
    camera_id: nexus_types::CameraId,
    command: RecordingCommand,
) -> Option<RecordingReceipt> {
    match control.request(command, COMMAND_TIMEOUT).await {
        Ok(receipt) => Some(receipt),
        Err(e) => {
            warn!(camera_id, "recording controller: {e}");
            None
        }
    }
}

/// The camera's static-object filter, only built when the camera opted
/// into `parking_lot_mode`. We always pass the persistence path (under
/// `state_dir`) so a toggle from off → on picks up any registry that may
/// already exist on disk.
///
/// Off, the file is removed: the previous generation's filter runs until
/// the reconciler has stopped it, and may save anchors after the mode was
/// turned off; this generation starts only once that one has ended.
fn static_filter_for(
    cfg: &CameraConfig,
    static_object_cfg: StaticObjectConfig,
    anchor_classes: Vec<String>,
    state_dir: &Path,
) -> Option<StaticObjectFilter> {
    let path = state_dir
        .join("static_objects")
        .join(format!("cam-{}.json", cfg.id));
    if !cfg.behavior.parking_lot_mode {
        if let Err(e) = std::fs::remove_file(&path) {
            if e.kind() != std::io::ErrorKind::NotFound {
                warn!(camera_id = cfg.id, path = %path.display(), "static-anchors file removal failed: {e}");
            }
        }
        return None;
    }
    let filter = StaticObjectFilter::with_anchor_classes(
        static_object_cfg,
        cfg.id,
        Some(path),
        anchor_classes,
    );
    // SPEC-077: an explicit v2 policy confines suppression to
    // observed stillness in the parking zones. One the filter
    // rejects suppresses nothing rather than the whole view.
    match &cfg.behavior.parking_policy_v2 {
        None => Some(filter),
        Some(policy) => match filter.with_parking_policy(policy, &cfg.zones) {
            Ok(filter) => Some(filter),
            Err(e) => {
                error!(
                    camera_id = cfg.id,
                    "parking_policy_v2 not applied, nothing is suppressed: {e}"
                );
                None
            }
        },
    }
}

/// What an alert of this camera goes through: the same for one a frame raised
/// and for one a vehicle's plate raised between frames (SPEC-255).
struct Alerts<'a> {
    camera_id: CameraId,
    store: &'a Store,
    bus: &'a Arc<dyn Bus>,
    recorder: &'a dyn ClipRecorder,
    sink_router: &'a dyn SinkRouter,
    alert_clip_gate: &'a dyn AlertClipScheduleGate,
    alert_clips_enabled: bool,
    snapshots_dir: &'a Path,
    recording: &'a RecordingControl,
}

impl Alerts<'_> {
    /// Snapshots, records, enqueues and publishes the events, and returns the
    /// ids of those recorded, for [`Self::link`].
    async fn raise(
        &self,
        mut events: Vec<AlertEvent>,
        frame: Option<&Arc<Frame>>,
        captured_at: DateTime<Utc>,
    ) -> Vec<String> {
        // Alert snapshots — persist a JPEG of the frame that fired
        // each rule at a deterministic
        // `<state_dir>/snapshots/<event_id>.jpg` path BEFORE any
        // outbox row is written, so the cloud-console sink (if
        // enrolled) always finds the file when it processes the
        // row. Best-effort: a missing thumbnail never blocks the
        // alert. Also stamped onto `artifacts.snapshot` for bus
        // subscribers / the local admin API. The writes for this
        // frame run concurrently, so N simultaneous fires cost one
        // encode's latency on the analysis loop rather than N.
        self.stamp_snapshots(&mut events, frame).await;
        // Record + publish the events now so the row exists.
        // We defer the events.clip_id stamp until AFTER the
        // motion lifecycle has run for this frame, because a
        // new alert + first Born in the same frame must link
        // to the clip that gets opened on this frame, not the
        // previous one.
        let mut events_to_link: Vec<String> = Vec::new();
        // M-Event-Audit: set once at least one match this frame is
        // within the delivery schedule (would be delivered). Gates
        // the alert-clip arm below; an off-schedule frame logs its
        // events + links the motion clip only.
        let mut any_deliverable = false;
        for ev in events {
            let event_id = ev.event_id.to_string();
            // M-Event-Audit: does this rule-fire fall within the
            // active delivery schedule (global + per-rule cascade)?
            // Drives both the alert-clip arm and the `events.alerted`
            // audit flag stamped by `record_event_and_enqueue`.
            let alerted = self.alert_clip_gate.should_build(&ev.rule_id, captured_at);
            // M7 per-rule sink routing — resolve which configured
            // sinks this rule delivers to, then record the event
            // and enqueue an `alert_sink_outbox` row per sink in a
            // single transaction. An empty resolution records the
            // event with no outbox rows (identical to the pre-M7
            // `record_event`), so a `NoopSinkRouter` or a config
            // with no sinks keeps today's behaviour.
            let sinks = self.sink_router.sinks_for(&ev.rule_id);
            let sink_refs: Vec<&str> = sinks.iter().map(String::as_str).collect();
            if let Err(e) = self
                .store
                .record_event_and_enqueue_classified(&ev, &sink_refs, alerted)
                .await
            {
                warn!(event = %ev.event_id, "store.record_event_and_enqueue failed: {e}");
            } else {
                events_to_link.push(event_id);
                any_deliverable |= alerted;
            }
            let _ = self.bus.publish(topic::ALERT_EVENT, &ev).await;
        }

        // M-Alert-Clip: arm (or coalesce into) a short alert clip for
        // this burst and link every event fired this frame to it, so
        // clip-attaching sinks resolve the truncated clip within
        // ~post_secs instead of waiting on the up-to-5-min motion
        // clip. `arm_alert_clip` returns None (no-op) unless the
        // feature is enabled and the camera has a pre-roll ingester.
        //
        // M-Event-Audit: only arm when at least one recorded match
        // this frame is within the delivery schedule
        // (`any_deliverable`). Off-schedule matches keep their
        // `events.clip_id` motion-clip link and skip the expensive
        // decode -> burn-in -> re-encode entirely.
        if self.alert_clips_enabled && any_deliverable {
            if let Some(alert_clip_id) = self
                .recorder
                .arm_alert_clip(self.camera_id, captured_at)
                .await
            {
                for eid in &events_to_link {
                    if let Err(e) = self.store.link_event_alert_clip(eid, alert_clip_id).await {
                        debug!(
                            camera_id = self.camera_id,
                            event = %eid,
                            "link_event_alert_clip failed: {e}"
                        );
                    }
                }
            }
        }
        events_to_link
    }

    async fn stamp_snapshots(&self, events: &mut [AlertEvent], frame: Option<&Arc<Frame>>) {
        let Some(frame) = frame else {
            return;
        };
        stamp_alert_snapshots(events, |ev| {
            let event_id = ev.event_id.to_string();
            let label = ev.label.clone();
            let bbox = ev.bbox;
            let snap_conf = ev
                .context
                .get("confidence")
                .and_then(serde_json::Value::as_f64)
                .map(|f| f as f32);
            let snapshots_dir = self.snapshots_dir;
            async move {
                write_alert_snapshot(snapshots_dir, &event_id, frame, bbox, &label, snap_conf).await
            }
        })
        .await;
    }

    /// SPEC-255: writes what an allow list did to a batch whose alerts are out
    /// (`raised`), so that no alert waits for it or fails with it.
    async fn record_plates(
        &self,
        plates: PlateRecords,
        raised: &[String],
        frame: Option<&Arc<Frame>>,
    ) {
        let (mut events, rows): (Vec<_>, Vec<_>) = plates.suppressed.into_iter().unzip();
        self.stamp_snapshots(&mut events, frame).await;
        let mut recorded = Vec::new();
        for (ev, row) in events.iter().zip(rows) {
            let sinks = self.sink_router.sinks_for(&ev.rule_id);
            let cloud = sinks.iter().map(String::as_str);
            let cloud: Vec<&str> = cloud.filter(|s| s.starts_with(CLOUD_SINK_PREFIX)).collect();
            if let Err(e) = self
                .store
                .record_event_and_enqueue_classified(ev, &cloud, false)
                .await
            {
                warn!(event = %ev.event_id, "suppressed plate alert not recorded: {e}");
                continue;
            }
            recorded.push(ev.event_id.to_string());
            let Some(row) = row else {
                warn!(event = %ev.event_id, "suppressed plate alert without an allow-list read");
                continue;
            };
            if let Err(e) = self.store.record_plate_suppression(&row).await {
                warn!(event = %ev.event_id, "plate suppression not recorded: {e}");
            }
        }
        // After the rows: one batch can hold both.
        for (suppressed, by) in &plates.superseded {
            if !raised.contains(by) {
                continue;
            }
            if let Err(e) = self.store.supersede_plate_suppression(suppressed, by).await {
                warn!(event = %by, "plate suppression not marked superseded: {e}");
            }
        }
        // As an off-schedule match, but it opens no clip and keeps none open.
        if !recorded.is_empty() {
            let link = RecordingCommand::Link(recorded);
            record(self.recording, self.camera_id, link).await;
        }
    }

    async fn link(
        &self,
        events_to_link: &[String],
        captured_mono: Instant,
        captured_at: DateTime<Utc>,
    ) {
        // Link this frame's alerts to the clip the controller has open
        // now that it has decided on the frame. With
        // `record_motion_clip_on_alert` set, legacy opens a
        // native-resolution motion clip on alerts so every event has
        // surrounding full-res video — matching the motion clip
        // (native resolution, pre-roll, post-roll), NOT the
        // reduced-resolution burned-in alert clip. When the flag is
        // off, alerts on frames with no open clip stay unlinked
        // (clip_id NULL) and the timeline UI shows "no surrounding
        // video".
        if !events_to_link.is_empty() {
            let alert = Alert {
                event_ids: events_to_link.to_vec(),
                captured_mono,
                captured_at,
            };
            match record(
                self.recording,
                self.camera_id,
                RecordingCommand::Alert(alert),
            )
            .await
            {
                Some(receipt) if receipt.clip.is_none() => debug!(
                    camera_id = self.camera_id,
                    events = ?events_to_link,
                    error = ?receipt.error,
                    "alert events not linked: no motion clip is open"
                ),
                Some(_) => {}
                None => warn!(
                    camera_id = self.camera_id,
                    events = ?events_to_link,
                    "alert events may not be linked to a motion clip"
                ),
            }
        }
    }
}

/// SPEC-255: what an allow list did to a batch of events.
#[derive(Default)]
struct PlateRecords {
    /// The events of alerts it stopped, which are records and not alerts, each
    /// with its row if the read that stopped it is known.
    suppressed: Vec<(AlertEvent, Option<PlateSuppression>)>,
    /// The suppressed events a late alert replaces, each with that alert.
    superseded: Vec<(String, String)>,
}

/// Parts the alerts of a batch from its [`PlateRecords`]. `finals` are the
/// tracks the batch was finished with: the gate has dropped those that left.
fn part_alerts(
    events: Vec<AlertEvent>,
    finals: &[TrackFinal],
    gate: &PlateListGate,
) -> (Vec<AlertEvent>, PlateRecords) {
    let mut records = PlateRecords::default();
    let mut alerts = Vec::with_capacity(events.len());
    for ev in events {
        if ev.context.contains_key(PLATE_LIST_SUPPRESSED_KEY) {
            let row = suppression_row(&ev, finals, gate);
            records.suppressed.push((ev, row));
            continue;
        }
        let superseded = ev.context.get(PLATE_LIST_SUPERSEDES_KEY);
        if let Some(id) = superseded.and_then(serde_json::Value::as_str) {
            let pair = (id.to_owned(), ev.event_id.to_string());
            records.superseded.push(pair);
        }
        alerts.push(ev);
    }
    (alerts, records)
}

fn suppression_row(
    ev: &AlertEvent,
    finals: &[TrackFinal],
    gate: &PlateListGate,
) -> Option<PlateSuppression> {
    let track_id = ev.track_id?;
    let read = match finals.iter().find(|f| f.track_id == track_id) {
        Some(f) => f.read.as_ref(),
        None => gate.read_for(track_id),
    };
    let read = read.filter(|r| r.value == PlateListValue::Allow)?;
    Some(PlateSuppression {
        event_id: ev.event_id.to_string(),
        camera_id: ev.camera_id,
        rule_id: ev.rule_id.clone(),
        sighting_id: read.sighting_id.to_string(),
        plate_token: read.token_hex.clone(),
        token_key_version: read.key_version,
        list_id: read.list_id?.to_string(),
        enrolled_at_ms: read.enrolled_at_ms,
        created_at_ms: Utc::now().timestamp_millis(),
    })
}

/// SPEC-255: the plate state of this camera's vehicles, for the rules that wait
/// for it.
struct Plates<'a> {
    camera_id: CameraId,
    /// The camera reads plates. Fixed: another mode starts another supervisor.
    live: bool,
    gate: PlateListGate,
    feed: &'a dyn AlprFeed,
    evaluator: &'a RuleEvaluator,
    /// The last frame of a live camera, which an event between frames names.
    last: Option<LastFrame>,
}

struct LastFrame {
    frame_id: u64,
    trace_id: TraceId,
    width: u32,
    height: u32,
    /// Kept only while a vehicle waits: it pins the pixels.
    frame: Option<Arc<Frame>>,
}

impl Plates<'_> {
    fn states(&self) -> Vec<TrackPlateState> {
        if self.live {
            self.feed.plate_states(self.camera_id)
        } else {
            Vec::new()
        }
    }

    /// Puts the plate state on a frame's vehicles, if anybody reads it. Returns
    /// the vehicles whose last word goes to the rules after this frame.
    fn stamp(&mut self, frame: &Frame, tracked: &mut [TrackedObject]) -> Vec<TrackFinal> {
        if !self.live && !self.evaluator.any_rule_uses_plate_list() {
            return Vec::new();
        }
        let states = self.states();
        let finals = self
            .gate
            .stamp(&states, tracked, frame.captured_mono, Instant::now());
        if self.live {
            let waits = self.gate.next_deadline().is_some();
            self.last = Some(LastFrame {
                frame_id: frame.frame_id,
                trace_id: frame.trace_id.clone(),
                width: frame.width,
                height: frame.height,
                frame: waits.then(|| Arc::new(frame.clone())),
            });
        }
        finals
    }

    /// Raises what is due without a frame, or with `ends` everything that is
    /// still open: no frame of this source comes any more.
    async fn settle(&mut self, alerts: &Alerts<'_>, ends: bool) {
        let states = self.states();
        let Some(last) = &mut self.last else {
            return;
        };
        let (at, now) = (Utc::now(), Instant::now());
        let finals = if ends {
            self.gate.finish_all(&states)
        } else {
            self.gate.tick(&states, now)
        };
        let events = self.evaluator.finish_tracks(
            self.camera_id,
            &finals,
            last.frame_id,
            at,
            now,
            &last.trace_id,
            last.width,
            last.height,
        );
        let (events, records) = part_alerts(events, &finals, &self.gate);
        let raised = alerts.raise(events, last.frame.as_ref(), at).await;
        alerts.link(&raised, now, at).await;
        alerts
            .record_plates(records, &raised, last.frame.as_ref())
            .await;
        if self.gate.next_deadline().is_none() {
            last.frame = None;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_camera(
    cfg: CameraConfig,
    detector: Arc<dyn Detector>,
    detector_low_res: Option<Arc<dyn Detector>>,
    tracker: Arc<dyn Tracker>,
    annotator_cfg: AnnotatorConfig,
    static_object_cfg: StaticObjectConfig,
    unmoved_object_cfg: UnmovedObjectConfig,
    clips_cfg: ClipsConfig,
    state_dir: PathBuf,
    evaluator: Arc<RuleEvaluator>,
    store: Arc<Store>,
    recorder: Arc<dyn ClipRecorder>,
    bus: Arc<dyn Bus>,
    cache: Arc<LatestFrameCache>,
    stats: Arc<FrameStatsRegistry>,
    static_clear: Arc<StaticAnchorClearRegistry>,
    supervisor_w: u32,
    supervisor_h: u32,
    tiling: EffectiveTiling,
    sighting_hook: Arc<dyn SightingHook>,
    sighting_cfg: SightingSchedulerConfig,
    sighting_seed: Vec<EntityLocalSeed>,
    sighting_persist: Arc<dyn EntityLocalPersist>,
    effective_top_k: Option<usize>,
    sink_router: Arc<dyn SinkRouter>,
    alert_clip_gate: Arc<dyn AlertClipScheduleGate>,
    alpr_feed: Arc<dyn AlprFeed>,
    mut stop: watch::Receiver<bool>,
    zone_generation: u64,
    zone_revision: String,
    parking_generation: u64,
    parking_revision: String,
    recording: RecordingControl,
    // Dropped however this task ends, which is what tells the controller
    // to finalize a clip this supervisor can no longer close itself.
    recording_guard: ControllerGuard,
) {
    let span = info_span!(
        "camera.pipeline",
        camera_id = cfg.id,
        camera_name = %cfg.name,
        // allow: span-cardinality ingest.url (scheme() only: no host, no userinfo, a handful of values)
        scheme = %cfg.ingest.url.scheme(),
    );
    async {
        let _ = bus
            .publish(
                topic::PIPELINE_STATUS,
                &PipelineStatus {
                    camera_id: cfg.id,
                    state: PipelineState::Initializing,
                    frames_decoded: 0,
                    frames_detected: 0,
                    last_frame_at: None,
                    last_error: None,
                },
            )
            .await;

        // M_PERF_CROWD Phase E2 — the supervisor may rebuild its
        // FrameSource under sustained crowd to consume a
        // recorder-side RGB tap that has been resized to
        // `supervisor_downscale_to_width`. The originals are the
        // engine-spawn-time dims (high-res); the `current_*`
        // mirror what the active source is producing right now.
        // Both are equal until the first E2 flip.
        let original_supervisor_w = supervisor_w;
        let original_supervisor_h = supervisor_h;
        let mut current_supervisor_w = supervisor_w;
        let mut current_supervisor_h = supervisor_h;

        let mut gate = MotionGate::new();
        // M_PERF_CROWD Phase E1 — adaptive detector cadence under crowd.
        // No-op (always-run) unless both
        // `behavior.detector_skip_crowded_threshold` and
        // `behavior.detector_skip_every_n_frames` are `Some`.
        let mut skip_policy = DetectorSkipPolicy::new(
            cfg.behavior.detector_skip_crowded_threshold,
            cfg.behavior.detector_skip_every_n_frames,
        );
        // M_PERF_CROWD Phase E3 — adaptive detector input downscale
        // under crowd. No-op (always returns `false`) unless both
        // `behavior.detector_downscale_crowded_threshold` and
        // `behavior.detector_downscale_sustained_secs` are `Some`
        // AND the router pre-built a low-res layer (i.e.
        // `detector_low_res` is `Some`). When all three are present,
        // the supervisor swaps to `detector_low_res` once the EMA has
        // held above the threshold for the sustained window.
        let mut crowd_hysteresis = CrowdHysteresis::new(
            cfg.behavior.detector_downscale_crowded_threshold,
            cfg.behavior.detector_downscale_sustained_secs,
            None,
        );
        let mut detector_downscaled = false;
        let tile_grid: crate::tile::TileGridConfig = tiling.grid.into();
        let mut tile_discovery = tiling.discovery_enabled.then(|| {
            crate::tile::DiscoveryScheduler::new(
                &tiling.discovery_cells,
                tile_grid,
                Duration::from_secs(tiling.discovery_revisit_secs.into()),
            )
        });
        // M_PERF_CROWD Phase E2 — adaptive *supervisor frame*
        // downscale under crowd (sibling of E3's detector input
        // downscale). Tracked independently so operators can tune
        // each lever on its own. Asymmetric up/down windows: the
        // up-trigger fires quickly (typical 60s) but the
        // upscale-back trigger is intentionally slower (typical
        // 300s) because each flip rebuilds the recorder's
        // pre-roll ingester at new RGB dims and closes any open
        // clip. No-op (always returns `false`) unless the camera
        // opts in via the four `supervisor_downscale_*` knobs.
        let mut supervisor_hysteresis = CrowdHysteresis::new(
            cfg.behavior.supervisor_downscale_crowded_threshold,
            cfg.behavior.supervisor_downscale_sustained_secs,
            cfg.behavior.supervisor_upscale_clear_secs,
        );
        let mut supervisor_downscaled = false;
        let mut decoded: u64 = 0;
        let mut detected: u64 = 0;
        let prompts = cfg.detector.prompts.clone();
        let zones = cfg.zones.clone();
        // SPEC-088 — the last request this generation acknowledged.
        let mut zones_acknowledged = None;
        // SPEC-077 — likewise in the parking registry.
        let mut parking_acknowledged = None;
        // Phase 8.1: equipment classes the static filter should also
        // promote to anchors (captured before the annotator config moves).
        let anchor_classes = annotator_cfg.static_anchor_classes.clone();
        let mut annotator = TrackAnnotator::new(annotator_cfg);
        // Apply per-camera `anchor_ttl_secs` override on
        // top of the engine-wide `tracker.static_object` snapshot — the
        // override is the only field a camera can tune today, but the
        // pattern scales to additional knobs (dwell_frames, etc.) by
        // adding more `if let Some(...) = ...` clauses here.
        let mut effective_static_cfg = static_object_cfg;
        if let Some(ttl) = cfg.behavior.anchor_ttl_secs {
            effective_static_cfg.anchor_ttl_secs = ttl;
        }
        let mut static_filter =
            static_filter_for(&cfg, effective_static_cfg, anchor_classes, &state_dir);
        // SPEC-263 — on every camera, independent of parking-lot mode.
        let mut unmoved_filter = unmoved_object_cfg
            .enabled
            .then(|| UnmovedObjectFilter::new(unmoved_object_cfg));
        // Snapshot the current operator-clear sequence so the first
        // frame after spawn doesn't trigger a spurious wipe just
        // because some other camera bumped its counter previously.
        let mut last_static_clear_seq = static_clear.current(cfg.id);

        // Motion-event emitter. Its decisions and live-track count go to the
        // camera's recording controller (SPEC-089), which owns the one open
        // clip and stamps its clip_id on every motion_events row (schema
        // invariant).
        let mut emitter = MotionEventEmitter::new(clips_cfg.motion_events_sample_hz);
        // Phase 5.6 · slice 4c-ii — per-camera entity-sighting
        // scheduler. Drives the engine's [`SightingHook`] (default
        // [`NoopSightingHook`]) once per stable track per
        // `emit_interval`. Cheap when the hook is the noop — just a
        // HashMap probe + counter bump per frame.
        let mut sighting_scheduler = SightingScheduler::new_with_persistence(
            cfg.id,
            sighting_cfg.min_track_age_frames,
            sighting_cfg.emit_interval,
            sighting_seed,
            sighting_persist,
        )
        .with_crowded_cadence(
            sighting_cfg.crowded_track_threshold,
            sighting_cfg.crowded_emit_interval,
        )
        .with_max_overlap_iou(sighting_cfg.max_overlap_iou)
        .with_first_emit_jitter();
        let mut alpr_gate = AlprFeedGate::new(cfg.behavior.alpr_mode);
        let reads_plates = cfg.behavior.alpr_mode == AlprMode::Live;
        let mut plates = Plates {
            camera_id: cfg.id,
            live: reads_plates,
            gate: PlateListGate::new(reads_plates),
            feed: alpr_feed.as_ref(),
            evaluator: &evaluator,
            last: None,
        };
        // Alert snapshot output dir — created once per camera task so the
        // per-alert write path (below) never races a mkdir. Failure to
        // create it is non-fatal: snapshots are best-effort and the
        // per-alert write simply logs + skips.
        let snapshots_dir = state_dir.join("snapshots");
        if let Err(e) = tokio::fs::create_dir_all(&snapshots_dir).await {
            warn!(
                camera_id = cfg.id,
                dir = %snapshots_dir.display(),
                "failed to create alert snapshot dir (snapshots disabled for this camera): {e}"
            );
        }
        // M-Alert-Clip: gate every alert-clip hook on the config flag so
        // the hot path stays free when the feature is off (the default).
        let alert_clips_enabled = clips_cfg.alert_clips.enabled;
        let alerts = Alerts {
            camera_id: cfg.id,
            store: &store,
            bus: &bus,
            recorder: recorder.as_ref(),
            sink_router: sink_router.as_ref(),
            alert_clip_gate: alert_clip_gate.as_ref(),
            alert_clips_enabled,
            snapshots_dir: &snapshots_dir,
            recording: &recording,
        };
        // SPEC-089 — every analysis, coalesced for the recording controller,
        // whichever policy it runs. `None` for a tracker that cannot tell an
        // observation from a prediction: its tracks count as none.
        let mut evidence = recording_guard.evidence_producer();
        // SPEC-211 — preview stills of the clip the controller has open.
        let mut clip_stills: Option<crate::stills::ClipStills> = None;
        let backend = tracker_backend(tracker.name());
        // Lets a stop end a frame whose detect never answers (SPEC-089 R-4).
        let mut frame_stop = stop.clone();

        info!(camera_id = cfg.id, "pipeline running");

        'outer: loop {
        let (tx, mut raw_rx) = mpsc::channel::<Frame>(8);
        let source = build_source(
            &cfg,
            &recorder,
            current_supervisor_w,
            current_supervisor_h,
        );
        let cam_id = cfg.id;
        let mut source_task = AbortOnDrop(tokio::spawn(async move {
            if let Err(e) = source.run(tx).await {
                warn!(camera_id = cam_id, "frame source ended: {e}");
            }
        }));

        // Live-view tap (BUG-136). Publishes every decoded frame to the
        // cache so the cloud wall runs at decode rate instead of inheriting
        // inference throughput, and forwards latest-wins to the analysis
        // loop below. The forward MUST NOT be a second FIFO: `mpsc` +
        // `try_send` drops the newest frame, so a full 8-slot queue hands
        // the loop a frame eight consumer-cycles old — a minute or more on
        // a saturated box, which also mis-stamps everything keyed on
        // `frame.captured_at`.
        let epoch = cache.begin_session(cam_id);
        let stats_epoch = stats.begin_session(cam_id);
        let (latest_tx, mut latest_rx) = watch::channel::<Option<Frame>>(None);
        let tap_cache = cache.clone();
        let tap_stats = stats.clone();
        let _tap_task = AbortOnDrop(tokio::spawn(async move {
            while let Some(frame) = raw_rx.recv().await {
                // The true "received from the source" point, which is what
                // `observe_frame` is documented to measure; inside the
                // analysis loop it measured inference rate instead.
                tap_stats.observe_frame(
                    cam_id,
                    stats_epoch,
                    frame.captured_at,
                    frame.width,
                    frame.height,
                );
                tap_cache.put_frame(cam_id, epoch, Arc::new(frame.clone()));
                if latest_tx.send(Some(frame)).is_err() {
                    break;
                }
            }
        }));
        // M_PERF_CROWD Phase E2 — set true when the per-frame body
        // requests an RGB-tap rebuild (the recorder's pre-roll
        // ingester has been replaced at new dims; the old source's
        // broadcast channel is closed). On exit from the inner
        // `while`, the outer loop spawns a fresh source against the
        // new RGB dims.
        let mut rebuild_source = false;

        while let Some(wake) =
            next_wake(&mut latest_rx, &mut stop, plates.gate.next_deadline()).await
        {
            if matches!(wake, Wake::PlateDeadline) {
                plates.settle(&alerts, false).await;
                continue;
            }
            let frame = match latest_rx.borrow_and_update().clone() {
                Some(f) => f,
                None => continue,
            };
            decoded += 1;
            // SPEC-088 — the request this frame may acknowledge, taken before
            // it is processed, so a save that lands mid-frame is not credited
            // to it.
            let zone_request = stats
                .zone_application()
                .current_request(cfg.id, zone_generation);
            let parking_request = stats
                .parking_application()
                .current_request(cfg.id, parking_generation);
            // Count frames the source produced that this loop never saw.
            //
            // It has to be HERE, not in the tap above: the tap drains
            // `raw_rx` unconditionally and cannot block, so the bounded
            // channel only overflows under runtime starvation. The loss that
            // matters — a slow or wedged analysis loop — happens in the
            // latest-wins `watch` between them, which coalesces silently by
            // design. Gaps in the source's monotonic per-session `frame_id`
            // at this point cover both.
            stats.observe_frame_id(cfg.id, frame.frame_id);

            // Honour any operator-initiated anchor wipe issued via
            // `DELETE /api/v1/cameras/{id}/static-anchors` since the
            // previous frame. Cheap: one atomic load per frame.
            // Skipped entirely for cameras where the filter is
            // disabled (`parking_lot_mode = false`).
            if let Some(filter) = static_filter.as_mut() {
                let current_seq = static_clear.current(cfg.id);
                if current_seq != last_static_clear_seq {
                    debug!(
                        camera_id = cfg.id,
                        seq = current_seq,
                        "static-anchor clear signalled — wiping in-memory + on-disk registry"
                    );
                    filter.clear();
                    last_static_clear_seq = current_seq;
                }
            }
            let frame_id = frame.frame_id;
            let trace_id = frame.trace_id.clone();

            let frame_span = info_span!(
                "frame.lifecycle",
                camera_id = cfg.id,
                // TraceLayer drops "frame.lifecycle" before capturing its fields, and every
                // log line emitted inside the span inherits them.
                // allow: span-cardinality frame_id (root frame.lifecycle span only; never on child spans)
                frame_id,
                // Links this frame's log lines to events.trace_id and the cloud alert payload.
                // allow: span-cardinality trace_id (root frame.lifecycle span only; never on sampled frame.* children)
                trace_id = %trace_id,
            );

            // BUG-024 — this span MUST be attached with `.instrument()`,
            // never entered with `Span::enter()`. `Entered` is a
            // thread-local construct: `Registry::enter` pushes the span
            // id onto a `ThreadLocal<SpanStack>` and the guard's drop
            // pops from whatever worker happens to be running. With
            // `.await` points inside the guard's scope the tokio
            // work-stealing scheduler can migrate this task mid-frame,
            // the exit then pops the wrong thread's stack, and the span
            // is never closed. Orphaned entries also stay at the top of
            // the original worker's stack and become the contextual
            // parent of every span opened there afterwards — and a span
            // isn't closed until its children close — so leaked spans
            // chain and no link can ever be released. That leaked ~7% of
            // all frames on a 29-camera site, ~500 MB/h, until the unit
            // saturated its cgroup `MemoryHigh`. `Instrumented` enters
            // and exits inside each `poll`, so enter/exit always pair on
            // the thread that is actually polling.
            //
            // Consequence for the body below: it is an `async` block, so
            // `continue` / `break` for the frame loop are expressed as
            // `return ControlFlow::Continue(())` / `ControlFlow::Break(())`.
            let flow = async {
                let pass = {
                    let _g = info_span!("frame.gate").entered();
                    gate.allow(&frame)
                };
                if !pass {
                    debug!(camera_id = cfg.id, "gate dropped frame");
                    stats.observe_dropped(cfg.id);
                    return ControlFlow::Continue(());
                }

                // SPEC-089 — the frame's file deadlines (M2.1 duration and
                // byte cap, stream epoch) run first on its clock, in the
                // recording controller, so alerts and motion on this frame
                // attach to the clip that follows a rotation. Between frames
                // the controller keeps them on its own clock.
                let arrived = evidence.arrived(frame.captured_mono, frame.captured_at);
                record(&recording, cfg.id, RecordingCommand::Evidence(arrived)).await;

                // M_PERF_CROWD Phase E1 — decide BEFORE running the
                // detector whether this frame is one that the skip policy
                // wants to drop. On a skip frame the detector is bypassed
                // entirely; the tracker still runs below with an empty
                // detection slice so ByteTrack's predict() advances and
                // existing tracks age normally.
                let skip_detector = skip_policy.should_skip();
                // M_PERF_CROWD Phase E3 — pick the detector for THIS
                // frame based on the hysteresis state observed on the
                // PREVIOUS frame. `detector_low_res` is only ever `Some`
                // when the camera opted in AND the router pre-built the
                // low-res layer; if either side is missing the supervisor
                // stays on the high-res detector regardless of crowd.
                let active_detector: &Arc<dyn Detector> = match (detector_downscaled, &detector_low_res)
                {
                    (true, Some(low)) => low,
                    _ => &detector,
                };
                let detections = if skip_detector {
                    debug!(
                        camera_id = cfg.id,
                        "detector skipped (crowd skip policy)"
                    );
                    Vec::new()
                } else {
                    let span = info_span!("frame.infer", model = %active_detector.name());
                    let mut detect =
                        std::pin::pin!(active_detector.detect(&frame, &prompts).instrument(span));
                    let detected = loop {
                        tokio::select! {
                            biased;
                            d = &mut detect => break d,
                            // A hung detector cannot hold a stop: recording is the
                            // controller's, and it finalizes on the stop below.
                            () = stop_requested(&mut frame_stop) => return ControlFlow::Break(()),
                            // Nor the alert of a vehicle that waits for its plate.
                            () = reached(plates.gate.next_deadline()) => {
                                plates.settle(&alerts, false).await;
                            }
                        }
                    };
                    match detected {
                        Ok(d) => d,
                        Err(e) => {
                            error!(camera_id = cfg.id, "detect failed: {e}");
                            let failed = evidence.analysed(
                                frame.captured_mono,
                                frame.captured_at,
                                AnalysisOutcome::Failed,
                                EvidenceCounts::default(),
                                None,
                            );
                            record(&recording, cfg.id, RecordingCommand::Evidence(failed)).await;
                            if let Some(sf) = static_filter.as_mut() {
                                sf.detector_failed(&frame);
                            }
                            return ControlFlow::Continue(());
                        }
                    }
                };
                // Per-camera `prompts` whitelist applied uniformly across
                // every detector kind. Open-vocab models (yolo_world,
                // yoloe) also receive `prompts` as input to scope their
                // classes; this retain is idempotent for them. Closed-vocab
                // YOLO/COCO ignores the input `prompts` and emits every
                // mapped class, so this is the only enforcement point
                // that catches it. Empty prompts disables the filter
                // (see `label_matches_any_prompt`).
                let detections: Vec<_> = if prompts.is_empty() || skip_detector {
                    detections
                } else {
                    let before = detections.len();
                    let kept: Vec<_> = detections
                        .into_iter()
                        .filter(|d| label_matches_any_prompt(&d.label, &prompts))
                        .collect();
                    if before != kept.len() {
                        debug!(
                            camera_id = cfg.id,
                            before,
                            after = kept.len(),
                            "prompts whitelist dropped detections"
                        );
                    }
                    kept
                };
                if !skip_detector {
                    detected += 1;
                }

                // M_TILE_REINFER (G1) — Phase B2 cascade: when this
                // camera's resolved crowd cascade is on (tile_enabled =
                // Some(true) with a tile_trigger) AND the stage-1
                // detection count crossed the trigger AND we're not on a skipped
                // frame (E1 invariant: G1 disabled when E1 skip fires
                // same tick), re-run the SAME active_detector on a small
                // set of cropped sub-regions chosen by stage-1 density.
                // Stage-2 detections are mapped back to parent-frame
                // coordinates and concatenated with stage-1 before the
                // single tracker.update() call below.
                //
                // On crop or inference error we fall through to
                // stage-1-only (fail-soft) — the cascade is a compute-
                // optimality knob, not a correctness one. The merged
                // set is de-duplicated by `tile::merge_stage2`.
                // See docs/edge-core/M_TILE_REINFER.md.
                //
                // Discovery cells (resolved, so long-distance mode included)
                // are planned first and need no stage-1 detection or trigger.
                let detections = if !skip_detector
                    && (tiling.discovery_enabled || tiling.crowd_cascade_enabled)
                {
                    let density = tiling.crowd_cascade_enabled
                        && tiling.trigger.is_some_and(|t| {
                            let trigger = t as usize;
                            trigger > 0 && detections.len() >= trigger
                        });
                    let tiles = crate::tile::plan_tiles(
                        if density { &detections } else { &[] },
                        frame.width,
                        frame.height,
                        tile_grid,
                        tiling.max_per_frame,
                        tile_discovery.as_mut(),
                        frame.captured_mono,
                    );
                    if tiles.is_empty() {
                        detections
                    } else {
                        let span =
                            info_span!("frame.tile_infer", model = %active_detector.name(), tiles = tiles.len());
                        let tile_started = std::time::Instant::now();
                        let mut tile_pass = std::pin::pin!(
                            crate::tile_executor::run_tile_inference(
                                active_detector.as_ref(),
                                &frame,
                                &tiles,
                                &prompts,
                            )
                            .instrument(span)
                        );
                        let stage2 = loop {
                            tokio::select! {
                                biased;
                                r = &mut tile_pass => break r,
                                // As for the whole frame above.
                                () = reached(plates.gate.next_deadline()) => {
                                    plates.settle(&alerts, false).await;
                                }
                            }
                        };
                        match stage2 {
                            Ok(stage2) => {
                                let tile_elapsed_ms =
                                    tile_started.elapsed().as_millis().min(u128::from(u64::MAX))
                                        as u64;
                                // Apply the same per-camera prompts
                                // whitelist to stage-2 outputs that the
                                // stage-1 block applied above. Idempotent
                                // for open-vocab detectors that already
                                // honour `prompts`; required for
                                // closed-vocab YOLO/COCO which emits all
                                // mapped classes regardless.
                                let stage2: Vec<_> = if prompts.is_empty() {
                                    stage2
                                } else {
                                    stage2
                                        .into_iter()
                                        .filter(|d| label_matches_any_prompt(&d.label, &prompts))
                                        .collect()
                                };
                                debug!(
                                    camera_id = cfg.id,
                                    stage1 = detections.len(),
                                    tiles = tiles.len(),
                                    stage2 = stage2.len(),
                                    tile_ms = tile_elapsed_ms,
                                    "tile cascade merged stage-2 detections"
                                );
                                // Suppress what both passes (or two
                                // adjacent tiles) saw, THEN cap: the
                                // tracker turns a duplicate box into a
                                // duplicate track.
                                // M_TILE_REINFER (G1) — Phase B2.1: enforce
                                // the operator's `top_k` GLOBALLY across the
                                // merged stage-1 + stage-2 vector. The stage-1
                                // wrapper and the per-tile wrapper each
                                // already capped to ≤k, so worst-case input
                                // here is `k × (1 + max_tiles)` — without
                                // this call the tracker would see up to that
                                // many boxes per cascade frame, silently
                                // exceeding the configured cap. Idempotent
                                // when `merged.len() ≤ k` (skips the sort).
                                let (merged, novel) = crate::tile::merge_stage2(
                                    detections,
                                    stage2,
                                    effective_top_k,
                                );
                                // A discovery cell that found something runs
                                // again next frame, so the tracker can link it.
                                let from_discovery = tile_discovery.as_mut().map_or(0, |d| {
                                    d.record_hits(&novel, frame.width, frame.height)
                                });
                                // M_TILE_REINFER (G1) — Phase B3 telemetry:
                                // one tile invocation, the tile boxes stage-1
                                // did not already have (after the cap) and
                                // discovery's share of them, and elapsed ms.
                                stats.observe_tile_invocation(
                                    cfg.id,
                                    novel.len() as u64,
                                    from_discovery as u64,
                                    tile_elapsed_ms,
                                );
                                merged
                            }
                            Err(e) => {
                                // Fail-soft to stage-1 only. The
                                // alternative — dropping the frame — would
                                // make the cascade a correctness risk
                                // rather than a recall booster.
                                warn!(
                                    camera_id = cfg.id,
                                    tiles = tiles.len(),
                                    "tile cascade failed, falling back to stage-1: {e}"
                                );
                                detections
                            }
                        }
                    }
                } else {
                    detections
                };

                let mut tracked = {
                    let _g = info_span!("frame.track", tracker = tracker.name()).entered();
                    tracker.update(detections, frame.captured_mono)
                };
                stats.observe_analysed(cfg.id);
                // M_PERF_CROWD Phase E1 — feed the post-tracker
                // tracked-object count back into the skip policy's EMA so
                // the next frame's skip decision reflects current crowd
                // density. No-op when the policy is disabled.
                skip_policy.observe(tracked.len());
                // M_PERF_CROWD Phase E3 — same tracked-object count drives
                // the input-downscale hysteresis. The returned bool is the
                // desired downscale state for the NEXT frame; on the
                // current frame we already committed to a detector above.
                // No-op when the policy is disabled.
                detector_downscaled =
                    crowd_hysteresis.observe(tracked.len(), frame.captured_mono);
                // M_PERF_CROWD Phase E2 — sustained-crowd supervisor
                // frame downscale. Independent hysteresis (asymmetric
                // up/down windows) over the same tracked-object EMA. On
                // a state flip and only when the camera opted in via
                // `behavior.supervisor_downscale_to_width`, ask the
                // recorder to rebuild its pre-roll ingester at the new
                // RGB dims; on success, close any open clip (so its
                // recorded `frame_width` matches the pixels going
                // forward), update `current_supervisor_*`, and break to
                // the outer loop which will spawn a fresh
                // `FrameSource` against the new shared RGB tap. No-op
                // when the policy is disabled or when the recorder has
                // no RGB-tap ingester for this camera (e.g. stub
                // recorder in tests).
                let want_supervisor_downscale =
                    supervisor_hysteresis.observe(tracked.len(), frame.captured_mono);
                if want_supervisor_downscale != supervisor_downscaled {
                    // SPEC-252: the effective width, never under the plate rung.
                    if let Some(downscale_w) =
                        cfg.behavior.effective_supervisor_downscale_to_width()
                    {
                        let (target_w, target_h) = if want_supervisor_downscale {
                            crate::source::supervisor_frame_for(downscale_w)
                        } else {
                            (original_supervisor_w, original_supervisor_h)
                        };
                        match recorder.resize_camera_rgb_tap(cfg.id, target_w, target_h) {
                            Ok(true) => {
                                info!(
                                    camera_id = cfg.id,
                                    target_w,
                                    target_h,
                                    downscaled = want_supervisor_downscale,
                                    "supervisor frame size flipped (crowd hysteresis); rebuilding source"
                                );
                                supervisor_downscaled = want_supervisor_downscale;
                                current_supervisor_w = target_w;
                                current_supervisor_h = target_h;
                                let resized = EpochChange {
                                    captured_at: frame.captured_at,
                                    frame_width: target_w,
                                    frame_height: target_h,
                                };
                                record(
                                    &recording,
                                    cfg.id,
                                    RecordingCommand::StreamEpochChanged(resized),
                                )
                                .await;
                                rebuild_source = true;
                                return ControlFlow::Break(());
                            }
                            Ok(false) => {
                                // Recorder reports no rebuild needed
                                // (stub recorder, ingester absent, or
                                // dims already match). Record the new
                                // desired state so we don't re-poll the
                                // recorder every frame, but don't
                                // restart the source.
                                supervisor_downscaled = want_supervisor_downscale;
                            }
                            Err(e) => {
                                warn!(
                                    camera_id = cfg.id,
                                    "resize_camera_rgb_tap failed: {e}; staying on current dims"
                                );
                                supervisor_downscaled = want_supervisor_downscale;
                            }
                        }
                    } else {
                        // Threshold + sustained-secs are set but the
                        // operator forgot the target width. Record the
                        // state so we don't log every frame; the
                        // operator's `nexus-doctor` config check should
                        // surface this misconfiguration.
                        supervisor_downscaled = want_supervisor_downscale;
                    }
                }
                // M-Admin Phase 2 Step 1 — exclusion-zone enforcement.
                // Drop any tracked object whose bbox centre lies inside
                // a `ZoneKind::Exclusion` polygon for this camera, BEFORE
                // the annotator runs so excluded objects never enter
                // per-track state, the L7 cache, the FRAME_METADATA bus
                // event, or the rule evaluator. No-op when the camera
                // has no exclusion zones (the common case).
                let mut excluded = 0;
                {
                    let _g = info_span!("frame.zone_filter").entered();
                    let dropped = filter_excluded_zones(&frame, &zones, &mut tracked);
                    excluded += dropped;
                    if dropped > 0 {
                        debug!(
                            camera_id = cfg.id,
                            dropped, "exclusion zone filter dropped objects"
                        );
                    }
                    // M_PERF_CROWD Phase B1 — per-zone min-bbox-area
                    // override. Fast path no-op when no zone declares
                    // `min_bbox_area_px_override`; otherwise drops tracked
                    // objects whose centre lies in an override zone and
                    // whose bbox area is below that zone's threshold.
                    // Layered on top of the global
                    // `ModelConfig::min_bbox_area_px` (which fires at the
                    // inference wrapper before tracking).
                    let dropped = filter_zone_min_area(&frame, &zones, &mut tracked);
                    excluded += dropped;
                    if dropped > 0 {
                        debug!(
                            camera_id = cfg.id,
                            dropped, "per-zone min-area override dropped objects"
                        );
                    }
                }
                {
                    let _g = info_span!("frame.annotate", annotator = annotator.name()).entered();
                    // Phase 8.1: hand the annotator the prior-frame static
                    // anchor set (empty when parking_lot_mode is off) so it
                    // can stamp `motion.near_static_vehicle_*`.
                    let anchors = static_filter
                        .as_ref()
                        .map(|f| f.scoped_anchors(&frame))
                        .unwrap_or_default();
                    annotator.annotate(&frame, &zones, &anchors, &mut tracked);
                }
                if let Some(sf) = static_filter.as_mut() {
                    let _g = info_span!("frame.static_filter", filter = sf.name()).entered();
                    // Mark suppressed tracks (writes
                    // `tracker.is_static = true` into the object's
                    // attributes map) but do NOT remove them. The live
                    // viewer needs to see them to render the
                    // "static" indicator; the partition below keeps
                    // them out of rule eval + the motion lifecycle.
                    sf.classify_frame(&frame, &mut tracked, !skip_detector);
                }
                if let Some(uf) = unmoved_filter.as_mut() {
                    let _g = info_span!("frame.unmoved_filter", filter = uf.name()).entered();
                    let v = uf.classify(&frame, &mut tracked);
                    stats.observe_unmoved(cfg.id, v.marked, v.newly_marked);
                }
                let plate_finals = plates.stamp(&frame, &mut tracked);
                let static_marking = static_filter.is_some() || unmoved_filter.is_some();
                // Built once: the cache, FRAME_METADATA and (via
                // `dynamic_tracks`) the rule / sighting / motion consumers
                // all read this one allocation.
                let tracked_arc = Arc::new(tracked);

                // L7 cache update — see ARCHITECTURE.md.
                let frame_arc = Arc::new(frame.clone());
                cache.put_objects(cfg.id, epoch, frame_arc.frame_id, tracked_arc.clone());

                // Lightweight metadata onto the bus. `objects` is
                // `Arc<Vec<TrackedObject>>` (M_PERF_CROWD D1) so we
                // reuse the same allocation as `LatestFrameCache`
                // instead of cloning the vec a second time per frame.
                let meta = FrameMetadata {
                    camera_id: cfg.id,
                    frame_id,
                    captured_at: frame.captured_at,
                    width: frame.width,
                    height: frame.height,
                    trace_id: trace_id.clone(),
                    objects: Arc::clone(&tracked_arc),
                };
                let _ = bus.publish(topic::FRAME_METADATA, &meta).await;
                // M_PERF_CROWD F1 — same per-frame cadence on the
                // bandwidth-relief lite topic. Drops the per-object
                // `attributes` map (~400–600 B/object) so the SSE
                // overlay subscriber's broadcast buffer no longer
                // dominates `BusError::Lagged` under crowd load. The
                // attributes panel still subscribes to the full topic
                // via `?attributes=full`. The projection is only built
                // while a live view is subscribed.
                if bus.has_subscribers(topic::FRAME_METADATA_LITE) {
                    let meta_lite = FrameMetadataLite {
                        camera_id: meta.camera_id,
                        frame_id: meta.frame_id,
                        captured_at: meta.captured_at,
                        width: meta.width,
                        height: meta.height,
                        trace_id: meta.trace_id.clone(),
                        objects: Arc::new(tracked_arc.iter().map(TrackLite::from).collect()),
                    };
                    let _ = bus
                        .publish(topic::FRAME_METADATA_LITE, &meta_lite)
                        .await;
                }

                // Partition: rules and the motion lifecycle only see
                // non-static tracks. A parked car shouldn't keep firing
                // rules or generating motion_events rows, but it MUST
                // still appear in the L7 cache + FRAME_METADATA above
                // so the live viewer can draw it (de-emphasised) and
                // so the operator can see the static-suppression in
                // action. This borrows the shared set; it never copies it.
                let dynamic_tracked = dynamic_tracks(&tracked_arc, static_marking);

                // M-Alert-Clip: feed this frame's frame-aligned detection
                // boxes into the recorder's per-camera box timeline so an
                // alert clip armed later can burn them into the pre-roll +
                // post window. No-op unless enabled; cheap.
                //
                // Only tracks with a REAL detection on THIS frame
                // (`detection_bbox`) are burned. A predicted-only (coasting)
                // track has no detection this frame and would otherwise be
                // drawn at its stale EMA-smoothed position; as the tracker
                // coasts / re-spawns fragment tracks for one object those
                // stale boxes pile up into the "trailing" ghost boxes seen on
                // the clip. Dropping coasting tracks and NMS-deduping the
                // overlapping survivors yields one box per physical object.
                if alert_clips_enabled {
                    let mut boxes: Vec<crate::alert_clip::BurnBox> = dynamic_tracked
                        .clone()
                        .filter_map(|t| {
                            let b = t.detection_bbox?;
                            Some(crate::alert_clip::BurnBox {
                                x1: b.x1,
                                y1: b.y1,
                                x2: b.x2,
                                y2: b.y2,
                                label: t.label.clone(),
                                confidence: t.confidence,
                            })
                        })
                        .collect();
                    crate::alert_clip::dedupe_burn_boxes(&mut boxes);
                    recorder.push_alert_boxes(
                        cfg.id,
                        frame.captured_at,
                        boxes,
                        current_supervisor_w,
                        current_supervisor_h,
                    );
                }

                // Phase 5.6 · slice 4c-ii — fire stable-track sightings
                // into the engine hook. Skips parked-car tracks the
                // static-object filter has masked off (same partition
                // as rule eval + motion lifecycle).
                sighting_scheduler.tick(
                    &frame_arc,
                    dynamic_tracked.clone(),
                    frame.captured_at,
                    sighting_hook.as_ref(),
                );
                // SPEC-252 — every track, not `dynamic_tracked`.
                alpr_gate.feed(alpr_feed.as_ref(), cfg.id, &frame_arc, &tracked_arc);

                let events = {
                    let _g = info_span!("frame.rules").entered();
                    let mut events = evaluator.evaluate_frame(
                        !skip_detector,
                        cfg.id,
                        frame_id,
                        frame.captured_at,
                        frame.captured_mono,
                        &trace_id,
                        frame.width,
                        frame.height,
                        &zones,
                        // Every track, static ones included: the evaluator
                        // skips them but keeps their alert episodes while
                        // they are hidden (#362).
                        tracked_arc.iter(),
                    );
                    events.extend(evaluator.finish_tracks(
                        cfg.id,
                        &plate_finals,
                        frame_id,
                        frame.captured_at,
                        frame.captured_mono,
                        &trace_id,
                        frame.width,
                        frame.height,
                    ));
                    events
                };
                let (events, plate_records) =
                    part_alerts(events, &plate_finals, &plates.gate);
                let events_to_link = alerts
                    .raise(events, Some(&frame_arc), frame.captured_at)
                    .await;

                // Motion lifecycle. The emitter is pure — it just tells
                // us what changed. The recording controller turns its
                // decisions into open/close recorder calls and
                // motion_events rows (SPEC-089).
                //
                // The synchronous emitter.tick() runs inside the span
                // via in_scope(); we don't hold an EnteredSpan guard
                // across awaits because EnteredSpan is !Send and would
                // break tokio::spawn.
                let decisions = info_span!("frame.motion").in_scope(|| {
                    emitter.tick(cfg.id, dynamic_tracked, frame.captured_at, frame.captured_mono)
                });
                let counts = backend.map_or_else(EvidenceCounts::default, |backend| {
                    evidence_counts(
                        backend,
                        dynamic_tracks(&tracked_arc, static_marking),
                        tracked_arc.len(),
                        excluded,
                    )
                });
                let outcome = if skip_detector {
                    AnalysisOutcome::Skipped
                } else {
                    AnalysisOutcome::Success
                };
                let motion = Motion {
                    live: emitter.live_track_count(cfg.id) > 0,
                    born: decisions.iter().any(|d| matches!(d.kind, MotionKind::Born)),
                    alerts: events_to_link.len(),
                    decisions,
                };
                let analysed = evidence.analysed(
                    frame.captured_mono,
                    frame.captured_at,
                    outcome,
                    counts,
                    Some(motion),
                );
                let receipt =
                    record(&recording, cfg.id, RecordingCommand::Evidence(analysed)).await;
                // SPEC-211 — a still of this frame for the open clip, when due.
                // A controller that did not answer leaves the stills as they are.
                if let Some(receipt) = receipt {
                    clip_stills = crate::stills::follow(
                        clip_stills.take(),
                        receipt.clip.map(|c| c.clip_id),
                        &frame,
                        &store,
                        &clips_cfg.clips_dir,
                        cfg.id,
                    )
                    .await;
                }

                alerts
                    .link(&events_to_link, frame.captured_mono, frame.captured_at)
                    .await;
                alerts
                    .record_plates(plate_records, &events_to_link, Some(&frame_arc))
                    .await;

                // SPEC-088 — this frame went through the zone filters and
                // everything downstream of them, so this generation now runs
                // its zones for the request current when the frame began. A
                // frame that ended early (gate drop, detector error, source
                // rebuild) returned above without getting here.
                if let Some(request) = zone_request.filter(|r| zones_acknowledged != Some(*r)) {
                    stats.zone_application().acknowledge(
                        cfg.id,
                        zone_generation,
                        request,
                        &zone_revision,
                        chrono::Utc::now(),
                    );
                    zones_acknowledged = Some(request);
                }
                // SPEC-077 — the same frame ran the frozen parking tuple.
                if let Some(request) =
                    parking_request.filter(|r| parking_acknowledged != Some(*r))
                {
                    stats.parking_application().acknowledge(
                        cfg.id,
                        parking_generation,
                        request,
                        &parking_revision,
                        chrono::Utc::now(),
                    );
                    parking_acknowledged = Some(request);
                }

                ControlFlow::Continue(())
            }
            .instrument(frame_span)
            .await;
            if flow.is_break() {
                break;
            }
        }

        // No frame of this source will end a vehicle's wait for its plate.
        plates.settle(&alerts, true).await;

        // Inner `while let Some(frame) = rx.recv().await` ended.
        // Either the source died naturally (channel closed) or the
        // E2 hysteresis path requested a rebuild. In the rebuild
        // case the recorder has already swapped its pre-roll
        // ingester; we abort the now-stale source task, drain it,
        // and continue the outer loop to spawn a fresh source that
        // will subscribe to the new shared RGB tap. A requested stop
        // never rebuilds: it falls through to the final close below.
        source_task.0.abort();
        let _ = (&mut source_task.0).await;
        if !rebuild_source || *stop.borrow() {
            break 'outer;
        }
        }

        // A stop request is the reconciler replacing or removing this
        // generation. Ending on its own before any frame is a failure; after
        // one, nothing runs its zones any more. Said before the teardown
        // below, whose final close can wait out the recorder's drain.
        if !*stop.borrow() {
            for (registry, generation, acknowledged) in [
                (
                    stats.zone_application(),
                    zone_generation,
                    zones_acknowledged.is_some(),
                ),
                (
                    stats.parking_application(),
                    parking_generation,
                    parking_acknowledged.is_some(),
                ),
            ] {
                if acknowledged {
                    registry.stop(cfg.id, generation);
                } else if let Some(request) = registry.current_request(cfg.id, generation) {
                    registry.fail(
                        cfg.id,
                        generation,
                        request,
                        crate::zone_application::ZoneApplicationError::SupervisorExited,
                    );
                }
            }
        }

        // Pipeline ended — the controller closes any clip still open so its
        // row doesn't sit forever with NULL ended_at, and answers once it has.
        record(&recording, cfg.id, RecordingCommand::Stop).await;
        if let Some(stills) = clip_stills.take() {
            stills.finish(&store, &clips_cfg.clips_dir).await;
        }
        emitter.forget_camera(cfg.id);

        let _ = bus
            .publish(
                topic::PIPELINE_STATUS,
                &PipelineStatus {
                    camera_id: cfg.id,
                    state: PipelineState::Stopped,
                    frames_decoded: decoded,
                    frames_detected: detected,
                    last_frame_at: None,
                    last_error: None,
                },
            )
            .await;
        warn!(camera_id = cfg.id, decoded, detected, "pipeline stopped");
    }
    .instrument(span)
    .await
}

fn build_source(
    cfg: &CameraConfig,
    recorder: &Arc<dyn ClipRecorder>,
    #[cfg_attr(not(feature = "gstreamer"), allow(unused_variables))] supervisor_w: u32,
    #[cfg_attr(not(feature = "gstreamer"), allow(unused_variables))] supervisor_h: u32,
) -> Box<dyn FrameSource + Send> {
    // Prefer a frame source shared with the recorder's pre-roll
    // ingester whenever the recorder offers one. This collapses
    // what used to be two RTSP sessions per camera (one for the
    // detector's RGB feed, one for the recorder's H.264 tap) into
    // one — REQUIRED for cameras whose firmware caps concurrent
    // sessions at 1 per stream path (e.g. InSight 192.168.1.66).
    // The stub recorder (and any future non-pre-roll backend)
    // returns None here and we fall through to building a fresh
    // RtspSource as before.
    if let Some(shared) = recorder.shared_frame_source(cfg.id) {
        return shared;
    }
    match cfg.ingest.url.scheme() {
        #[cfg(feature = "gstreamer")]
        "rtsp" | "rtsps" => Box::new(crate::source::RtspSource {
            camera_id: cfg.id,
            url: cfg.ingest.url.to_string(),
            max_fps: cfg.ingest.max_fps,
            frame_width: supervisor_w,
            frame_height: supervisor_h,
            expected_codec: cfg.ingest.codec,
        }),
        // Without the `gstreamer` feature there is no real RTSP backend.
        // Refuse to silently fall back to a 640x480 black VirtualSource —
        // surface a loud error and return a FailingSource so the
        // supervisor exits instead of "running" with a fake feed. What an
        // operator sees is this ERROR, then the engine reconciler's ERROR
        // restarting the camera each periodic pass (it fails the same way
        // every time), and a camera whose frame stats — and the cloud
        // roster's `online` — report it offline, since no frame ever arrives.
        // `/api/v1/cameras` shows nothing: it returns only the stored config.
        #[cfg(not(feature = "gstreamer"))]
        "rtsp" | "rtsps" => {
            let msg = format!(
                "camera {} (host {}) requires the `gstreamer` feature; rebuild \
                 nexus-engine with `cargo build --features gstreamer,...`",
                cfg.id,
                cfg.ingest.url.host_str().unwrap_or("unknown")
            );
            error!(camera_id = cfg.id, "{}", msg);
            Box::new(crate::source::FailingSource { message: msg })
        }
        _ => Box::new(VirtualSource {
            camera_id: cfg.id,
            width: 640,
            height: 480,
            fps: if cfg.ingest.max_fps == 0 {
                5
            } else {
                cfg.ingest.max_fps
            },
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track(id: u64, is_static: bool) -> TrackedObject {
        let mut attributes = nexus_types::Attributes::new();
        if is_static {
            attributes.insert(
                nexus_tracker::STATIC_ATTRIBUTE_KEY.into(),
                serde_json::Value::Bool(true),
            );
        }
        TrackedObject {
            track_id: id,
            label: "person".into(),
            confidence: 0.9,
            bbox: BBox {
                x1: 0.0,
                y1: 0.0,
                x2: 10.0,
                y2: 10.0,
            },
            detection_bbox: None,
            age_frames: 1,
            age_ms: 0,
            attributes,
        }
    }

    fn event(n: u128) -> AlertEvent {
        AlertEvent {
            event_id: uuid::Uuid::from_u128(n),
            camera_id: 1,
            rule_id: format!("rule-{n}"),
            track_id: Some(n as u64),
            label: "person".into(),
            severity: nexus_types::Severity::Low,
            bbox: None,
            frame_id: 7,
            captured_at: chrono::Utc::now(),
            trace_id: "t".into(),
            frame_w: 0,
            frame_h: 0,
            artifacts: Default::default(),
            context: serde_json::Map::new(),
        }
    }

    /// SPEC-255: a batch can hold a suppression and the alert that replaces it.
    /// The row has to exist before it is marked, and only an alert that was
    /// recorded marks one.
    #[tokio::test]
    async fn a_suppression_is_recorded_before_an_alert_of_its_batch_replaces_it() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&nexus_config::StoreConfig {
            url: format!("sqlite:{}?mode=rwc", dir.path().join("nexus.db").display()),
            seed_from_config: false,
            duckdb_attach: false,
            duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
        })
        .await
        .unwrap();
        let cam: CameraConfig = serde_json::from_value(serde_json::json!({
            "id": 1, "name": "c", "url": "rtsp://cam.invalid/s",
        }))
        .unwrap();
        store.upsert_camera(&cam).await.unwrap();
        let store = Arc::new(store);
        let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(8));
        let recorder = crate::StubClipRecorder::new(store.clone(), dir.path().join("clips"));
        let alerts = Alerts {
            camera_id: 1,
            store: &store,
            bus: &bus,
            recorder: &recorder,
            sink_router: &crate::NoopSinkRouter,
            alert_clip_gate: &crate::NoopAlertClipScheduleGate,
            alert_clips_enabled: false,
            snapshots_dir: dir.path(),
            recording: &RecordingControl {
                tx: mpsc::channel(1).0,
                generation: 0,
            },
        };
        let suppressed = |id: u128| {
            let mut ev = event(id);
            (ev.camera_id, ev.track_id) = (1, Some(id as u64));
            ev.context
                .insert(PLATE_LIST_SUPPRESSED_KEY.into(), true.into());
            ev
        };
        let late = |id: u128, replaces: u128| {
            let mut ev = event(id);
            ev.camera_id = 1;
            let replaces = uuid::Uuid::from_u128(replaces).to_string();
            ev.context
                .insert(PLATE_LIST_SUPERSEDES_KEY.into(), replaces.into());
            ev
        };
        let finals = [1, 2].map(|track_id| TrackFinal {
            track_id,
            read: Some(nexus_rules::PlateRead {
                value: PlateListValue::Allow,
                possible: false,
                list_id: Some(uuid::Uuid::from_u128(7)),
                sighting_id: uuid::Uuid::from_u128(8),
                is_final: true,
                token_hex: "c0ffee00".repeat(8),
                key_version: 1,
                enrolled_at_ms: 0,
            }),
            in_view: false,
        });
        let batch = vec![suppressed(1), late(3, 1), suppressed(2), late(4, 2)];
        let (events, records) = part_alerts(batch, &finals, &PlateListGate::new(true));
        assert_eq!(events.len(), 2);
        // The second alert cannot be stored: its id is taken.
        store
            .record_event_and_enqueue(&late(4, 2), &[])
            .await
            .unwrap();
        let raised = alerts.raise(events, None, chrono::Utc::now()).await;
        alerts.record_plates(records, &raised, None).await;

        // No `sqlx` in this crate: the CHECK fails on any other rows.
        let by = |id: u128| uuid::Uuid::from_u128(id);
        let check = format!(
            "BEGIN; CREATE TEMP TABLE t (ok INTEGER CHECK(ok = 1)); INSERT INTO t \
             SELECT count(*) = 2 AND min(CASE event_id \
               WHEN '{}' THEN superseded_by_event_id IS '{}' \
               WHEN '{}' THEN superseded_by_event_id IS NULL \
             END) FROM plate_suppressions; DROP TABLE t;",
            by(1),
            by(3),
            by(2)
        );
        store.pool().begin_with(check).await.expect("both rows");
    }

    /// Without a static filter every track is dynamic, so the rule /
    /// sighting / motion consumers must read the frame's one tracked set
    /// rather than a per-frame copy of it.
    #[test]
    fn dynamic_tracks_borrows_when_nothing_is_filtered() {
        let tracked = vec![track(1, false), track(2, false)];
        let view: Vec<&TrackedObject> = dynamic_tracks(&tracked, false).collect();
        assert!(
            std::ptr::eq(view[0], &tracked[0]) && std::ptr::eq(view[1], &tracked[1]),
            "no filter: must borrow"
        );

        // Filter active but no track is static: nothing to drop, no copy.
        let view: Vec<&TrackedObject> = dynamic_tracks(&tracked, true).collect();
        assert!(
            std::ptr::eq(view[0], &tracked[0]) && std::ptr::eq(view[1], &tracked[1]),
            "no static track: must borrow"
        );
    }

    /// Parking-lot mode with a static track in view: the consumers must
    /// still read the frame's own moving tracks, in order, not copies.
    #[test]
    fn dynamic_tracks_borrows_the_moving_tracks_when_a_static_is_filtered() {
        let tracked = vec![track(1, false), track(2, true), track(3, false)];
        let view: Vec<&TrackedObject> = dynamic_tracks(&tracked, true).collect();
        assert_eq!(view.len(), 2);
        assert!(std::ptr::eq(view[0], &tracked[0]), "track 1 was copied");
        assert!(std::ptr::eq(view[1], &tracked[2]), "track 3 was copied");
    }

    /// A pipeline that starts with `parking_lot_mode` off builds no static
    /// filter and removes its camera's anchor file, so one the previous
    /// generation's filter saved after the mode was turned off does not
    /// outlive the restart that drops it. On, the file stays to be loaded;
    /// another camera's file is never touched; a missing one is fine.
    #[test]
    fn parking_lot_mode_off_removes_the_cameras_anchor_file() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let anchors = dir.path().join("static_objects");
        std::fs::create_dir_all(&anchors).unwrap();
        let (own, other) = (anchors.join("cam-7.json"), anchors.join("cam-8.json"));
        for (file, id) in [(&own, 7), (&other, 8)] {
            let doc = serde_json::json!({"version": 1, "camera_id": id, "anchors": []});
            std::fs::write(file, doc.to_string()).unwrap();
        }
        let cam = |on: bool| -> CameraConfig {
            serde_json::from_value(serde_json::json!({
                "id": 7, "name": "c", "url": "rtsp://cam.invalid/s", "parking_lot_mode": on,
            }))
            .expect("camera")
        };
        let build = |on: bool| {
            static_filter_for(&cam(on), StaticObjectConfig::default(), vec![], dir.path())
        };

        assert!(build(true).is_some());
        assert!(own.exists(), "on: the anchor file stays");
        assert!(build(false).is_none());
        assert!(!own.exists(), "off: the anchor file is removed");
        assert!(other.exists(), "another camera's file is untouched");
        assert!(build(false).is_none(), "an absent file is fine");
    }

    #[test]
    fn dynamic_tracks_drops_static_tracks() {
        let tracked = vec![track(1, false), track(2, true), track(3, false)];
        let ids: Vec<u64> = dynamic_tracks(&tracked, true).map(|t| t.track_id).collect();
        assert_eq!(ids, vec![1, 3]);
    }

    /// A frame's snapshots must be in flight together, but never more than
    /// the cap: each fake write parks on a cap-sized barrier, so a serial
    /// loop never gets past the first write and the timeout fails the test,
    /// and twice the cap in events only completes if the barrier is reached
    /// in cap-sized waves. No wall-clock race.
    #[tokio::test]
    async fn snapshots_for_one_frame_are_written_concurrently() {
        const N: usize = ALERT_SNAPSHOT_CONCURRENCY;
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(N));
        let in_flight = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peak = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut events: Vec<AlertEvent> = (1..=2 * N as u128).map(event).collect();
        let run = stamp_alert_snapshots(&mut events, |ev| {
            let (barrier, in_flight, peak) = (barrier.clone(), in_flight.clone(), peak.clone());
            let path = format!("/snap/{}.jpg", ev.event_id);
            async move {
                use std::sync::atomic::Ordering::SeqCst;
                peak.fetch_max(in_flight.fetch_add(1, SeqCst) + 1, SeqCst);
                barrier.wait().await;
                in_flight.fetch_sub(1, SeqCst);
                Some(path)
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), run)
            .await
            .expect("snapshot writes ran serially: the barrier was never reached by all N");
        assert_eq!(
            peak.load(std::sync::atomic::Ordering::SeqCst),
            N,
            "snapshot writes exceeded the concurrency cap"
        );
        for ev in &events {
            assert_eq!(
                ev.artifacts.snapshot.as_deref(),
                Some(format!("/snap/{}.jpg", ev.event_id).as_str()),
                "each event keeps its own snapshot path"
            );
        }
    }

    /// A failed write (None) leaves that event without a snapshot and does
    /// not disturb the others.
    #[tokio::test]
    async fn failed_snapshot_leaves_only_that_event_unstamped() {
        let mut events: Vec<AlertEvent> = (1..=3).map(event).collect();
        let fail = events[1].event_id;
        stamp_alert_snapshots(&mut events, |ev| {
            let out = (ev.event_id != fail).then(|| format!("/snap/{}.jpg", ev.event_id));
            async move { out }
        })
        .await;
        assert!(events[0].artifacts.snapshot.is_some());
        assert!(events[1].artifacts.snapshot.is_none());
        assert!(events[2].artifacts.snapshot.is_some());
    }

    /// `image`'s `JpegEncoder` asserts that the buffer is exactly `w*h*3`,
    /// and the release profile aborts on a panic, so a wrongly sized frame
    /// must lose its snapshot rather than end the engine. The padded case is
    /// GStreamer's RGB row stride at 642 px (1926 bytes of pixels in a
    /// 1928-byte row). Called directly because on the blocking pool a panic
    /// comes back as the same `None` an error does.
    #[test]
    fn a_mis_sized_frame_fails_the_snapshot_instead_of_panicking() {
        let frame = |len: usize| Frame {
            camera_id: 1,
            frame_id: 1,
            captured_at: chrono::Utc::now(),
            captured_mono: std::time::Instant::now(),
            width: 642,
            height: 361,
            format: PixelFormat::Rgb24,
            data: Arc::new(vec![0u8; len]),
            trace_id: String::new(),
        };
        let bbox = Some(BBox {
            x1: 10.0,
            y1: 10.0,
            x2: 100.0,
            y2: 100.0,
        });
        let jpeg = alert_snapshot_jpeg(&frame(642 * 361 * 3), bbox, "person", Some(0.9))
            .expect("an exact-size frame encodes");
        assert_eq!(&jpeg[..2], &[0xFF, 0xD8]);
        for len in [642 * 361 * 3 - 1, 1928 * 361] {
            assert!(
                alert_snapshot_jpeg(&frame(len), bbox, "person", Some(0.9)).is_err(),
                "{len} bytes"
            );
        }
    }

    /// Records what reached the feed: the track ids of each submit.
    #[derive(Default)]
    struct RecordingFeed(std::sync::Mutex<Vec<Vec<u64>>>);

    impl AlprFeed for RecordingFeed {
        fn submit(
            &self,
            _camera_id: CameraId,
            _frame: Arc<Frame>,
            tracked: Arc<Vec<TrackedObject>>,
        ) {
            let ids = tracked.iter().map(|t| t.track_id).collect();
            self.0.lock().unwrap().push(ids);
        }

        fn plate_states(&self, _camera_id: CameraId) -> Vec<nexus_rules::TrackPlateState> {
            Vec::new()
        }
    }

    /// Frames that leave the loop early may come without end.
    #[tokio::test]
    async fn a_deadline_that_passed_wins_over_a_frame_and_a_stop_over_both() {
        let (_frames, mut latest) = watch::channel::<Option<Frame>>(None);
        latest.mark_changed();
        let (stop_tx, mut stop) = watch::channel(false);
        let passed = Some(Instant::now());
        for _ in 0..100 {
            let wake = next_wake(&mut latest, &mut stop, passed).await;
            assert!(matches!(wake, Some(Wake::PlateDeadline)));
        }
        let wake = next_wake(&mut latest, &mut stop, None).await;
        assert!(matches!(wake, Some(Wake::Frame)));
        stop_tx.send(true).unwrap();
        assert!(next_wake(&mut latest, &mut stop, passed).await.is_none());
    }

    /// Feeds `frames` (each a list of tracks) through one camera's gate.
    fn feed_alpr(mode: nexus_config::AlprMode, frames: Vec<Vec<TrackedObject>>) -> Vec<Vec<u64>> {
        let feed = RecordingFeed::default();
        let mut gate = AlprFeedGate::new(mode);
        let frame = Arc::new(Frame {
            camera_id: 1,
            frame_id: 1,
            captured_at: chrono::Utc::now(),
            captured_mono: std::time::Instant::now(),
            width: 16,
            height: 9,
            format: PixelFormat::Rgb24,
            data: Arc::new(vec![0u8; 16 * 9 * 3]),
            trace_id: String::new(),
        });
        for tracked in frames {
            gate.feed(&feed, 1, &frame, &Arc::new(tracked));
        }
        feed.0.into_inner().unwrap()
    }

    fn parked_vehicle(id: u64) -> TrackedObject {
        TrackedObject {
            label: "vehicle.car".into(),
            ..track(id, true)
        }
    }

    #[test]
    fn alpr_mode_off_feeds_nothing() {
        let got = feed_alpr(
            nexus_config::AlprMode::Off,
            vec![vec![parked_vehicle(1)], vec![]],
        );
        assert!(got.is_empty(), "{got:?}");
    }

    #[test]
    fn alpr_shadow_feeds_a_parked_vehicle_the_static_filter_hides() {
        let tracked = vec![parked_vehicle(1), track(2, false)];
        assert_eq!(dynamic_tracks(&tracked, true).count(), 1);
        let got = feed_alpr(nexus_config::AlprMode::Shadow, vec![tracked]);
        assert_eq!(got, vec![vec![1, 2]]);
    }

    #[test]
    fn alpr_feed_gets_one_update_after_the_last_vehicle_leaves() {
        let got = feed_alpr(
            nexus_config::AlprMode::Shadow,
            vec![
                vec![track(9, false)],
                vec![parked_vehicle(1)],
                vec![parked_vehicle(1)],
                vec![track(9, false)],
                vec![track(9, false)],
                vec![],
            ],
        );
        assert_eq!(got, vec![vec![1], vec![1], vec![9]]);
    }
}
