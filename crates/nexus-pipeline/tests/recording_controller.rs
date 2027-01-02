//! SPEC-089 Task 3: each camera's recording controller alone opens, closes,
//! rotates and retries its motion clips, on timers of its own.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use futures::StreamExt;
use nexus_bus::{topic, BroadcastBus, Bus, BusExt};
use nexus_config::{
    CameraBehavior, CameraConfig, ClipsConfig, RecordingPolicyConfig, RecordingPolicyMode,
    RuleConfig, RulesBackendKind, RulesConfig, StoreConfig, TrackerBackendKind, TrackerConfig,
    UnmovedObjectConfig,
};
use nexus_inference::{Detector, InferenceError};
use nexus_pipeline::cache::LatestFrameCache;
use nexus_pipeline::supervisor::{spawn_camera, CameraHandle, SightingSchedulerConfig};
use nexus_pipeline::{
    ClipFinal, ClipHandle, ClipMeta, ClipRecorder, FrameSource, FrameSourceError,
    FrameStatsRegistry, OpenClip, RecorderError, StubClipRecorder,
};
use nexus_rules::RuleEvaluator;
use nexus_store::Store;
use nexus_tracker::build_tracker;
use nexus_types::{AlertEvent, BBox, CameraId, Detection, Frame, FrameMetadata, PixelFormat};
use parking_lot::Mutex;
use tokio::sync::mpsc;

const W: u32 = 512;
const H: u32 = 288;
const GAP_MS: u64 = 500;

fn wall_at(ms: u64) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(1_700_000_000_000 + ms as i64)
        .unwrap()
}

/// What the detector does on one frame.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    /// `n` people and `m` cars (a car fires the scenario's rule).
    See(usize, usize),
    /// The detector errors.
    Fail,
    /// The detector never answers.
    Hang,
    /// Storage panic on or off before this frame is analysed, nobody seen.
    Panic(bool),
}

/// Sends its frames one per `go`, then stays open.
struct Scripted {
    frames: Vec<Frame>,
    go: mpsc::UnboundedReceiver<()>,
}

#[async_trait]
impl FrameSource for Scripted {
    async fn run(mut self: Box<Self>, tx: mpsc::Sender<Frame>) -> Result<(), FrameSourceError> {
        for f in std::mem::take(&mut self.frames) {
            if self.go.recv().await.is_none() || tx.send(f).await.is_err() {
                return Ok(());
            }
        }
        std::future::pending().await
    }
}

/// The stub recorder, logging every call made of it. Its open clip grows
/// by `growth` bytes per size check, and the clip ids in `epoch_ended`
/// report that a stream epoch change ended their media.
struct Logged {
    stub: StubClipRecorder,
    source: Mutex<Option<Box<dyn FrameSource + Send>>>,
    calls: Mutex<Vec<String>>,
    growth: u64,
    sizes: Mutex<std::collections::HashMap<i64, u64>>,
    epoch_ended: Vec<i64>,
}

#[async_trait]
impl ClipRecorder for Logged {
    async fn open(&self, args: OpenClip) -> Result<ClipHandle, RecorderError> {
        let at = args.started_at;
        let opened = self.stub.open(args).await;
        let id = opened
            .as_ref()
            .map(|h| h.clip_id)
            .map_err(|e| e.to_string());
        self.calls.lock().push(format!("open {at} -> {id:?}"));
        opened
    }

    async fn close(&self, handle: ClipHandle, args: ClipFinal) -> Result<ClipMeta, RecorderError> {
        let at = args.ended_at;
        let closed = self.stub.close(handle, args).await;
        let discarded = closed
            .as_ref()
            .map(|m| m.discarded)
            .map_err(|e| e.to_string());
        self.calls
            .lock()
            .push(format!("close {} at {at} -> {discarded:?}", handle.clip_id));
        closed
    }

    async fn inflight_size_bytes(&self, handle: ClipHandle) -> Option<u64> {
        self.calls.lock().push(format!("size {}", handle.clip_id));
        let mut sizes = self.sizes.lock();
        let size = sizes.entry(handle.clip_id).or_default();
        *size += self.growth;
        Some(*size)
    }

    fn ended_on_epoch_change(&self, handle: ClipHandle) -> bool {
        self.epoch_ended.contains(&handle.clip_id)
    }

    fn set_panic(&self, panic: bool) {
        self.stub.set_panic(panic);
    }

    fn is_panic(&self) -> bool {
        self.stub.is_panic()
    }

    fn kind(&self) -> &'static str {
        "logged"
    }

    fn shared_frame_source(&self, _id: CameraId) -> Option<Box<dyn FrameSource + Send>> {
        self.source.lock().take()
    }
}

/// Plays a [`Step`] per frame.
struct Script {
    steps: Vec<Step>,
    recorder: Mutex<Option<Arc<Logged>>>,
    seen: Mutex<Vec<usize>>,
}

fn boxes(label: &str, n: usize, x0: f32) -> impl Iterator<Item = Detection> + '_ {
    (0..n).map(move |k| {
        let x = x0 + 24.0 * k as f32;
        Detection {
            label: label.into(),
            confidence: 0.9,
            bbox: BBox {
                x1: x,
                y1: 40.0,
                x2: x + 20.0,
                y2: 120.0,
            },
            attributes: Default::default(),
        }
    })
}

#[async_trait]
impl Detector for Script {
    async fn detect(&self, f: &Frame, _p: &[String]) -> Result<Vec<Detection>, InferenceError> {
        let i = f.frame_id as usize - 1;
        let step = self.steps[i];
        if let Step::Panic(on) = step {
            if let Some(r) = self.recorder.lock().as_ref() {
                r.set_panic(on);
            }
        }
        self.seen.lock().push(i);
        match step {
            Step::Fail => Err(InferenceError::Failed("scripted".into())),
            Step::Hang => std::future::pending().await,
            Step::Panic(_) => Ok(Vec::new()),
            Step::See(people, cars) => Ok(boxes("person", people, 8.0)
                .chain(boxes("car", cars, 300.0))
                .collect()),
        }
    }

    fn name(&self) -> &'static str {
        "script"
    }
}

struct Rig {
    handle: CameraHandle,
    recorder: Arc<Logged>,
    store: Arc<Store>,
    stats: Arc<FrameStatsRegistry>,
    detector: Arc<Script>,
    go: mpsc::UnboundedSender<()>,
    metadata: futures::stream::BoxStream<'static, FrameMetadata>,
    alerts: futures::stream::BoxStream<'static, AlertEvent>,
    _dir: tempfile::TempDir,
}

struct Setup {
    steps: Vec<Step>,
    /// Capture offset of each frame from the first, in ms.
    at_ms: Vec<u64>,
    policy: Option<RecordingPolicyConfig>,
    clips: ClipsConfig,
    growth: u64,
    epoch_ended: Vec<i64>,
}

impl Setup {
    fn new(steps: Vec<Step>) -> Self {
        let at_ms = (0..steps.len() as u64).map(|i| i * GAP_MS).collect();
        Self {
            steps,
            at_ms,
            policy: None,
            clips: ClipsConfig {
                post_roll_secs: 2,
                ..Default::default()
            },
            growth: 0,
            epoch_ended: Vec::new(),
        }
    }
}

/// A rule firing on every car, so the scenario controls its alerts.
fn car_rule() -> RuleConfig {
    RuleConfig {
        id: "car".into(),
        name: "Car".into(),
        predicate: nexus_config::RulePredicate {
            when: "object.label == 'car'".into(),
            severity: "low".into(),
        },
        gates: nexus_config::RuleGates {
            camera_filter: None,
            zones: None,
        },
        debounce: nexus_config::RuleDebounce {
            min_track_age_ms: 0,
            consecutive_frames: 1,
            cooldown_ms: 0,
            ..Default::default()
        },
        enabled: true,
        sinks: Vec::new(),
        verify: false,
        talk_down: None,
    }
}

fn camera(recording_policy: Option<RecordingPolicyConfig>) -> CameraConfig {
    CameraConfig {
        id: 1,
        name: "controller".into(),
        ingest: nexus_config::CameraIngest {
            url: url::Url::parse("virtual://local").unwrap(),
            analysis_url: None,
            enabled: true,
            max_fps: 20,
            codec: None,
        },
        detector: nexus_config::CameraDetector {
            prompts: vec!["person".into(), "car".into()],
            visual_prompts: vec![],
            model_override: None,
        },
        behavior: CameraBehavior {
            recording_policy,
            ..Default::default()
        },
        onvif: Default::default(),
        talk_down: Default::default(),
        zones: vec![],
    }
}

async fn rig(setup: Setup) -> Rig {
    let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(1024));
    let metadata = bus
        .subscribe::<FrameMetadata>(topic::FRAME_METADATA)
        .await
        .unwrap()
        .filter_map(|m| async move { m.ok() })
        .boxed();
    let alerts = bus
        .subscribe::<AlertEvent>(topic::ALERT_EVENT)
        .await
        .unwrap()
        .filter_map(|m| async move { m.ok() })
        .boxed();
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::open(&StoreConfig {
            url: format!("sqlite:{}?mode=rwc", dir.path().join("nexus.db").display()),
            seed_from_config: false,
            duckdb_attach: false,
            duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
        })
        .await
        .unwrap(),
    );
    let cam = camera(setup.policy);
    store.upsert_camera(&cam).await.unwrap();

    let mono0 = Instant::now();
    let pixels = Arc::new(vec![0u8; (W * H * 3) as usize]);
    let frames = setup
        .at_ms
        .iter()
        .enumerate()
        .map(|(i, &ms)| Frame {
            camera_id: 1,
            frame_id: i as u64 + 1,
            captured_at: wall_at(ms),
            captured_mono: mono0 + Duration::from_millis(ms),
            width: W,
            height: H,
            format: PixelFormat::Rgb24,
            data: pixels.clone(),
            trace_id: format!("frame-{i}"),
        })
        .collect();
    let (go, go_rx) = mpsc::unbounded_channel();
    let recorder = Arc::new(Logged {
        stub: StubClipRecorder::new(store.clone(), dir.path().join("clips")),
        source: Mutex::new(Some(Box::new(Scripted { frames, go: go_rx }))),
        calls: Mutex::new(Vec::new()),
        growth: setup.growth,
        sizes: Mutex::new(Default::default()),
        epoch_ended: setup.epoch_ended,
    });
    let detector = Arc::new(Script {
        steps: setup.steps,
        recorder: Mutex::new(Some(recorder.clone())),
        seen: Mutex::new(Vec::new()),
    });
    let tracker_cfg = TrackerConfig {
        backend: TrackerBackendKind::Bytetrack,
        // Scenarios hold one still person past the allowance to test rotation; the SPEC-263 filter would end it.
        unmoved_object: UnmovedObjectConfig {
            enabled: false,
            ..Default::default()
        },
        ..Default::default()
    };
    let rules = RulesConfig {
        backend: RulesBackendKind::Cel,
        ..Default::default()
    };
    let stats = Arc::new(FrameStatsRegistry::new());
    let tiling = cam.behavior.effective_tiling(512, "yolo");
    let handle = spawn_camera(
        cam,
        detector.clone(),
        None,
        Arc::from(build_tracker(&tracker_cfg)),
        tracker_cfg.annotator.clone(),
        tracker_cfg.static_object.clone(),
        tracker_cfg.unmoved_object.clone(),
        setup.clips,
        dir.path().to_path_buf(),
        Arc::new(RuleEvaluator::new(&rules, &[car_rule()]).unwrap()),
        store.clone(),
        recorder.clone(),
        bus.clone(),
        Arc::new(LatestFrameCache::new()),
        stats.clone(),
        nexus_pipeline::StaticAnchorClearRegistry::new(),
        W,
        H,
        tiling,
        Arc::new(nexus_pipeline::NoopSightingHook),
        SightingSchedulerConfig::default(),
        Vec::new(),
        Arc::new(nexus_pipeline::NoopEntityLocalPersist),
        None,
        Arc::new(nexus_pipeline::NoopSinkRouter),
        Arc::new(nexus_pipeline::NoopAlertClipScheduleGate),
    );
    Rig {
        handle,
        recorder,
        store,
        stats,
        detector,
        go,
        metadata,
        alerts,
        _dir: dir,
    }
}

impl Rig {
    /// Release frame `i` and wait until the supervisor has analysed it: its
    /// metadata is published, or, for a failed frame, its detect ran.
    async fn feed(&mut self, i: usize) {
        self.go.send(()).unwrap();
        let fails = matches!(self.detector.steps[i], Step::Fail | Step::Hang);
        tokio::time::timeout(Duration::from_secs(10), async {
            if fails {
                while !self.detector.seen.lock().contains(&i) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            } else {
                while let Some(m) = self.metadata.next().await {
                    if m.frame_id == i as u64 + 1 {
                        break;
                    }
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("frame {i} analysed within 10 s"));
    }

    fn calls(&self) -> Vec<String> {
        self.recorder.calls.lock().clone()
    }

    /// Ask the supervisor to stop and wait until it, and whatever it left
    /// recording, has ended.
    async fn stop(&self) {
        self.handle.stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(10), self.handle.stop.closed())
            .await
            .expect("the camera stops and finalizes within 10 s");
    }
}

fn opens(calls: &[String]) -> usize {
    calls.iter().filter(|c| c.starts_with("open")).count()
}

fn closes(calls: &[String]) -> usize {
    calls.iter().filter(|c| c.starts_with("close")).count()
}

/// Wait up to `secs` for `cond` on the recorder's calls.
async fn calls_until(rig: &Rig, secs: u64, cond: impl Fn(&[String]) -> bool) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let calls = rig.calls();
        if cond(&calls) || Instant::now() > deadline {
            return calls;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ---------------------------------------------------------------------------
// Detector hang: the file deadline and stop do not wait for inference.
// ---------------------------------------------------------------------------

/// R-4: a person opens a clip, then the detector never answers again. The
/// encoded stream keeps flowing, so the five-minute file deadline must still
/// rotate the clip, and a stop must still finalize it, while the analysis
/// loop is parked in `detect`. Frames 1-2 are captured just before the
/// deadline; the hang starts on frame 3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hung_detector_cannot_stop_rotation_or_stop() {
    let mut setup = Setup::new(vec![
        Step::See(1, 0),
        Step::See(1, 0),
        Step::See(1, 0),
        Step::Hang,
    ]);
    // The clip opens at 0; frames 1-3 land 4:58.5 to 4:59.5 into it, the gate's 500 ms apart.
    setup.at_ms = vec![0, 298_500, 299_000, 299_500];
    let mut rig = rig(setup).await;
    for i in 0..4 {
        rig.feed(i).await;
    }
    let calls = writes(&calls_until(&rig, 5, |c| opens(c) >= 2).await);
    assert_eq!(
        (opens(&calls), closes(&calls)),
        (2, 1),
        "the clip rotated at its deadline while inference hung: {calls:#?}"
    );
    // Rotated on the capture clock the last frame left running: 5 min after the open.
    assert!(
        calls[1].starts_with("close 1 at 2023-11-14 22:18:2"),
        "{calls:#?}"
    );
    assert!(
        calls[2].starts_with("open 2023-11-14 22:18:2"),
        "{calls:#?}"
    );

    rig.stop().await;
    let calls = writes(&rig.calls());
    assert_eq!(
        (opens(&calls), closes(&calls)),
        (2, 2),
        "the stop finalized the open clip: {calls:#?}"
    );
    assert!(calls.last().unwrap().starts_with("close 2 "), "{calls:#?}");
}

/// R-4/R-6: the five-minute file deadline is the recorder's own. Inference
/// hangs 299 s into a clip: the clip rotates at five minutes, at the same
/// instant in legacy and in shadow, however long the shadow policy waits
/// before calling analysis stale.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hang_late_in_a_clip_rotates_at_the_file_deadline_in_legacy_and_shadow() {
    let shadow = Some(RecordingPolicyConfig {
        mode: RecordingPolicyMode::Shadow,
        analysis_stale_after_ms: 60_000,
    });
    for policy in [None, shadow] {
        let mut setup = Setup::new(vec![
            Step::See(1, 0),
            Step::See(1, 0),
            Step::See(1, 0),
            Step::Hang,
        ]);
        setup.at_ms = vec![0, 298_000, 298_500, 299_000];
        setup.policy = policy;
        let mut rig = rig(setup).await;
        for i in 0..4 {
            rig.feed(i).await;
        }
        let calls = writes(&calls_until(&rig, 5, |c| opens(c) >= 2).await);
        assert_eq!(
            (opens(&calls), closes(&calls)),
            (2, 1),
            "{policy:?}: no rotation while inference hung: {calls:#?}"
        );
        // Five minutes after the open at 22:13:20, and the next file at once.
        assert!(
            calls[1].starts_with("close 1 at 2023-11-14 22:18:20"),
            "{policy:?}: {calls:#?}"
        );
        assert!(
            calls[2].starts_with("open 2023-11-14 22:18:20"),
            "{policy:?}: {calls:#?}"
        );
        rig.stop().await;
    }
}

fn observed_policy() -> Option<RecordingPolicyConfig> {
    Some(RecordingPolicyConfig {
        mode: RecordingPolicyMode::Observed,
        analysis_stale_after_ms: 10_000,
    })
}

/// R-4 through the real supervisor: a camera saved as observed records
/// degraded coverage from startup while its first analysis never returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_records_degraded_coverage_while_the_first_analysis_hangs() {
    let mut setup = Setup::new(vec![Step::Hang]);
    setup.policy = observed_policy();
    let mut rig = rig(setup).await;
    rig.feed(0).await;
    let calls = writes(&calls_until(&rig, 5, |c| opens(c) >= 1).await);
    assert_eq!((opens(&calls), closes(&calls)), (1, 0), "{calls:#?}");
    let runtime = rig.stats.recording_activity().snapshot(1, Instant::now());
    assert_eq!(
        runtime.map(|r| (r.mode, r.diagnostics.and_then(|d| d.reason))),
        Some((
            RecordingPolicyMode::Observed,
            Some(nexus_pipeline::recording_activity::RecordingReason::DegradedCoverage)
        ))
    );
    rig.stop().await;
    assert_eq!(closes(&rig.calls()), 1, "the stop finalized it");
}

/// Observed through the real supervisor: a healthy, empty scene ends the
/// startup's degraded coverage through the recovery gate and opens no
/// motion clip after it; cars then open one, linked to their alert.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_records_what_its_policy_wants_and_links_alerts() {
    let mut steps = vec![Step::See(0, 0); 16];
    steps.extend([Step::See(0, 1); 3]);
    steps.extend([Step::See(0, 0); 2]);
    let n = steps.len();
    let mut setup = Setup::new(steps);
    setup.policy = observed_policy();
    let mut rig = rig(setup).await;
    for i in 0..16 {
        rig.feed(i).await;
    }
    let quiet = writes(&rig.calls());
    assert_eq!(
        (opens(&quiet), closes(&quiet)),
        (1, 1),
        "only the startup's degraded coverage: {quiet:#?}"
    );
    for i in 16..n {
        rig.feed(i).await;
    }
    rig.stop().await;
    let calls = writes(&rig.calls());
    assert_eq!((opens(&calls), closes(&calls)), (2, 2), "{calls:#?}");
    let alert = tokio::time::timeout(Duration::from_secs(1), rig.alerts.next())
        .await
        .expect("a car alerted")
        .unwrap();
    assert_eq!(
        rig.store
            .get_event_clip_id(&alert.event_id.to_string())
            .await
            .unwrap(),
        Some(2),
        "linked to the clip the cars opened"
    );
}

/// The opens and closes, without the size checks between them.
fn writes(calls: &[String]) -> Vec<String> {
    calls
        .iter()
        .filter(|c| !c.starts_with("size"))
        .cloned()
        .collect()
}

// ---------------------------------------------------------------------------
// Legacy equivalence: the controller makes the calls the supervisor made.
// ---------------------------------------------------------------------------

/// Every branch legacy has: an open on a born track, motion rows, the
/// sampled byte cap rotating, a stream epoch ending a clip, a failed
/// detect, cars firing alerts that link and keep the clip alive, a
/// post-roll close after ByteTrack lets its lost tracks go, a storage
/// panic refusing an open until it clears, and a final post-roll close.
fn equivalence_steps() -> Vec<Step> {
    let mut s = vec![Step::See(0, 0); 3];
    s.extend([Step::See(1, 0); 72]);
    s.push(Step::Fail);
    s.extend([Step::See(1, 1); 5]);
    s.extend([Step::See(1, 0); 10]);
    s.extend([Step::See(0, 0); 45]);
    s.push(Step::Panic(true));
    s.extend([Step::See(1, 0); 4]);
    s.push(Step::Panic(false));
    s.extend([Step::See(1, 1); 2]);
    s.extend([Step::See(1, 0); 4]);
    s.extend([Step::See(0, 0); 45]);
    s
}

/// The scenario's recorder calls, then one line per clip, motion and alert row.
async fn equivalence_run(policy: Option<RecordingPolicyConfig>) -> (Vec<String>, Vec<String>) {
    let steps = equivalence_steps();
    let n = steps.len();
    let mut setup = Setup::new(steps);
    setup.policy = policy;
    setup.clips.max_clip_bytes = 25;
    setup.clips.record_motion_clip_on_alert = true;
    setup.growth = 30;
    setup.epoch_ended = vec![2];
    let mut rig = rig(setup).await;
    for i in 0..n {
        rig.feed(i).await;
    }
    rig.stop().await;
    let calls = rig.calls();
    let mut rows = Vec::new();
    for id in 1..=opens(&calls) as i64 {
        if let Some(c) = rig.store.get_clip(id).await.unwrap() {
            rows.push(format!(
                "clip {} {} {:?} {} {}x{}",
                c.id, c.started_at, c.ended_at, c.duration_ms, c.frame_width, c.frame_height
            ));
        }
    }
    let day = chrono::Duration::days(1);
    for m in rig
        .store
        .list_motion_events_for_camera(1, wall_at(0) - day, wall_at(0) + day, 100_000)
        .await
        .unwrap()
    {
        rows.push(format!(
            "motion clip={} track={} {:?} {}",
            m.clip_id, m.track_id, m.kind, m.captured_at
        ));
    }
    let mut alerts = Vec::new();
    while let Ok(Some(ev)) =
        tokio::time::timeout(Duration::from_millis(50), rig.alerts.next()).await
    {
        alerts.push(ev);
    }
    for ev in alerts {
        let clip = rig
            .store
            .get_event_clip_id(&ev.event_id.to_string())
            .await
            .unwrap();
        rows.push(format!(
            "alert {} {} clip={clip:?}",
            ev.rule_id, ev.captured_at
        ));
    }
    (calls, rows)
}

fn digest(rows: &[String]) -> String {
    use sha2::Digest;
    format!("{:x}", sha2::Sha256::digest(rows.join("\n")))
}

/// Recorded at base a3f646d, before the controller existed: the supervisor
/// made these calls and left these rows on [`equivalence_steps`].
const SUPERVISOR_CALLS: &[&str] = &[
    "open 2023-11-14 22:13:21.500 UTC -> Ok(1)",
    "size 1",
    "close 1 at 2023-11-14 22:13:51.500 UTC -> Ok(false)",
    "open 2023-11-14 22:13:51.500 UTC -> Ok(2)",
    "close 2 at 2023-11-14 22:13:52 UTC -> Ok(true)",
    "open 2023-11-14 22:13:52 UTC -> Ok(3)",
    "size 3",
    "close 3 at 2023-11-14 22:14:22 UTC -> Ok(false)",
    "open 2023-11-14 22:14:22 UTC -> Ok(4)",
    "close 4 at 2023-11-14 22:14:22.500 UTC -> Ok(true)",
    "open 2023-11-14 22:14:28.500 UTC -> Err(\"recorder is panic-paused; new clips refused\")",
    "open 2023-11-14 22:14:30.500 UTC -> Ok(5)",
    "close 5 at 2023-11-14 22:14:51 UTC -> Ok(false)",
];
const SUPERVISOR_ROWS: (usize, &str) = (
    125,
    "d6b210e6f1f363a1b461a328044979456c11433f3aea4016156b0ebdda5e13b7",
);

/// Controller-driven legacy, the default, makes the calls the supervisor's
/// loop made, at the same capture times, and leaves the same clip, motion
/// and alert-link rows. Shadow does too: only diagnostics differ.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn controller_driven_legacy_matches_the_supervisor_it_replaced() {
    for policy in [
        None,
        Some(RecordingPolicyConfig {
            mode: RecordingPolicyMode::Shadow,
            analysis_stale_after_ms: 10_000,
        }),
    ] {
        let (calls, rows) = equivalence_run(policy).await;
        assert_eq!(calls, SUPERVISOR_CALLS, "{policy:?}");
        assert_eq!(
            (rows.len(), digest(&rows).as_str()),
            SUPERVISOR_ROWS,
            "{policy:?}: {rows:#?}"
        );
    }
}

/// R-5: the reconciler's forced stop aborts a supervisor that cannot honour
/// a stop, here one parked in a detect while its clip is open. The
/// controller owns that clip: the bare abort makes no further decision and
/// leaves it open (process shutdown drains it), and the stop request the
/// reconciler makes finalizes it before the camera's `closed()` resolves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forced_stop_finalizes_the_clip_an_aborted_supervisor_held() {
    let mut rig = rig(Setup::new(vec![Step::See(1, 0), Step::Hang])).await;
    rig.feed(0).await;
    rig.feed(1).await;
    rig.handle.task.abort();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        writes(&rig.calls()).len(),
        1,
        "an abort alone closes nothing: {:#?}",
        rig.calls()
    );
    rig.stop().await;
    let calls = writes(&rig.calls());
    assert_eq!((opens(&calls), closes(&calls)), (1, 1), "{calls:#?}");
    assert!(calls[1].starts_with("close 1 "), "{calls:#?}");
}

// ---------------------------------------------------------------------------
// The controller on its own, against a recorder with barriers.
// ---------------------------------------------------------------------------

mod controller {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    use nexus_pipeline::recording_activity::{AnalysisOutcome, RecordingReason};
    use nexus_pipeline::recording_controller::{
        self as rc, Alert, ControllerConfig, ControllerGuard, EpochChange, EvidenceProducer,
        Motion, RecordingCommand, RecordingControl, RecordingError, RecordingReceipt,
    };
    use nexus_pipeline::recording_diagnostics::{EvidenceCounts, Transition, TransitionTrace};
    use tokio::sync::{watch, Semaphore};

    use super::*;

    const FREE: usize = 1 << 20;
    const SHORT: Duration = Duration::from_millis(200);
    const LONG: Duration = Duration::from_secs(5);

    /// Stub-backed clips whose opens and closes each wait for a permit the
    /// test hands out, logging every step. A clip has `preroll_ms` of media
    /// when it opens and gains media in real time until the source is lost.
    struct Fake {
        stub: StubClipRecorder,
        calls: Mutex<Vec<String>>,
        opens: Semaphore,
        closes: Semaphore,
        panic: AtomicBool,
        preroll_ms: u64,
        /// When the source was lost: media stops growing there.
        source_lost: Mutex<Option<tokio::time::Instant>>,
        opened: Mutex<HashMap<i64, tokio::time::Instant>>,
        epoch_ended: Mutex<Vec<i64>>,
    }

    impl Fake {
        fn calls(&self) -> Vec<String> {
            self.calls.lock().clone()
        }

        fn log(&self, call: String) {
            self.calls.lock().push(call);
        }
    }

    #[async_trait]
    impl ClipRecorder for Fake {
        async fn open(&self, args: OpenClip) -> Result<ClipHandle, RecorderError> {
            self.log("opening".into());
            self.opens.acquire().await.unwrap().forget();
            if self.panic.load(Ordering::SeqCst) {
                self.log("refused".into());
                return Err(RecorderError::Refused);
            }
            let dims = format!("{}x{}", args.frame_width, args.frame_height);
            let handle = self.stub.open(args).await?;
            self.opened
                .lock()
                .insert(handle.clip_id, tokio::time::Instant::now());
            self.log(format!("opened {} {dims}", handle.clip_id));
            Ok(handle)
        }

        async fn close(
            &self,
            handle: ClipHandle,
            args: ClipFinal,
        ) -> Result<ClipMeta, RecorderError> {
            self.log(format!("closing {}", handle.clip_id));
            self.closes.acquire().await.unwrap().forget();
            let media = self.inflight_media_ms(handle).unwrap_or(0);
            self.opened.lock().remove(&handle.clip_id);
            let meta = self.stub.close(handle, args).await;
            self.log(format!("closed {} media={}", handle.clip_id, media / 1_000));
            meta
        }

        fn inflight_media_ms(&self, handle: ClipHandle) -> Option<u64> {
            let opened = *self.opened.lock().get(&handle.clip_id)?;
            let until = self
                .source_lost
                .lock()
                .unwrap_or_else(tokio::time::Instant::now);
            Some(self.preroll_ms + until.saturating_duration_since(opened).as_millis() as u64)
        }

        fn ended_on_epoch_change(&self, handle: ClipHandle) -> bool {
            self.epoch_ended.lock().contains(&handle.clip_id)
        }

        fn set_panic(&self, panic: bool) {
            self.panic.store(panic, Ordering::SeqCst);
        }

        fn is_panic(&self) -> bool {
            self.panic.load(Ordering::SeqCst)
        }

        fn kind(&self) -> &'static str {
            "fake"
        }
    }

    struct Cam {
        control: RecordingControl,
        guard: Option<ControllerGuard>,
        stop: watch::Sender<bool>,
        rec: Arc<Fake>,
        store: Arc<Store>,
        stats: Arc<FrameStatsRegistry>,
        producer: EvidenceProducer,
        t0: Instant,
        w0: DateTime<Utc>,
        _dir: tempfile::TempDir,
    }

    fn config(policy: Option<RecordingPolicyConfig>) -> ControllerConfig {
        ControllerConfig {
            camera_id: 1,
            generation: 6,
            policy,
            policy_revision: "rev-start".into(),
            tracker: "bytetrack".into(),
            post_roll_secs: 1,
            pre_roll_secs: 0,
            max_clip_bytes: 0,
            record_motion_clip_on_alert: true,
            frame_width: W,
            frame_height: H,
        }
    }

    fn shadow(stale_after_ms: u64) -> ControllerConfig {
        config(Some(RecordingPolicyConfig {
            mode: RecordingPolicyMode::Shadow,
            analysis_stale_after_ms: stale_after_ms,
        }))
    }

    fn observed(post_roll_secs: u32) -> ControllerConfig {
        ControllerConfig {
            post_roll_secs,
            ..config(Some(RecordingPolicyConfig {
                mode: RecordingPolicyMode::Observed,
                analysis_stale_after_ms: 1_000,
            }))
        }
    }

    /// `gate_opens` / `gate_closes`: those calls wait for permits.
    async fn cam(
        cfg: ControllerConfig,
        preroll_ms: u64,
        gate_opens: bool,
        gate_closes: bool,
    ) -> Cam {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!("sqlite:{}?mode=rwc", dir.path().join("nexus.db").display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
            })
            .await
            .unwrap(),
        );
        store
            .upsert_camera(&super::camera(cfg.policy))
            .await
            .unwrap();
        let rec = Arc::new(Fake {
            stub: StubClipRecorder::new(store.clone(), dir.path().join("clips")),
            calls: Mutex::new(Vec::new()),
            opens: Semaphore::new(if gate_opens { 0 } else { FREE }),
            closes: Semaphore::new(if gate_closes { 0 } else { FREE }),
            panic: AtomicBool::new(false),
            preroll_ms,
            source_lost: Mutex::new(None),
            opened: Mutex::new(HashMap::new()),
            epoch_ended: Mutex::new(Vec::new()),
        });
        let stats = Arc::new(FrameStatsRegistry::new());
        let (stop, stop_rx) = watch::channel(false);
        let (control, guard) = rc::spawn(cfg, rec.clone(), store.clone(), stats.clone(), stop_rx);
        let producer = guard.evidence_producer();
        Cam {
            control,
            guard: Some(guard),
            stop,
            rec,
            store,
            stats,
            producer,
            t0: Instant::now(),
            w0: Utc::now(),
            _dir: dir,
        }
    }

    /// A live track, `born` on this frame or not.
    fn live(born: bool) -> Motion {
        Motion {
            live: true,
            born,
            ..Motion::default()
        }
    }

    fn quiet() -> Motion {
        Motion::default()
    }

    impl Cam {
        fn clock(&self, ms: u64) -> (Instant, DateTime<Utc>) {
            (
                self.t0 + Duration::from_millis(ms),
                self.w0 + chrono::Duration::milliseconds(ms as i64),
            )
        }

        fn elapsed_ms(&self) -> u64 {
            self.t0.elapsed().as_millis() as u64
        }

        async fn send(
            &self,
            command: RecordingCommand,
            timeout: Duration,
        ) -> Result<RecordingReceipt, RecordingError> {
            self.control.request(command, timeout).await
        }

        /// Frame `ms` arrives, then its analysis: `observed` qualifying
        /// objects and legacy's view of its motion.
        async fn frame_within(
            &mut self,
            ms: u64,
            outcome: AnalysisOutcome,
            observed: u32,
            motion: Motion,
            timeout: Duration,
        ) -> Result<RecordingReceipt, RecordingError> {
            let (mono, wall) = self.clock(ms);
            let arrived = self.producer.arrived(mono, wall);
            self.send(RecordingCommand::Evidence(arrived), timeout)
                .await?;
            let counts = EvidenceCounts {
                observed,
                ..EvidenceCounts::default()
            };
            let analysed = self
                .producer
                .analysed(mono, wall, outcome, counts, Some(motion));
            self.send(RecordingCommand::Evidence(analysed), timeout)
                .await
        }

        /// Frame `ms` arrives (acknowledged within [`LONG`]), then its empty
        /// successful analysis is sent within `timeout`. Returns the instant
        /// the arrival was acknowledged: the controller's clock reached `ms`
        /// by then and runs on in real time, so at any later instant `r` it
        /// shows at least `ms + (r - acknowledged)`.
        async fn arrive_then_analyse(
            &mut self,
            ms: u64,
            motion: Motion,
            timeout: Duration,
        ) -> (Instant, Result<RecordingReceipt, RecordingError>) {
            let (mono, wall) = self.clock(ms);
            let arrived = self.producer.arrived(mono, wall);
            self.send(RecordingCommand::Evidence(arrived), LONG)
                .await
                .unwrap();
            let acknowledged = Instant::now();
            let analysed = self.producer.analysed(
                mono,
                wall,
                AnalysisOutcome::Success,
                EvidenceCounts::default(),
                Some(motion),
            );
            let receipt = self
                .send(RecordingCommand::Evidence(analysed), timeout)
                .await;
            (acknowledged, receipt)
        }

        async fn frame(&mut self, ms: u64, motion: Motion) -> RecordingReceipt {
            self.frame_within(ms, AnalysisOutcome::Success, 0, motion, LONG)
                .await
                .unwrap()
        }

        /// A successful analysis captured now, with `observed` qualifying objects.
        async fn now(&mut self, outcome: AnalysisOutcome, observed: u32) -> RecordingReceipt {
            let ms = self.elapsed_ms();
            self.frame_within(ms, outcome, observed, quiet(), LONG)
                .await
                .unwrap()
        }

        async fn alert(&self, ms: u64, event_id: &str) -> RecordingReceipt {
            let (captured_mono, captured_at) = self.clock(ms);
            let alert = Alert {
                event_ids: vec![event_id.into()],
                captured_mono,
                captured_at,
            };
            self.send(RecordingCommand::Alert(alert), LONG)
                .await
                .unwrap()
        }

        async fn link(&self, event_id: &str) -> RecordingReceipt {
            self.send(RecordingCommand::Link(vec![event_id.into()]), LONG)
                .await
                .unwrap()
        }

        async fn event(&self, ms: u64) -> String {
            let ev = AlertEvent {
                event_id: uuid::Uuid::from_u128(u128::from(ms) + 1),
                camera_id: 1,
                rule_id: "car".into(),
                track_id: Some(1),
                label: "car".into(),
                severity: nexus_types::Severity::Low,
                bbox: None,
                frame_id: 1,
                captured_at: self.clock(ms).1,
                trace_id: "t".into(),
                frame_w: W,
                frame_h: H,
                artifacts: Default::default(),
                context: serde_json::Map::new(),
            };
            self.store
                .record_event_and_enqueue_classified(&ev, &[], true)
                .await
                .unwrap();
            ev.event_id.to_string()
        }

        async fn linked(&self, event_id: &str) -> Option<i64> {
            self.store.get_event_clip_id(event_id).await.unwrap()
        }

        /// Wait up to `secs` for the recorder to log a call starting `call`.
        async fn until(&self, secs: u64, call: &str) -> Vec<String> {
            let deadline = Instant::now() + Duration::from_secs(secs);
            loop {
                let calls = self.rec.calls();
                if calls.iter().any(|c| c.starts_with(call)) {
                    return calls;
                }
                assert!(Instant::now() < deadline, "no {call:?} in {calls:#?}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        /// Healthy empty analyses every 200 ms until the recorder logs a
        /// call starting `call`.
        async fn analysing_until(&mut self, secs: u64, call: &str) {
            let deadline = Instant::now() + Duration::from_secs(secs);
            while !self.rec.calls().iter().any(|c| c.starts_with(call)) {
                assert!(
                    Instant::now() < deadline,
                    "no {call:?} in {:#?}",
                    self.rec.calls()
                );
                self.now(AnalysisOutcome::Success, 0).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }

        /// Successes every 200 ms until the recovery gate (three passes
        /// over two seconds) has passed.
        async fn healthy(&mut self) {
            for _ in 0..12 {
                self.now(AnalysisOutcome::Success, 0).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }

        fn runtime(
            &self,
        ) -> Option<nexus_pipeline::recording_diagnostics::RecordingActivityRuntime> {
            self.stats.recording_activity().snapshot(1, Instant::now())
        }

        async fn stop(&self) -> RecordingReceipt {
            let receipt = self.send(RecordingCommand::Stop, LONG).await.unwrap();
            tokio::time::timeout(LONG, self.stop.closed())
                .await
                .expect("the controller ends after its stop");
            receipt
        }
    }

    /// SPEC-255: an event that is a record and no alert is linked to the clip
    /// that is open, and opens none, under either policy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_linked_record_joins_an_open_clip_and_opens_none() {
        for mut c in [
            cam(config(None), 0, false, false).await,
            observed_and_quiet(2, 0).await,
        ] {
            let t = c.elapsed_ms();
            c.frame(t, quiet()).await;
            let early = c.event(t).await;
            let calls = c.rec.calls();
            assert!(c.link(&early).await.clip.is_none());
            assert_eq!(c.rec.calls(), calls);

            let alert = c.event(t + 1).await;
            let alerts = Motion {
                alerts: 1,
                ..quiet()
            };
            c.frame(t + 1, alerts).await;
            let clip = clip_id(&c.alert(t + 1, &alert).await);
            assert!(clip.is_some());
            let record = c.event(t + 2).await;
            c.link(&record).await;
            assert_eq!(c.linked(&record).await, clip);
            assert_eq!(c.linked(&early).await, None);
            c.stop().await;
        }
    }

    /// The shadow policy's reason, whether it would record, and whether its
    /// trace has a gap.
    fn proposed(c: &Cam) -> Option<(Option<RecordingReason>, bool, bool)> {
        c.runtime()
            .and_then(|r| r.diagnostics)
            .map(|d| (d.reason, d.shadow_open, d.trace_incomplete))
    }

    /// R-4/R-6: shadow proposes what observed would do, on its own clock. A
    /// first analysis that never returns is degraded coverage from the frame
    /// that arrived; a healthy, quiet camera whose detector then hangs is
    /// proposed degraded once analysis goes stale. Legacy writes nothing and
    /// the trace has no gap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shadow_proposes_degraded_coverage_when_analysis_hangs() {
        let mut c = cam(shadow(1_000), 0, false, false).await;
        let (mono, wall) = c.clock(0);
        let arrived = c.producer.arrived(mono, wall);
        c.send(RecordingCommand::Evidence(arrived), LONG)
            .await
            .unwrap();
        assert_eq!(
            proposed(&c),
            Some((Some(RecordingReason::DegradedCoverage), true, false)),
            "the first analysis is still pending"
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while proposed(&c) != Some((Some(RecordingReason::Quiet), false, false)) {
            assert!(Instant::now() < deadline, "{:#?}", c.runtime());
            c.now(AnalysisOutcome::Success, 0).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        // The detector hangs: no evidence at all from here.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(
            proposed(&c),
            Some((Some(RecordingReason::DegradedCoverage), true, false)),
            "stale analysis is proposed as degraded coverage"
        );
        assert!(c.rec.calls().is_empty(), "legacy recorded nothing");
    }

    /// R-4: freshness is judged when the controller uses the evidence, not
    /// when its frame was captured. A frame whose analysis takes 1.5 s under
    /// a 1 s stale deadline cannot end degraded coverage, though the success
    /// run it extends met the recovery gate long before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn evidence_consumed_after_the_stale_deadline_is_stale() {
        let mut c = cam(shadow(1_000), 0, false, false).await;
        let deadline = Instant::now() + Duration::from_secs(10);
        while proposed(&c) != Some((Some(RecordingReason::Quiet), false, false)) {
            assert!(Instant::now() < deadline, "{:#?}", c.runtime());
            c.now(AnalysisOutcome::Success, 0).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let (mono, wall) = c.clock(c.elapsed_ms());
        let arrived = c.producer.arrived(mono, wall);
        c.send(RecordingCommand::Evidence(arrived), LONG)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let analysed = c.producer.analysed(
            mono,
            wall,
            AnalysisOutcome::Success,
            EvidenceCounts::default(),
            Some(quiet()),
        );
        c.send(RecordingCommand::Evidence(analysed), LONG)
            .await
            .unwrap();
        assert_eq!(
            proposed(&c),
            Some((Some(RecordingReason::DegradedCoverage), true, false)),
            "1.5 s old when used"
        );
    }

    /// Codex review 4, item 2, through the controller: its wall clock is
    /// re-anchored to each frame's own capture wall clock. After a +60 s
    /// correction on a frame analysed late (the controller's clock already
    /// past it), the next transition (evidence-driven, at that frame's
    /// capture) and the stale-driven one after it (at the controller's now)
    /// both read the corrected wall clock.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wall_clock_correction_reaches_the_next_transitions() {
        use RecordingReason::{Activity, DegradedCoverage, Quiet};
        let mut c = cam(shadow(1_000), 0, false, false).await;
        let deadline = Instant::now() + Duration::from_secs(10);
        while proposed(&c) != Some((Some(Quiet), false, false)) {
            assert!(Instant::now() < deadline, "{:#?}", c.runtime());
            c.now(AnalysisOutcome::Success, 0).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let (mono, wall) = c.clock(c.elapsed_ms() - 100);
        let corrected = wall + chrono::Duration::seconds(60);
        let counts = EvidenceCounts {
            observed: 1,
            ..EvidenceCounts::default()
        };
        let arrived = c.producer.arrived(mono, corrected);
        let analysed = c.producer.analysed(
            mono,
            corrected,
            AnalysisOutcome::Success,
            counts,
            Some(quiet()),
        );
        for e in [arrived, analysed] {
            c.send(RecordingCommand::Evidence(e), LONG).await.unwrap();
        }
        // No more evidence: stale after 1 s.
        while proposed(&c) != Some((Some(DegradedCoverage), true, false)) {
            assert!(Instant::now() < deadline, "{:#?}", c.runtime());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let trace = c
            .stats
            .recording_activity()
            .trace(1, Instant::now(), Utc::now())
            .unwrap();
        // Wall clock minus policy clock: constant until the correction.
        let offset = |t: &Transition| (t.wall_at - c.w0).num_milliseconds() - t.at_ms as i64;
        let n = trace.transitions.len();
        let [before, next, stale] = &trace.transitions[n - 3..] else {
            unreachable!()
        };
        assert_eq!(
            (before.reason, next.reason, stale.reason),
            (Quiet, Activity, DegradedCoverage),
            "{trace:#?}"
        );
        for t in [next, stale] {
            let moved = offset(t) - offset(before);
            assert!((moved - 60_000).abs() <= 5, "moved {moved} ms: {trace:#?}");
        }
    }

    /// R-4: a live stale-deadline change (10 s to 5 s) reaches the analysis
    /// side too. A success run proven under 10 s, even one in flight across
    /// the change, cannot end the new policy's degraded coverage, and after
    /// a six-second analysis gap one success cannot either: each needs three
    /// passes over two seconds under 5 s.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_live_stale_deadline_change_needs_the_recovery_gate_again() {
        use RecordingReason::{Activity, DegradedCoverage, Quiet};
        fn reason(c: &Cam) -> Option<RecordingReason> {
            proposed(c).and_then(|(reason, _, _)| reason)
        }
        async fn at(c: &mut Cam, ms: u64) -> Option<RecordingReason> {
            c.frame(ms, quiet()).await;
            reason(c)
        }
        let mut c = cam(shadow(10_000), 0, false, false).await;
        for ms in [0, 1_000, 2_000] {
            c.frame(ms, quiet()).await;
        }
        assert_eq!(at(&mut c, 3_000).await, Some(Quiet), "healthy under 10 s");

        let (mono, wall) = c.clock(4_000);
        let arrived = c.producer.arrived(mono, wall);
        let in_flight = c.producer.analysed(
            mono,
            wall,
            AnalysisOutcome::Success,
            EvidenceCounts::default(),
            Some(quiet()),
        );
        c.send(
            RecordingCommand::PolicyChanged(shadow(5_000).policy, "rev-5s".into()),
            LONG,
        )
        .await
        .unwrap();
        for e in [arrived, in_flight] {
            c.send(RecordingCommand::Evidence(e), LONG).await.unwrap();
        }
        assert_eq!(
            reason(&c),
            Some(DegradedCoverage),
            "a 10 s proof ends nothing"
        );
        assert_eq!(at(&mut c, 5_000).await, Some(DegradedCoverage));
        assert_eq!(at(&mut c, 6_000).await, Some(DegradedCoverage));
        assert_eq!(
            at(&mut c, 7_000).await,
            Some(Activity),
            "the gate under 5 s"
        );
        assert_eq!(at(&mut c, 8_000).await, Some(Quiet));

        let (mono, wall) = c.clock(14_000);
        let arrived = c.producer.arrived(mono, wall);
        c.send(RecordingCommand::Evidence(arrived), LONG)
            .await
            .unwrap();
        assert_eq!(reason(&c), Some(DegradedCoverage), "6 s is stale under 5 s");
        let analysed = c.producer.analysed(
            mono,
            wall,
            AnalysisOutcome::Success,
            EvidenceCounts::default(),
            Some(quiet()),
        );
        c.send(RecordingCommand::Evidence(analysed), LONG)
            .await
            .unwrap();
        assert_eq!(
            reason(&c),
            Some(DegradedCoverage),
            "one success after the gap"
        );
        assert_eq!(at(&mut c, 15_000).await, Some(DegradedCoverage));
        assert_eq!(at(&mut c, 16_000).await, Some(Activity), "the gate again");
    }

    /// R-6: a live policy change mid-minute keeps what the earlier policy
    /// counted in that minute: each revision's minute is a row of its own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_policy_change_keeps_the_earlier_policys_minute() {
        let mut c = cam(shadow(1_000), 0, false, false).await;
        c.frame(0, quiet()).await;
        c.frame(500, quiet()).await;
        c.send(
            RecordingCommand::PolicyChanged(shadow(2_000).policy, "rev-2".into()),
            LONG,
        )
        .await
        .unwrap();
        c.frame(1_000, quiet()).await;
        c.stop().await;
        let minutes = c.store.list_recording_activity_minutes(1).await.unwrap();
        let kept: Vec<_> = minutes
            .iter()
            .map(|m| (m.minute, m.policy_revision.as_str()))
            .collect();
        assert_eq!(kept, [(0, "rev-start"), (0, "rev-2")], "{minutes:#?}");
    }

    /// Each minute row: its index, legacy-closed time under `reason`, and
    /// whether the trace had a gap.
    async fn minute_ms(c: &Cam, reason: &str) -> Vec<(i64, u64, bool)> {
        let minutes = c.store.list_recording_activity_minutes(1).await.unwrap();
        minutes
            .iter()
            .map(|m| {
                let counters: serde_json::Value = serde_json::from_str(&m.counters_json).unwrap();
                (
                    m.minute,
                    counters["elapsed"]["legacy_closed"][reason]
                        .as_u64()
                        .unwrap(),
                    counters["trace_incomplete"].as_bool().unwrap(),
                )
            })
            .collect()
    }

    /// Codex review 6: a qualifying frame captured at 59.5 s finishes
    /// analysis at 61 s, after the controller's clock passed the minute's
    /// end; an empty frame captured at 60.5 s, used at 62 s, closes it
    /// under 1 s of post-roll. The minute is cut on evidence, not on the
    /// controller's clock, so all of [59.5, 60.5 s) is credited at capture
    /// time, half to each minute, and the trace has no gap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lagged_window_across_a_minute_is_credited_at_capture() {
        use RecordingReason::{Activity, Quiet};
        let mut c = cam(shadow(10_000), 0, false, false).await;
        for ms in (0..=59_000).step_by(1_000) {
            c.frame(ms, quiet()).await;
        }
        let person = EvidenceCounts {
            observed: 1,
            ..EvidenceCounts::default()
        };
        for (captured, counts, analysis_ms) in [
            (59_500, person, 1_500),
            (60_500, EvidenceCounts::default(), 1_000),
        ] {
            let (mono, wall) = c.clock(captured);
            let arrived = c.producer.arrived(mono, wall);
            c.send(RecordingCommand::Evidence(arrived), LONG)
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(analysis_ms)).await;
            let analysed =
                c.producer
                    .analysed(mono, wall, AnalysisOutcome::Success, counts, Some(quiet()));
            c.send(RecordingCommand::Evidence(analysed), LONG)
                .await
                .unwrap();
        }
        let trace = c
            .stats
            .recording_activity()
            .trace(1, Instant::now(), Utc::now())
            .unwrap();
        let window: Vec<_> = trace
            .transitions
            .iter()
            .filter(|t| t.at_ms >= 59_000)
            .map(|t| (t.at_ms, t.reason))
            .collect();
        assert_eq!(window, [(59_500, Activity), (60_500, Quiet)], "{trace:#?}");
        assert!(!trace.trace_incomplete, "{trace:#?}");
        c.stop().await;
        assert_eq!(
            minute_ms(&c, "activity").await,
            [(0, 1_000 + 500, false), (1, 500, false)],
            "[2, 3 s) recovery and [59.5, 60 s), then [60, 60.5 s)"
        );
    }

    /// A long stall still writes its minute rows before any stop: analysis
    /// goes stale 1 s after the last frame (58.5 s), and the minute is cut
    /// once its end is that stale deadline behind, degraded from the stale
    /// instant.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stall_still_writes_its_minute_as_degraded() {
        let mut c = cam(shadow(1_000), 0, false, false).await;
        for ms in (0..=58_500).step_by(500) {
            c.frame(ms, quiet()).await;
        }
        // The detector hangs: nothing more arrives.
        let deadline = Instant::now() + Duration::from_secs(10);
        let rows = loop {
            let rows = minute_ms(&c, "degraded_coverage").await;
            if !rows.is_empty() {
                break rows;
            }
            assert!(Instant::now() < deadline, "no minute row during the stall");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let [(0, degraded, false)] = rows[..] else {
            panic!("{rows:?}");
        };
        // [0, 2 s) before recovery, then from the stale wake at 59.501 s.
        assert!((2_000 + 400..=2_000 + 499).contains(&degraded), "{rows:?}");
    }

    fn trace(c: &Cam) -> TransitionTrace {
        c.stats
            .recording_activity()
            .trace(1, Instant::now(), Utc::now())
            .unwrap()
    }

    /// Review 6's class at legacy's file deadline: clip 1 opened at 30 s
    /// rotates on the controller's clock at 330 s, between a qualifying
    /// frame's capture (329.5 s) and its use. The rotation changes no traced
    /// state, so it moves no traced time: the activity starts at its capture
    /// and the trace has no gap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_file_deadline_between_capture_and_use_moves_no_activity() {
        let mut c = cam(shadow(10_000), 0, false, false).await;
        for ms in (0..30_000).step_by(1_000) {
            c.frame(ms, quiet()).await;
        }
        c.frame(30_000, live(true)).await;
        for ms in (31_000..=329_000).step_by(1_000) {
            c.frame(ms, live(false)).await;
        }
        let (mono, wall) = c.clock(329_500);
        let arrived = c.producer.arrived(mono, wall);
        c.send(RecordingCommand::Evidence(arrived), LONG)
            .await
            .unwrap();
        c.until(5, "opened 2 ").await;
        let person = EvidenceCounts {
            observed: 1,
            ..EvidenceCounts::default()
        };
        let analysed = c.producer.analysed(
            mono,
            wall,
            AnalysisOutcome::Success,
            person,
            Some(live(false)),
        );
        c.send(RecordingCommand::Evidence(analysed), LONG)
            .await
            .unwrap();
        let trace = trace(&c);
        let window: Vec<_> = trace
            .transitions
            .iter()
            .filter(|t| t.at_ms >= 329_000)
            .map(|t| (t.at_ms, t.legacy_open, t.reason))
            .collect();
        assert_eq!(
            window,
            [(329_500, true, RecordingReason::Activity)],
            "{trace:#?}"
        );
        assert!(!trace.trace_incomplete, "{trace:#?}");
    }

    /// A change that must be held is reported, inside a minute too:
    /// analysis goes stale at 4.001 s (last pass captured at 3 s), and the
    /// frame captured at 3.9 s is used just after. A person there starts
    /// activity, a failed pass degraded coverage, both at 3.9 s: neither can
    /// start before the degradation already traced, so each is held there
    /// and counted as a clock step back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_change_held_behind_a_stale_wake_is_a_reported_gap() {
        use RecordingReason::{Activity, DegradedCoverage};
        for (outcome, observed) in [(AnalysisOutcome::Success, 1), (AnalysisOutcome::Failed, 0)] {
            let mut c = cam(shadow(1_000), 0, false, false).await;
            for ms in (0..=3_000).step_by(200) {
                c.frame(ms, quiet()).await;
            }
            let (mono, wall) = c.clock(3_900);
            let arrived = c.producer.arrived(mono, wall);
            c.send(RecordingCommand::Evidence(arrived), LONG)
                .await
                .unwrap();
            // The stale wake at 4.001 s, then the pass used at about 4.2 s.
            tokio::time::sleep(Duration::from_millis(300)).await;
            let counts = EvidenceCounts {
                observed,
                ..EvidenceCounts::default()
            };
            let analysed = c
                .producer
                .analysed(mono, wall, outcome, counts, Some(quiet()));
            c.send(RecordingCommand::Evidence(analysed), LONG)
                .await
                .unwrap();
            let trace = trace(&c);
            let window: Vec<_> = trace
                .transitions
                .iter()
                .filter(|t| t.at_ms > 3_000)
                .map(|t| (t.at_ms, t.reason))
                .collect();
            match window[..] {
                [(stale, DegradedCoverage), (held, Activity)] if observed > 0 => {
                    assert!(stale >= 4_001 && held == stale, "{trace:#?}");
                }
                [(stale, DegradedCoverage)] if observed == 0 => {
                    assert!(stale >= 4_001, "{trace:#?}");
                }
                _ => panic!("{outcome:?}: {trace:#?}"),
            }
            assert!(trace.trace_incomplete, "{outcome:?}: {trace:#?}");
            assert_eq!(trace.clock_steps_back, 1, "{outcome:?}: {trace:#?}");
        }
    }

    /// Codex review 7: evidence that degrades on success is counted too.
    /// Healthy through 59 s under a 1 s stale deadline; a slow legacy open
    /// keeps the controller busy past the deadline (60.001 s) to 61.2 s, so
    /// the overdue deadline traces degraded coverage as the open ends. A
    /// success captured at 60.5 s, used at 62 s, starts a new run: analysis
    /// was not sustained from 60 s, so the state it shows at its capture is
    /// degraded, though held at 61.2 s where nothing changes. That is a
    /// reported gap, counted once, as is a failure there. With the stale
    /// wake on time, the same frames leave no gap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_broken_run_held_behind_a_late_stale_wake_is_a_reported_gap() {
        use RecordingReason::DegradedCoverage;
        for (late, outcome) in [
            (true, AnalysisOutcome::Success),
            (true, AnalysisOutcome::Failed),
            (false, AnalysisOutcome::Success),
        ] {
            let mut c = cam(shadow(1_000), 0, late, false).await;
            // An arrival moves the controller's clock to its capture, so frames
            // a stale deadline apart gave each analysis 1 ms before a stale wake.
            for ms in (0..=58_800).step_by(200) {
                c.frame(ms, quiet()).await;
            }
            // The controller's clock runs on from 59 s in real time.
            let sent = Instant::now();
            let timeout = if late { SHORT } else { LONG };
            let (t59, born) = c.arrive_then_analyse(59_000, live(true), timeout).await;
            assert_eq!(born.is_err(), late, "only the gated open is slow");
            c.until(5, "opening").await;
            // Past the 60.5 s capture: an open ending sooner judges stale before it.
            tokio::time::sleep_until((t59 + Duration::from_millis(2_200)).into()).await;
            let released = Instant::now();
            c.rec.opens.add_permits(FREE);
            let deadline = Instant::now() + LONG;
            let stale = loop {
                let at = trace(&c)
                    .transitions
                    .iter()
                    .find(|t| t.at_ms > 59_000 && t.reason == DegradedCoverage)
                    .map(|t| t.at_ms);
                if let Some(at) = at {
                    break at;
                }
                assert!(Instant::now() < deadline, "never stale: {:#?}", trace(&c));
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            // Late: blocked in the open until released, then judged at once
            // (500 ms for the open's store write under load). On time: before
            // the 60.5 s capture.
            let wake = if late {
                59_000 + ms_between(t59, released)..59_000 + ms_between(sent, released) + 500
            } else {
                60_001..60_500
            };
            assert!(wake.contains(&stale), "{late}: {wake:?} {:#?}", trace(&c));
            let (mono, wall) = c.clock(60_500);
            let arrived = c.producer.arrived(mono, wall);
            c.send(RecordingCommand::Evidence(arrived), LONG)
                .await
                .unwrap();
            tokio::time::sleep_until((t59 + Duration::from_millis(3_000)).into()).await;
            let analysed = c.producer.analysed(
                mono,
                wall,
                outcome,
                EvidenceCounts::default(),
                Some(live(false)),
            );
            c.send(RecordingCommand::Evidence(analysed), LONG)
                .await
                .unwrap();
            let trace = trace(&c);
            let window: Vec<_> = trace
                .transitions
                .iter()
                .filter(|t| t.at_ms > 59_000)
                .map(|t| (t.at_ms, t.reason))
                .collect();
            assert_eq!(window, [(stale, DegradedCoverage)], "{trace:#?}");
            assert_eq!(trace.trace_incomplete, late, "{outcome:?}: {trace:#?}");
            assert_eq!(
                trace.clock_steps_back,
                u64::from(late),
                "{outcome:?}: {trace:#?}"
            );
        }
    }

    /// Codex review 8, observed: a quiet success closes clip 2 and the
    /// close is held past the 1 s stale deadline while analysis stalls
    /// (encoded ingest goes on, so 5 s of pre-roll cannot cover a late
    /// reopen). The overdue deadline wakes the controller as the close
    /// ends: degraded coverage opens clip 3 then, not at the next recorder
    /// wake (the 10 s stall check).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_close_held_past_the_stale_deadline_reopens_as_it_ends() {
        let mut c = cam(observed(0), 5_000, false, true).await;
        c.rec.closes.add_permits(1);
        c.healthy().await;
        c.until(3, "closed 1 ").await;
        let activity = c.elapsed_ms();
        let person = c
            .frame_within(activity, AnalysisOutcome::Success, 1, quiet(), LONG)
            .await;
        assert_eq!(clip_id(&person.unwrap()), Some(2));
        // After the activity's millisecond: with no post-roll, a pass captured
        // in it still keeps the clip open.
        let ms = c.elapsed_ms().max(activity + 1);
        let (acknowledged, closing) = c.arrive_then_analyse(ms, quiet(), SHORT).await;
        assert_eq!(closing.unwrap_err(), RecordingError::Timeout(SHORT));
        c.until(5, "closing 2").await;
        // No evidence from here; the close ends 1.5 s after the quiet pass.
        tokio::time::sleep_until((acknowledged + Duration::from_millis(1_500)).into()).await;
        c.rec.closes.add_permits(FREE);
        let released = tokio::time::Instant::now();
        c.until(15, "opened 3 ").await;
        let opened = c.rec.opened.lock()[&3];
        let late = opened.saturating_duration_since(released);
        // The next unrelated wake, the 10 s stall check, is 8.5 s after the
        // release; 500 ms covers the close's and the open's store writes under load.
        assert!(
            late < Duration::from_millis(500),
            "reopened {late:?} after the close: {:#?}",
            c.rec.calls()
        );
        let reason = c.runtime().unwrap().diagnostics.unwrap().reason;
        assert_eq!(reason, Some(RecordingReason::DegradedCoverage));
        assert!(c.stop().await.clip.is_none());
    }

    /// Codex review 8 in shadow: legacy's post-roll close (frame 3.8 s) is
    /// held past the 1 s stale deadline (4.801 s) and analysis stalls. The
    /// policy goes stale as the close ends, traced at the controller's now
    /// then, not at the next unrelated wake (the minute cut at 61 s).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shadow_traces_a_stale_deadline_overdue_behind_a_close_as_it_ends() {
        use RecordingReason::DegradedCoverage;
        let mut c = cam(shadow(1_000), 0, false, true).await;
        for ms in (0..=2_400).step_by(200) {
            c.frame(ms, quiet()).await;
        }
        assert!(c.frame(2_600, live(true)).await.clip.is_some());
        for ms in (2_800..=3_600).step_by(200) {
            c.frame(ms, quiet()).await;
        }
        // The controller's clock runs on from 3.8 s in real time.
        let sent = Instant::now();
        let (acknowledged, closing) = c.arrive_then_analyse(3_800, quiet(), SHORT).await;
        assert_eq!(closing.unwrap_err(), RecordingError::Timeout(SHORT));
        c.until(5, "closing 1").await;
        tokio::time::sleep_until((acknowledged + Duration::from_millis(1_500)).into()).await;
        let released = Instant::now();
        c.rec.closes.add_permits(FREE);
        let deadline = Instant::now() + Duration::from_secs(3);
        let stale = loop {
            let at = trace(&c)
                .transitions
                .iter()
                .find(|t| t.at_ms > 3_800 && t.reason == DegradedCoverage)
                .map(|t| t.at_ms);
            if let Some(at) = at {
                break at;
            }
            assert!(Instant::now() < deadline, "never stale: {:#?}", trace(&c));
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let trace = trace(&c);
        // Blocked in the close until released, then judged at once (500 ms
        // for the close's store write under load; the minute cut is at 61 s).
        let wake =
            3_800 + ms_between(acknowledged, released)..3_800 + ms_between(sent, released) + 500;
        assert!(
            wake.contains(&stale),
            "stale at {stale}, not in {wake:?}: {trace:#?}"
        );
        let window: Vec<_> = trace
            .transitions
            .iter()
            .filter(|t| t.at_ms > 3_800)
            .map(|t| (t.at_ms, t.legacy_open, t.reason))
            .collect();
        assert_eq!(window, [(stale, false, DegradedCoverage)], "{trace:#?}");
        assert!(!trace.trace_incomplete, "{trace:#?}");
    }

    /// Observed: an alert drive is the writer's own decision, traced at
    /// the controller's now (700 ms after its frame, which took that long
    /// to analyse). The next frame, captured at 200 ms and used after the
    /// alert, would have started the activity at its capture: it is held
    /// at the alert, and the trace reports the gap rather than shortening
    /// the activity silently.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_alert_drive_between_capture_and_use_is_a_reported_gap() {
        let mut c = observed_and_quiet(1, 5_000).await;
        let t = c.elapsed_ms();
        let (mono, wall) = c.clock(t);
        let arrived = c.producer.arrived(mono, wall);
        c.send(RecordingCommand::Evidence(arrived), LONG)
            .await
            .unwrap();
        sleep_until(&c, t + 700).await;
        let analysed = c.producer.analysed(
            mono,
            wall,
            AnalysisOutcome::Success,
            EvidenceCounts::default(),
            Some(quiet()),
        );
        c.send(RecordingCommand::Evidence(analysed), LONG)
            .await
            .unwrap();
        let event = c.event(t).await;
        assert_eq!(clip_id(&c.alert(t, &event).await), Some(2));
        c.frame_within(t + 200, AnalysisOutcome::Success, 1, quiet(), LONG)
            .await
            .unwrap();
        let trace = trace(&c);
        let opened: Vec<_> = trace
            .transitions
            .iter()
            .filter(|t| t.legacy_open)
            .map(|t| (t.wall_at, t.reason))
            .collect();
        let [.., (alert_at, RecordingReason::Activity)] = opened[..] else {
            panic!("{trace:#?}");
        };
        assert!(alert_at >= c.clock(t + 700).1, "{trace:#?}");
        assert!(trace.trace_incomplete, "{trace:#?}");
        assert_eq!(trace.clock_steps_back, 1, "{trace:#?}");
    }

    /// A slow open is waited for, never raced: the frames behind it time
    /// out where their requester can see it, and the clip they then find is
    /// the one that open produced.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delayed_open_is_waited_for_by_its_one_writer() {
        let mut c = cam(config(None), 0, true, false).await;
        let slow = c
            .frame_within(0, AnalysisOutcome::Success, 1, live(true), SHORT)
            .await;
        assert_eq!(slow.unwrap_err(), RecordingError::Timeout(SHORT));
        let queued = c
            .frame_within(500, AnalysisOutcome::Success, 1, live(false), SHORT)
            .await;
        assert_eq!(queued.unwrap_err(), RecordingError::Timeout(SHORT));
        assert_eq!(c.rec.calls(), ["opening"], "one writer at a time");
        c.rec.opens.add_permits(FREE);
        let later = c.frame(1_000, live(false)).await;
        assert_eq!(later.clip.map(|h| h.clip_id), Some(1));
        assert_eq!(c.rec.calls(), ["opening", "opened 1 512x288"]);
    }

    /// A close slower than its requester stays the controller's: the
    /// requester sees a timeout, and the person who arrives meanwhile gets a
    /// new clip only once the recorder has finished the old one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_timed_out_close_keeps_the_clip_owned_until_it_ends() {
        let mut cfg = config(None);
        cfg.post_roll_secs = 0;
        let mut c = cam(cfg, 0, false, true).await;
        assert!(c.frame(0, live(true)).await.clip.is_some());
        let closing = c
            .frame_within(500, AnalysisOutcome::Success, 0, quiet(), SHORT)
            .await;
        assert_eq!(closing.unwrap_err(), RecordingError::Timeout(SHORT));
        // Someone new arrives while the recorder is still closing.
        let (mono, wall) = c.clock(1_000);
        let arrived = c.producer.arrived(mono, wall);
        let counts = EvidenceCounts::default();
        let born = c.producer.analysed(
            mono,
            wall,
            AnalysisOutcome::Success,
            counts,
            Some(live(true)),
        );
        let control = c.control.clone();
        let born = tokio::spawn(async move {
            control
                .request(RecordingCommand::Evidence(arrived), LONG)
                .await?;
            control
                .request(RecordingCommand::Evidence(born), LONG)
                .await
        });
        tokio::time::sleep(SHORT).await;
        assert_eq!(
            c.rec.calls(),
            ["opening", "opened 1 512x288", "closing 1"],
            "no second writer while the first is closing"
        );
        c.rec.closes.add_permits(FREE);
        let born = born.await.unwrap().unwrap();
        assert_eq!(born.clip.map(|h| h.clip_id), Some(2));
        assert_eq!(
            c.rec.calls(),
            [
                "opening",
                "opened 1 512x288",
                "closing 1",
                "closed 1 media=0",
                "opening",
                "opened 2 512x288",
            ]
        );
    }

    /// A command produced while a wedged close has filled the command queue
    /// times out for its requester but is not lost: the Born it carries
    /// reaches the controller once the close ends, and legacy opens a clip.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_born_sent_into_a_full_queue_still_opens_its_clip() {
        let mut cfg = config(None);
        cfg.post_roll_secs = 0;
        let mut c = cam(cfg, 0, false, true).await;
        assert!(c.frame(0, live(true)).await.clip.is_some());
        let closing = c
            .frame_within(500, AnalysisOutcome::Success, 0, quiet(), SHORT)
            .await;
        assert_eq!(closing.unwrap_err(), RecordingError::Timeout(SHORT));
        let (mono, wall) = c.clock(1_000);
        let fill: Vec<_> = (0..rc::COMMAND_CAPACITY)
            .map(|_| {
                let control = c.control.clone();
                let arrived = c.producer.arrived(mono, wall);
                tokio::spawn(async move {
                    control
                        .request(RecordingCommand::Evidence(arrived), SHORT)
                        .await
                })
            })
            .collect();
        tokio::time::sleep(SHORT / 2).await;
        let born = c.producer.analysed(
            mono,
            wall,
            AnalysisOutcome::Success,
            EvidenceCounts::default(),
            Some(live(true)),
        );
        assert_eq!(
            c.send(RecordingCommand::Evidence(born), SHORT)
                .await
                .unwrap_err(),
            RecordingError::Timeout(SHORT),
            "the queue is full behind the close"
        );
        for f in fill {
            let _ = f.await.unwrap();
        }
        c.rec.closes.add_permits(FREE);
        c.until(5, "opened 2").await;
    }

    /// A stop that lands while an open is in flight waits for it and
    /// finalizes the clip it produced before it answers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_during_an_open_finalizes_what_it_opened() {
        let mut c = cam(config(None), 0, true, false).await;
        let slow = c
            .frame_within(0, AnalysisOutcome::Success, 1, live(true), SHORT)
            .await;
        assert!(slow.is_err());
        let control = c.control.clone();
        let stop = tokio::spawn(async move { control.request(RecordingCommand::Stop, LONG).await });
        tokio::time::sleep(SHORT).await;
        assert!(!stop.is_finished(), "the stop waits for the open");
        c.rec.opens.add_permits(FREE);
        let receipt = stop.await.unwrap().unwrap();
        assert!(receipt.clip.is_none() && receipt.error.is_none());
        assert_eq!(
            c.rec.calls(),
            [
                "opening",
                "opened 1 512x288",
                "closing 1",
                "closed 1 media=0"
            ]
        );
        tokio::time::timeout(LONG, c.stop.closed()).await.unwrap();
    }

    /// The supervisor is gone mid-open (its guard dropped): the open is
    /// dropped, as an aborted caller's always was, nothing else starts, and
    /// the stop request then lets the controller end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_supervisor_gone_mid_open_drops_the_open_and_starts_nothing() {
        let mut c = cam(config(None), 0, true, false).await;
        let slow = c
            .frame_within(0, AnalysisOutcome::Success, 1, live(true), SHORT)
            .await;
        assert!(slow.is_err());
        drop(c.guard.take());
        tokio::time::sleep(SHORT).await;
        c.rec.opens.add_permits(FREE);
        tokio::time::sleep(SHORT).await;
        assert_eq!(
            c.rec.calls(),
            ["opening"],
            "the dropped open never completed"
        );
        c.stop.send(true).unwrap();
        tokio::time::timeout(LONG, c.stop.closed()).await.unwrap();
        assert_eq!(c.rec.calls(), ["opening"]);
    }

    /// A storage panic refuses the open on the receipt; once it clears the
    /// controller opens on its own clock, with no frame to prompt it, after
    /// legacy's ten-second stall.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_storage_panic_refuses_then_recovers_without_a_frame() {
        let mut c = cam(config(None), 0, false, false).await;
        c.rec.set_panic(true);
        let refused = c.frame(0, live(true)).await;
        assert_eq!(
            (refused.clip.is_none(), refused.error),
            (true, Some(RecordingError::Refused))
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            c.rec.calls(),
            ["opening", "refused"],
            "no retry while panicked"
        );
        c.rec.set_panic(false);
        let calls = c.until(13, "opened 1 512x288").await;
        assert_eq!(calls, ["opening", "refused", "opening", "opened 1 512x288"]);
    }

    /// An alert repeated (a retried command) opens one clip and links its
    /// event to it once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_duplicate_alert_opens_one_clip_and_links_to_it() {
        let mut c = cam(config(None), 0, false, false).await;
        let event = c.event(0).await;
        let motion = Motion {
            alerts: 1,
            ..quiet()
        };
        assert_eq!(c.frame(0, motion).await.clip.map(|h| h.clip_id), Some(1));
        for _ in 0..2 {
            let receipt = c.alert(0, &event).await;
            assert_eq!(
                (receipt.clip.map(|h| h.clip_id), receipt.error),
                (Some(1), None)
            );
        }
        assert_eq!(c.rec.calls(), ["opening", "opened 1 512x288"]);
        assert_eq!(c.linked(&event).await, Some(1));
    }

    /// R-5: an alert whose clip failed to open keeps its event, and the
    /// retry that opens the clip links it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_alert_during_a_failed_open_links_on_the_retry() {
        let mut c = cam(config(None), 0, false, false).await;
        let event = c.event(0).await;
        c.rec.set_panic(true);
        let alerted = Motion {
            alerts: 1,
            ..live(true)
        };
        assert!(c.frame(0, alerted).await.clip.is_none());
        let refused = c.alert(0, &event).await;
        assert!(refused.clip.is_none());
        assert_eq!(refused.error, Some(RecordingError::Refused));
        c.rec.set_panic(false);
        let retried = c.frame(500, live(false)).await;
        assert_eq!(retried.clip.map(|h| h.clip_id), Some(1));
        assert_eq!(c.linked(&event).await, Some(1), "linked on the retry");
    }

    /// R-5: an alert repeated after its clip rotated keeps its first link.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_duplicate_alert_after_rotation_keeps_its_first_link() {
        let mut c = cam(config(None), 0, false, false).await;
        let event = c.event(0).await;
        let alerted = Motion {
            alerts: 1,
            ..live(true)
        };
        assert_eq!(c.frame(0, alerted).await.clip.map(|h| h.clip_id), Some(1));
        assert_eq!(c.alert(0, &event).await.clip.map(|h| h.clip_id), Some(1));
        // Rotated with enough media to keep clip 1 (a discarded one unlinks).
        c.rec.epoch_ended.lock().push(1);
        assert_eq!(
            c.frame(4_000, live(false)).await.clip.map(|h| h.clip_id),
            Some(2),
            "rotated"
        );
        assert_eq!(c.alert(0, &event).await.clip.map(|h| h.clip_id), Some(2));
        assert_eq!(c.linked(&event).await, Some(1), "the first link stays");
    }

    /// A resize of the analysis frame and a stream epoch change each rotate
    /// the file: the next clip opens at the new size, and the alert linked
    /// to the first clip keeps its link.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resize_and_codec_epochs_rotate_the_file_and_keep_links() {
        let mut c = cam(config(None), 0, false, false).await;
        let event = c.event(0).await;
        assert!(c.frame(0, live(true)).await.clip.is_some());
        assert_eq!(c.alert(0, &event).await.clip.map(|h| h.clip_id), Some(1));
        let resized = EpochChange {
            captured_at: c.clock(4_000).1,
            frame_width: 1024,
            frame_height: 576,
        };
        let receipt = c
            .send(RecordingCommand::StreamEpochChanged(resized), LONG)
            .await
            .unwrap();
        assert!(receipt.clip.is_none(), "the resize closed the clip");
        assert_eq!(
            c.frame(4_500, live(false)).await.clip.map(|h| h.clip_id),
            Some(2)
        );
        c.rec.epoch_ended.lock().push(2);
        assert_eq!(
            c.frame(9_000, live(false)).await.clip.map(|h| h.clip_id),
            Some(3)
        );
        assert_eq!(
            c.rec.calls(),
            [
                "opening",
                "opened 1 512x288",
                "closing 1",
                "closed 1 media=0",
                "opening",
                "opened 2 1024x576",
                "closing 2",
                "closed 2 media=0",
                "opening",
                "opened 3 1024x576",
            ]
        );
        assert_eq!(c.linked(&event).await, Some(1), "rotation kept the link");
    }

    /// A command for another generation changes nothing, and its requester
    /// refuses a receipt from a generation it did not ask.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn another_generations_commands_and_replies_are_refused() {
        let c = cam(config(None), 0, false, false).await;
        let old = RecordingControl {
            tx: c.control.tx.clone(),
            generation: 5,
        };
        let (mono, wall) = c.clock(0);
        let mut producer = EvidenceProducer::new(5, None);
        let evidence = producer.analysed(
            mono,
            wall,
            AnalysisOutcome::Success,
            EvidenceCounts::default(),
            Some(live(true)),
        );
        let refused = old
            .request(RecordingCommand::Evidence(evidence), LONG)
            .await;
        assert_eq!(
            refused.unwrap_err(),
            RecordingError::StaleGeneration {
                sent: 5,
                running: 6
            }
        );
        assert!(c.rec.calls().is_empty(), "a stale command opened nothing");
        assert!(c.stop().await.clip.is_none());
    }

    /// R-4: observed records while the first analysis is still pending,
    /// leaves degraded coverage through the recovery gate, closes one
    /// post-roll after the recovery instant, and opens a new file from fresh
    /// evidence even though the tracker only reports an update.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn observed_records_before_analysis_and_reopens_on_fresh_evidence() {
        let mut c = cam(observed(1), 0, false, false).await;
        c.until(1, "opened 1 512x288").await;
        let runtime = c.runtime().expect("observed reports its runtime");
        assert_eq!(runtime.mode, RecordingPolicyMode::Observed);
        c.healthy().await;
        // The recovery window ends on the analysis frontier: keep analysing.
        c.analysing_until(3, "closed 1 ").await;
        let calls = c.rec.calls();
        assert_eq!(calls.len(), 4, "{calls:#?}");
        // The same person, re-associated: an update, never a birth.
        let receipt = c.now(AnalysisOutcome::Success, 1).await;
        assert_eq!(receipt.clip.map(|h| h.clip_id), Some(2));
        assert!(c.stop().await.clip.is_none());
    }

    /// R-4: a detector error is degraded coverage from that frame: the
    /// writer opens on the evidence that reports it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn observed_opens_at_once_on_an_explicit_failure() {
        let mut c = cam(observed(1), 0, false, false).await;
        c.healthy().await;
        c.analysing_until(3, "closed 1 ").await;
        let receipt = c.now(AnalysisOutcome::Failed, 0).await;
        assert_eq!(receipt.clip.map(|h| h.clip_id), Some(2));
        let runtime = c.runtime().unwrap();
        assert_eq!(
            runtime.diagnostics.unwrap().reason,
            Some(nexus_pipeline::recording_activity::RecordingReason::DegradedCoverage)
        );
        assert!(c.stop().await.clip.is_none());
    }

    /// With no post-roll and no pre-roll, one qualifying observation keeps
    /// its new clip until it holds three seconds of media, counted as
    /// `minimum_duration`, not activity.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_brief_observation_is_held_for_the_minimum_duration() {
        let mut c = cam(observed(0), 0, false, false).await;
        c.healthy().await;
        c.until(3, "closed 1 ").await;
        let opened = Instant::now();
        assert_eq!(
            c.now(AnalysisOutcome::Success, 1)
                .await
                .clip
                .map(|h| h.clip_id),
            Some(2)
        );
        for _ in 0..3 {
            c.now(AnalysisOutcome::Success, 0).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(
            !c.rec
                .calls()
                .iter()
                .any(|call| call.starts_with("closing 2")),
            "held, not closed: {:#?}",
            c.rec.calls()
        );
        let held = c.runtime().unwrap().diagnostics.unwrap();
        assert_eq!(
            held.reason,
            Some(nexus_pipeline::recording_activity::RecordingReason::MinimumDuration)
        );
        c.analysing_until(5, "closed 2 ").await;
        assert!(opened.elapsed() >= Duration::from_millis(2_900));
        let closed = c.rec.calls().pop().unwrap();
        assert!(
            *closed >= *"closed 2 media=3",
            "three seconds of media: {closed}"
        );
        let elapsed = c
            .runtime()
            .unwrap()
            .diagnostics
            .unwrap()
            .elapsed
            .legacy_open;
        assert!(elapsed.minimum_duration >= 2_000, "{elapsed:?}");
        assert!(elapsed.activity < 1_000, "{elapsed:?}");
    }

    /// Retained pre-roll already makes the clip long enough: it closes as
    /// soon as the activity ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn enough_pre_roll_closes_a_brief_clip_at_once() {
        let mut c = cam(observed(0), 5_000, false, false).await;
        c.healthy().await;
        c.until(3, "closed 1 ").await;
        assert!(c.now(AnalysisOutcome::Success, 1).await.clip.is_some());
        tokio::time::sleep(Duration::from_millis(50)).await;
        let receipt = c.now(AnalysisOutcome::Success, 0).await;
        assert!(receipt.clip.is_none(), "{:#?}", c.rec.calls());
        assert!(c.rec.calls().iter().any(|call| call == "closed 2 media=5"));
    }

    /// PR #406 review: the quiet frame that ends an observed clip still
    /// carries its tracks' lifecycle rows. They land on that clip before
    /// it closes, as legacy's do.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_frame_that_closes_an_observed_clip_keeps_its_motion_rows() {
        let mut c = cam(observed(0), 5_000, false, false).await;
        c.healthy().await;
        c.until(3, "closed 1 ").await;
        let opened = Instant::now();
        assert_eq!(clip_id(&c.now(AnalysisOutcome::Success, 1).await), Some(2));
        // Past the three seconds under which the stub discards a clip and its rows.
        while opened.elapsed() < Duration::from_millis(3_200) {
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(clip_id(&c.now(AnalysisOutcome::Success, 1).await), Some(2));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let ms = c.elapsed_ms();
        let died = nexus_tracker::MotionDecision {
            camera_id: 1,
            track_id: 7,
            kind: nexus_tracker::MotionKind::Died,
            captured_at: c.clock(ms).1,
            bbox: BBox {
                x1: 0.1,
                y1: 0.1,
                x2: 0.2,
                y2: 0.2,
            },
            label: "person".into(),
            confidence: 0.9,
            attributes: Default::default(),
        };
        let motion = Motion {
            decisions: vec![died],
            ..quiet()
        };
        let receipt = c
            .frame_within(ms, AnalysisOutcome::Success, 0, motion, LONG)
            .await
            .unwrap();
        assert!(receipt.clip.is_none(), "closed: {:#?}", c.rec.calls());
        let day = chrono::Duration::days(1);
        let rows: Vec<_> = c
            .store
            .list_motion_events_for_camera(1, c.w0 - day, c.w0 + day, 100)
            .await
            .unwrap()
            .into_iter()
            .map(|m| (m.clip_id, m.track_id, format!("{:?}", m.kind)))
            .collect();
        assert_eq!(
            rows,
            [(2, 7, "Died".to_owned())],
            "the closing frame's Died row is on the clip it closed"
        );
    }

    /// PR #406 review: a shadow or observed policy whose tracker has no
    /// observed/predicted contract cannot run. The camera records as legacy,
    /// fail-open, but reports no runtime rather than "legacy running", which
    /// is not what was configured. A legacy camera still reports its own,
    /// and a live change to such a policy takes that report away.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_policy_its_tracker_cannot_run_records_as_legacy_and_reports_no_runtime() {
        let unsupported = |cfg: ControllerConfig| ControllerConfig {
            tracker: "kalman".into(),
            ..cfg
        };
        for cfg in [shadow(1_000), observed(1)] {
            let mode = cfg.policy.map(|p| p.mode);
            let mut c = cam(unsupported(cfg), 0, false, false).await;
            assert_eq!(
                clip_id(&c.frame(0, live(true)).await),
                Some(1),
                "{mode:?}: legacy's birth opens the clip"
            );
            assert!(
                c.runtime().is_none(),
                "{mode:?}: no runtime, not {:?}",
                c.runtime()
            );
            c.stop().await;
        }

        let mut c = cam(unsupported(config(None)), 0, false, false).await;
        assert_eq!(clip_id(&c.frame(0, live(true)).await), Some(1));
        assert_eq!(
            c.runtime()
                .map(|r| (r.mode, r.active_clip_id, r.diagnostics.is_none())),
            Some((RecordingPolicyMode::Legacy, Some(1), true)),
            "legacy reports its minimal runtime"
        );
        let receipt = c
            .send(
                RecordingCommand::PolicyChanged(shadow(1_000).policy, "rev-2".into()),
                LONG,
            )
            .await
            .unwrap();
        assert_eq!(clip_id(&receipt), Some(1), "the clip carried on");
        assert!(
            c.runtime().is_none(),
            "the shadow it cannot run reports nothing: {:?}",
            c.runtime()
        );
        c.stop().await;
    }

    /// Observed with `post_roll_secs`, `preroll_ms` of retained media and a
    /// 10 s stale deadline, healthy and past the startup's clip.
    async fn observed_and_quiet(post_roll_secs: u32, preroll_ms: u64) -> Cam {
        let mut cfg = observed(post_roll_secs);
        cfg.policy = Some(RecordingPolicyConfig {
            mode: RecordingPolicyMode::Observed,
            analysis_stale_after_ms: 10_000,
        });
        let mut c = cam(cfg, preroll_ms, false, false).await;
        c.healthy().await;
        c.analysing_until(5, "closed 1 ").await;
        c
    }

    /// Sleep until `ms` on the test's capture clock.
    async fn sleep_until(c: &Cam, ms: u64) {
        tokio::time::sleep(Duration::from_millis(ms.saturating_sub(c.elapsed_ms()))).await;
    }

    fn ms_between(from: Instant, to: Instant) -> u64 {
        to.duration_since(from).as_millis() as u64
    }

    fn clip_id(receipt: &RecordingReceipt) -> Option<i64> {
        receipt.clip.map(|h| h.clip_id)
    }

    /// Codex reviews 4 and 5: observed judges a window on the analysis
    /// frontier. Activity at T keeps its clip until a pass captured at or
    /// after T + 1 s is used. The next frame, captured at T + 0.5 s, is
    /// analysed 1.5 s late: empty, the clip stays open (on capture time its
    /// window had not ended); with someone, the window runs from T + 0.5 s.
    /// Either way one clip, closed by the first pass captured past its end,
    /// and a frame captured before that close but used after it reopens
    /// nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn late_analysis_holds_one_clip_to_its_capture_deadline() {
        for late_observed in [0, 1] {
            let mut c = observed_and_quiet(1, 5_000).await;
            let t = c.elapsed_ms();
            let active = c
                .frame_within(t, AnalysisOutcome::Success, 1, quiet(), LONG)
                .await
                .unwrap();
            assert_eq!(clip_id(&active), Some(2));
            sleep_until(&c, t + 500).await;
            let (mono, wall) = c.clock(t + 500);
            let arrived = c.producer.arrived(mono, wall);
            c.send(RecordingCommand::Evidence(arrived), LONG)
                .await
                .unwrap();
            sleep_until(&c, t + 2_000).await;
            let counts = EvidenceCounts {
                observed: late_observed,
                ..EvidenceCounts::default()
            };
            let late =
                c.producer
                    .analysed(mono, wall, AnalysisOutcome::Success, counts, Some(quiet()));
            let receipt = c
                .send(RecordingCommand::Evidence(late), LONG)
                .await
                .unwrap();
            assert_eq!(clip_id(&receipt), Some(2), "{:#?}", c.rec.calls());
            let closed = c.now(AnalysisOutcome::Success, 0).await;
            assert!(closed.clip.is_none(), "{:#?}", c.rec.calls());
            let (mono, wall) = c.clock(t + 1_200);
            let earlier = c.producer.analysed(
                mono,
                wall,
                AnalysisOutcome::Success,
                EvidenceCounts::default(),
                Some(quiet()),
            );
            let receipt = c
                .send(RecordingCommand::Evidence(earlier), LONG)
                .await
                .unwrap();
            assert!(receipt.clip.is_none(), "{:#?}", c.rec.calls());
            let calls = c.rec.calls();
            assert_eq!(
                calls.iter().filter(|c| c.starts_with("opened ")).count(),
                2,
                "{calls:#?}"
            );
            assert!(calls.last().unwrap().starts_with("closed 2 "), "{calls:#?}");
        }
    }

    /// Codex review 5, P1 1: qualifying frames captured every 1.5 s, each
    /// analysed 1.5 s later as the next frame arrives, under 2 s of
    /// post-roll and 5 s of pre-roll. The lag never closes the window: one
    /// clip, open on every analysis, closed once a pass captured 2 s after
    /// the last person is used.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn steady_analysis_lag_records_one_clip() {
        let mut c = observed_and_quiet(2, 5_000).await;
        let start = c.elapsed_ms() + 100;
        let mut pending: Option<(Instant, DateTime<Utc>, u32)> = None;
        // Frames 0..3 see someone; 3 and 4 do not; 4's analysis closes.
        for k in 0..6u64 {
            let ms = start + 1_500 * k;
            sleep_until(&c, ms).await;
            if let Some((mono, wall, observed)) = pending.take() {
                let counts = EvidenceCounts {
                    observed,
                    ..EvidenceCounts::default()
                };
                let analysed = c.producer.analysed(
                    mono,
                    wall,
                    AnalysisOutcome::Success,
                    counts,
                    Some(quiet()),
                );
                let receipt = c
                    .send(RecordingCommand::Evidence(analysed), LONG)
                    .await
                    .unwrap();
                let open = (k < 5).then_some(2);
                assert_eq!(
                    clip_id(&receipt),
                    open,
                    "frame {}: {:#?}",
                    k - 1,
                    c.rec.calls()
                );
            }
            let (mono, wall) = c.clock(ms);
            let arrived = c.producer.arrived(mono, wall);
            c.send(RecordingCommand::Evidence(arrived), LONG)
                .await
                .unwrap();
            pending = Some((mono, wall, u32::from(k < 3)));
        }
        let calls = c.rec.calls();
        let after = calls
            .iter()
            .position(|c| c.starts_with("closed 1 "))
            .unwrap();
        assert_eq!(
            calls[after + 1..calls.len() - 1],
            ["opening", "opened 2 512x288", "closing 2"],
            "{calls:#?}"
        );
        assert!(calls.last().unwrap().starts_with("closed 2 "), "{calls:#?}");
    }

    /// Codex review 5, P1 3: an alert replayed after its clip closed is no
    /// new activity: it opens nothing and its event keeps its link. A
    /// different alert captured as early but delivered after the close is
    /// new: its activity counts from the analysis frontier, so it opens a
    /// clip that keeps a full post-roll.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replayed_alert_opens_nothing_and_a_late_new_one_keeps_its_post_roll() {
        // No pre-roll: the minimum-duration hold keeps each clip (and its link).
        let mut c = observed_and_quiet(2, 0).await;
        let t = c.elapsed_ms();
        c.frame(t, quiet()).await;
        let event = c.event(t).await;
        assert_eq!(clip_id(&c.alert(t, &event).await), Some(2));
        c.analysing_until(5, "closed 2 ").await;

        let replayed = c.alert(t, &event).await;
        assert!(replayed.clip.is_none(), "{:#?}", c.rec.calls());
        assert!(
            c.rec.calls().last().unwrap().starts_with("closed 2 "),
            "{:#?}",
            c.rec.calls()
        );
        assert_eq!(c.linked(&event).await, Some(2), "the first link stays");

        let late = c.event(t + 1).await;
        assert_eq!(clip_id(&c.alert(t, &late).await), Some(3));
        assert_eq!(c.linked(&late).await, Some(3));
        tokio::time::sleep(Duration::from_millis(500)).await;
        let held = c.now(AnalysisOutcome::Success, 0).await;
        assert_eq!(
            clip_id(&held),
            Some(3),
            "a full post-roll from the frontier"
        );
        c.analysing_until(5, "closed 3 ").await;
    }

    /// PR #406, Codex P1: the pass that ends the window also records an
    /// alert, sent as the supervisor sends a frame's alerts (its evidence
    /// counting them, then the alert naming them). The alert is activity on
    /// that frame, so the clip holding its instant stays open and the alert
    /// links to it; no second clip, which without pre-roll would start
    /// after it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_alert_on_the_pass_that_ends_the_window_links_to_the_clip_holding_it() {
        let mut c = observed_and_quiet(1, 0).await;
        let t = c.elapsed_ms();
        let active = c
            .frame_within(t, AnalysisOutcome::Success, 1, quiet(), LONG)
            .await
            .unwrap();
        assert_eq!(clip_id(&active), Some(2));
        // Media past the minimum duration: no hold keeps clip 2 open.
        tokio::time::sleep(Duration::from_millis(3_200)).await;
        let ms = c.elapsed_ms();
        let event = c.event(ms).await;
        let alerted = Motion {
            alerts: 1,
            ..quiet()
        };
        let ended = c.frame(ms, alerted).await;
        let linked = c.alert(ms, &event).await;
        assert_eq!(
            (clip_id(&ended), clip_id(&linked), c.linked(&event).await),
            (Some(2), Some(2), Some(2)),
            "{:#?}",
            c.rec.calls()
        );
        c.analysing_until(5, "closed 2 ").await;
        let calls = c.rec.calls();
        assert_eq!(
            calls.iter().filter(|c| c.starts_with("opened ")).count(),
            2,
            "{calls:#?}"
        );
        let clip = c.store.get_clip(2).await.unwrap().unwrap();
        let at = c.clock(ms).1;
        assert!(
            clip.started_at <= at && clip.ended_at.is_some_and(|end| at <= end),
            "{at} outside {clip:?}"
        );
    }

    /// A source lost before the minimum is reached ends the hold: the clip
    /// closes with the partial media it has rather than staying open.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_source_lost_during_the_hold_closes_partial_media() {
        let mut c = cam(observed(0), 1_000, false, false).await;
        c.healthy().await;
        c.until(3, "closed 1 ").await;
        *c.rec.source_lost.lock() = Some(tokio::time::Instant::now());
        assert!(c.now(AnalysisOutcome::Success, 1).await.clip.is_some());
        c.analysing_until(5, "closed 2 media=1").await;
    }

    /// Media that grew during the hold and then stopped is a lost source
    /// three seconds after it last grew, not at the five-minute rotation.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_source_lost_after_media_grew_closes_three_seconds_later() {
        let mut c = cam(observed(0), 100, false, false).await;
        c.healthy().await;
        c.until(3, "closed 1 ").await;
        assert!(c.now(AnalysisOutcome::Success, 1).await.clip.is_some());
        // Held for the minimum while its media grows by about two seconds.
        for _ in 0..9 {
            c.now(AnalysisOutcome::Success, 0).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let lost = tokio::time::Instant::now();
        *c.rec.source_lost.lock() = Some(lost);
        c.analysing_until(6, "closed 2 ").await;
        let after = lost.elapsed();
        assert!(
            (Duration::from_millis(2_900)..Duration::from_millis(4_500)).contains(&after),
            "closed {after:?} after the media stopped"
        );
        let closed = c.rec.calls().pop().unwrap();
        assert!(*closed < *"closed 2 media=3", "partial media: {closed}");
    }

    /// Rollback from observed to legacy goes through the same controller:
    /// the open clip and its alert link carry on, and legacy's post-roll
    /// closes it later.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rollback_to_legacy_keeps_the_open_clip_and_its_links() {
        let mut c = cam(observed(1), 0, false, false).await;
        c.until(1, "opened 1 512x288").await;
        let event = c.event(0).await;
        assert_eq!(
            c.alert(c.elapsed_ms(), &event)
                .await
                .clip
                .map(|h| h.clip_id),
            Some(1)
        );
        let receipt = c
            .send(
                RecordingCommand::PolicyChanged(None, "rev-legacy".into()),
                LONG,
            )
            .await
            .unwrap();
        assert_eq!(
            receipt.clip.map(|h| h.clip_id),
            Some(1),
            "the clip carried on"
        );
        assert_eq!(
            c.runtime()
                .map(|r| (r.mode, r.policy_revision, r.active_clip_id, r.diagnostics)),
            Some((
                RecordingPolicyMode::Legacy,
                "rev-legacy".into(),
                Some(1),
                None
            )),
            "legacy reports that it runs, on the clip it inherited"
        );
        // Legacy's live track holds the clip; its post-roll then closes it.
        for _ in 0..6 {
            let ms = c.elapsed_ms();
            assert_eq!(
                c.frame(ms, live(false)).await.clip.map(|h| h.clip_id),
                Some(1)
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let ms = c.elapsed_ms();
        c.frame(ms, quiet()).await;
        assert!(
            c.frame(ms + 1_000, quiet()).await.clip.is_none(),
            "legacy's post-roll closed it"
        );
        let calls = c.rec.calls();
        assert_eq!(calls[..3], ["opening", "opened 1 512x288", "closing 1"]);
        assert!(
            calls[3].starts_with("closed 1 media=") && calls.len() == 4,
            "{calls:#?}"
        );
        assert_eq!(
            c.linked(&event).await,
            Some(1),
            "the link survived the rollback"
        );
    }

    /// PR #406, Codex P1: observed closed its clip while ByteTrack still
    /// predicts a track nothing observes. Rolled back to legacy, that live
    /// track is legacy's to record: its first frame opens a clip, though the
    /// track was born long before. With no live track, nothing opens.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rollback_with_no_clip_opens_one_for_still_live_motion() {
        for still_live in [false, true] {
            let mut c = observed_and_quiet(1, 0).await;
            let t = c.elapsed_ms();
            let motion = || Motion {
                live: still_live,
                ..quiet()
            };
            assert!(
                c.frame(t, motion()).await.clip.is_none(),
                "predicted-only: {:#?}",
                c.rec.calls()
            );
            let receipt = c
                .send(
                    RecordingCommand::PolicyChanged(None, "rev-legacy".into()),
                    LONG,
                )
                .await
                .unwrap();
            assert!(receipt.clip.is_none(), "{:#?}", c.rec.calls());
            let first = c.frame(t + 200, motion()).await;
            assert_eq!(
                clip_id(&first),
                still_live.then_some(2),
                "still live: {still_live}, {:#?}",
                c.rec.calls()
            );
        }
    }

    /// R-5 across a rollback: observed's open is refused while an alert
    /// waits for it. Legacy owes the live track that open, so the alert
    /// waits on: legacy's first frame opens the clip and links it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rollback_links_the_alert_a_failed_observed_open_held() {
        let mut c = observed_and_quiet(1, 0).await;
        let t = c.elapsed_ms();
        let event = c.event(t).await;
        c.rec.set_panic(true);
        let alerted = Motion {
            alerts: 1,
            ..live(true)
        };
        let refused = c
            .frame_within(t, AnalysisOutcome::Success, 1, alerted, LONG)
            .await
            .unwrap();
        assert_eq!(
            (refused.clip.is_none(), refused.error),
            (true, Some(RecordingError::Refused))
        );
        let held = c.alert(t, &event).await;
        assert_eq!(
            (held.clip.is_none(), held.error),
            (true, Some(RecordingError::Refused))
        );
        c.send(
            RecordingCommand::PolicyChanged(None, "rev-legacy".into()),
            LONG,
        )
        .await
        .unwrap();
        c.rec.set_panic(false);
        let opened = c.frame(t + 200, live(false)).await;
        assert_eq!(clip_id(&opened), Some(2), "{:#?}", c.rec.calls());
        assert_eq!(c.linked(&event).await, Some(2), "linked on legacy's open");
    }

    /// PR #406, Codex P1: as above, but the refused open was for an
    /// alert-only frame (no live track). The failed open's demand outlives
    /// the rollback: legacy's next frame, quiet, still opens and links it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rollback_keeps_an_alert_only_failed_open_and_its_link() {
        let mut c = observed_and_quiet(1, 0).await;
        let t = c.elapsed_ms();
        let event = c.event(t).await;
        c.rec.set_panic(true);
        let alerted = Motion {
            alerts: 1,
            ..quiet()
        };
        let refused = c
            .frame_within(t, AnalysisOutcome::Success, 1, alerted, LONG)
            .await
            .unwrap();
        assert_eq!(
            (refused.clip.is_none(), refused.error),
            (true, Some(RecordingError::Refused))
        );
        let held = c.alert(t, &event).await;
        assert_eq!(
            (held.clip.is_none(), held.error),
            (true, Some(RecordingError::Refused))
        );
        c.send(
            RecordingCommand::PolicyChanged(None, "rev-legacy".into()),
            LONG,
        )
        .await
        .unwrap();
        c.rec.set_panic(false);
        let opened = c.frame(t + 200, quiet()).await;
        assert_eq!(clip_id(&opened), Some(2), "{:#?}", c.rec.calls());
        assert_eq!(c.linked(&event).await, Some(2), "linked on legacy's open");
    }

    /// PR #406, Codex P1: a legacy frame ends its post-roll while carrying
    /// an alert (alert recording off), so its close waits for the alert to
    /// link. A switch to observed lands between the two: observed now owns
    /// the close and still wants the clip, so the alert links to it and it
    /// stays open. One clip, no gap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn entering_observed_cancels_legacys_deferred_close() {
        let mut cfg = config(None);
        cfg.record_motion_clip_on_alert = false;
        let mut c = cam(cfg, 0, false, false).await;
        assert_eq!(clip_id(&c.frame(0, live(true)).await), Some(1));
        c.frame(100, quiet()).await;
        let event = c.event(1_200).await;
        let alerted = Motion {
            alerts: 1,
            ..quiet()
        };
        // Post-roll ended at 1.1 s: the close waits for this frame's alert.
        assert_eq!(clip_id(&c.frame(1_200, alerted).await), Some(1));
        let switched = c
            .send(
                RecordingCommand::PolicyChanged(observed(1).policy, "rev-observed".into()),
                LONG,
            )
            .await
            .unwrap();
        assert_eq!(clip_id(&switched), Some(1));
        let linked = c.alert(1_200, &event).await;
        assert_eq!(
            (clip_id(&linked), c.linked(&event).await),
            (Some(1), Some(1)),
            "{:#?}",
            c.rec.calls()
        );
        assert_eq!(
            c.rec.calls(),
            ["opening", "opened 1 512x288"],
            "one clip, still open"
        );
    }

    /// R-7: with `record_motion_clip_on_alert` off, an observed alert links
    /// to the clip already open but never opens or renews one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn observed_alerts_only_link_when_alert_recording_is_off() {
        let mut cfg = observed(1);
        cfg.record_motion_clip_on_alert = false;
        let mut c = cam(cfg, 0, false, false).await;
        c.until(1, "opened 1 512x288").await;
        let during = c.event(0).await;
        let receipt = c.alert(c.elapsed_ms(), &during).await;
        assert_eq!(receipt.clip.map(|h| h.clip_id), Some(1));
        c.analysing_until(5, "closed 1 ").await;
        let after = c.event(1).await;
        let receipt = c.alert(c.elapsed_ms(), &after).await;
        assert!(receipt.clip.is_none(), "{:#?}", c.rec.calls());
        let receipt = c.now(AnalysisOutcome::Success, 0).await;
        assert!(
            receipt.clip.is_none(),
            "renewed nothing: {:#?}",
            c.rec.calls()
        );
        assert_eq!(c.linked(&during).await, Some(1), "linkage kept");
        assert_eq!(c.linked(&after).await, None);
    }

    /// SPEC-089 — the runtime reports the revision of the saved policy the
    /// controller applied: the one it started with, then each live change's,
    /// including a new revision of an unchanged policy (an ABA saved between
    /// two passes), without a restart of the measurement's generation.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_runtime_reports_the_policy_revision_the_controller_applied() {
        let shadow = Some(RecordingPolicyConfig {
            mode: RecordingPolicyMode::Shadow,
            analysis_stale_after_ms: 1_000,
        });
        let c = cam(config(shadow), 0, false, false).await;
        let applied = |c: &Cam| c.runtime().map(|r| (r.mode, r.policy_revision));
        assert_eq!(
            applied(&c),
            Some((RecordingPolicyMode::Shadow, "rev-start".to_owned()))
        );
        c.send(
            RecordingCommand::PolicyChanged(shadow, "rev-aba".into()),
            LONG,
        )
        .await
        .unwrap();
        assert_eq!(
            applied(&c),
            Some((RecordingPolicyMode::Shadow, "rev-aba".to_owned()))
        );
        let observed = Some(RecordingPolicyConfig {
            mode: RecordingPolicyMode::Observed,
            analysis_stale_after_ms: 1_000,
        });
        c.send(
            RecordingCommand::PolicyChanged(observed, "rev-3".into()),
            LONG,
        )
        .await
        .unwrap();
        assert_eq!(
            applied(&c),
            Some((RecordingPolicyMode::Observed, "rev-3".to_owned())),
            "observed runs observed, under its own revision"
        );
        c.send(RecordingCommand::PolicyChanged(None, "rev-4".into()), LONG)
            .await
            .unwrap();
        assert_eq!(
            applied(&c),
            Some((RecordingPolicyMode::Legacy, "rev-4".to_owned())),
            "legacy reports the revision it applied"
        );
    }
}
