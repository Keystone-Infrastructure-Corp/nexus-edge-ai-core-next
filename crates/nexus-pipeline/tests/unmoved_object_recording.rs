//! SPEC-263, SPEC-273 never-moved filter through the real supervisor, on a camera
//! with parking-lot mode off: a scripted source and detector, the real
//! tracker, the rules and the recording controller. Each test asserts what
//! an operator gets: recordings, alerts, motion rows and the camera stats.
//!
//! The source sends a frame only once the one before it has been tracked,
//! with synthetic capture stamps one second apart, so every expectation is
//! in capture time.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use futures::StreamExt;
use nexus_bus::{topic, BroadcastBus, Bus, BusExt};
use nexus_config::{
    AlertScope, CameraBehavior, CameraConfig, ClipsConfig, RuleConfig, RuleDebounce, RuleGates,
    RulePredicate, RulesConfig, StoreConfig, TrackerConfig,
};
use nexus_inference::{Detector, InferenceError};
use nexus_pipeline::cache::LatestFrameCache;
use nexus_pipeline::supervisor::{spawn_camera, SightingSchedulerConfig};
use nexus_pipeline::{
    CameraFrameStats, ClipFinal, ClipHandle, ClipMeta, ClipRecorder, FrameSource, FrameSourceError,
    FrameStatsRegistry, OpenClip, RecorderError, StubClipRecorder,
};
use nexus_rules::RuleEvaluator;
use nexus_store::{MotionEventKind, MotionEventRow, Store};
use nexus_tracker::build_tracker;
use nexus_types::{AlertEvent, BBox, CameraId, Detection, Frame, FrameMetadata, PixelFormat};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use url::Url;

const SIZE: (u32, u32) = (512, 288);
/// The default allowance and post-roll, in capture ms.
const ALLOWANCE_MS: u64 = 120_000;
const POST_ROLL_MS: u64 = 10_000;
const TEN_MINUTES_MS: u64 = 600_000;

fn wall0() -> DateTime<Utc> {
    Utc.timestamp_millis_opt(1_700_000_000_000).unwrap()
}

/// A box the detector reports as `vehicle.car`: normalized center and size.
#[derive(Clone, Copy)]
struct Car {
    x: f32,
    y: f32,
    w: f32,
    h: f32,
}

/// A fixture the detector mislabels: the whole frame, give or take a few
/// pixels from one frame to the next.
fn fixture(k: usize) -> Car {
    let s = if k.is_multiple_of(2) { 1.0 } else { 0.985 };
    Car {
        x: 0.5,
        y: 0.5,
        w: s,
        h: s,
    }
}

/// A real car that enters at the left edge at minute five and crosses the
/// frame in 30 s, then is gone.
fn crossing(ms: u64) -> Option<Car> {
    (300_000..=330_000).contains(&ms).then(|| Car {
        x: 0.05 + (ms - 300_000) as f32 / 1000.0 * 0.03,
        y: 0.6,
        w: 0.1,
        h: 0.12,
    })
}

/// A rule on any vehicle with no cooldown. `scope` is what its alerts are
/// keyed on: the camera (the default) re-fires on every analysed frame.
fn vehicle_rule(id: &str, scope: AlertScope) -> RuleConfig {
    RuleConfig {
        id: id.into(),
        name: id.into(),
        predicate: RulePredicate {
            when: "object.label.startsWith('vehicle.')".into(),
            severity: "high".into(),
        },
        gates: RuleGates::default(),
        debounce: RuleDebounce {
            min_track_age_ms: 0,
            consecutive_frames: 1,
            cooldown_ms: 0,
            alert_scope: scope,
            ..Default::default()
        },
        enabled: true,
        sinks: Vec::new(),
        verify: false,
        talk_down: None,
    }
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

/// Hands the supervisor the scripted source and records each clip it opens.
struct Recorder {
    stub: StubClipRecorder,
    source: Mutex<Option<Box<dyn FrameSource + Send>>>,
    opened: Mutex<Vec<DateTime<Utc>>>,
    closed: Mutex<Vec<DateTime<Utc>>>,
}

#[async_trait]
impl ClipRecorder for Recorder {
    async fn open(&self, args: OpenClip) -> Result<ClipHandle, RecorderError> {
        self.opened.lock().push(args.started_at);
        self.stub.open(args).await
    }

    async fn close(&self, handle: ClipHandle, args: ClipFinal) -> Result<ClipMeta, RecorderError> {
        self.closed.lock().push(args.ended_at);
        self.stub.close(handle, args).await
    }

    fn set_panic(&self, panic: bool) {
        self.stub.set_panic(panic);
    }

    fn is_panic(&self) -> bool {
        self.stub.is_panic()
    }

    fn kind(&self) -> &'static str {
        "unmoved"
    }

    fn shared_frame_source(&self, _id: CameraId) -> Option<Box<dyn FrameSource + Send>> {
        self.source.lock().take()
    }
}

/// Reports each frame's cars as `label`; the frame index is `frame_id - 1`.
struct Cars {
    label: &'static str,
    shots: Vec<Vec<Car>>,
}

#[async_trait]
impl Detector for Cars {
    async fn detect(&self, f: &Frame, _p: &[String]) -> Result<Vec<Detection>, InferenceError> {
        let cars = self
            .shots
            .get(f.frame_id as usize - 1)
            .cloned()
            .unwrap_or_default();
        let (w, h) = (f.width as f32, f.height as f32);
        Ok(cars
            .into_iter()
            .map(|c| {
                let (cx, cy, bw, bh) = (c.x * w, c.y * h, c.w * w, c.h * h);
                Detection {
                    label: self.label.into(),
                    confidence: 0.6,
                    bbox: BBox {
                        x1: cx - bw / 2.0,
                        y1: cy - bh / 2.0,
                        x2: cx + bw / 2.0,
                        y2: cy + bh / 2.0,
                    },
                    attributes: Default::default(),
                }
            })
            .collect())
    }

    fn name(&self) -> &'static str {
        "cars"
    }
}

struct Outcome {
    alerts: Vec<AlertEvent>,
    /// Each clip's capture ms when opened and when closed; `None`: still
    /// open when the camera stopped.
    clips: Vec<(u64, Option<u64>)>,
    motion: Vec<MotionEventRow>,
    /// The camera's stats once the last frame was tracked.
    stats: CameraFrameStats,
}

impl Outcome {
    /// Motion rows of the frame-sized track, and of every other track.
    fn rows(&self, frame_sized: bool) -> Vec<&MotionEventRow> {
        self.motion
            .iter()
            .filter(|r| (r.bbox.width() > 400.0) == frame_sized)
            .collect()
    }

    /// Capture ms of the frames `rule` fired on.
    fn alerts_ms(&self, rule: &str) -> Vec<u64> {
        self.alerts
            .iter()
            .filter(|a| a.rule_id == rule)
            .map(|a| (a.frame_id - 1) * 1000)
            .collect()
    }
}

fn offset_ms(at: DateTime<Utc>) -> u64 {
    (at - wall0()).num_milliseconds() as u64
}

/// One frame a second for ten minutes, showing `cars(k, ms)` on frame `k`,
/// then a repeat of the last frame whose metadata shows every frame has been
/// handled, then stop the camera.
async fn run(
    cars: impl Fn(usize, u64) -> Vec<Car>,
    tracker_cfg: TrackerConfig,
    dir: &Path,
) -> Outcome {
    run_as("vehicle.car", cars, tracker_cfg, dir).await
}

/// The same, with the detector calling every box `label`.
async fn run_as(
    label: &'static str,
    cars: impl Fn(usize, u64) -> Vec<Car>,
    tracker_cfg: TrackerConfig,
    dir: &Path,
) -> Outcome {
    let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(1024));
    let mut metadata = bus
        .subscribe::<FrameMetadata>(topic::FRAME_METADATA)
        .await
        .expect("subscribe frame.metadata");
    let mut alerts = bus
        .subscribe::<AlertEvent>(topic::ALERT_EVENT)
        .await
        .expect("subscribe alert.event");
    let store = Arc::new(
        Store::open(&StoreConfig {
            url: format!("sqlite:{}?mode=rwc", dir.join("nexus.db").display()),
            seed_from_config: false,
            duckdb_attach: false,
            duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
        })
        .await
        .expect("open store"),
    );
    let cam = CameraConfig {
        id: 1,
        name: "unmoved".into(),
        ingest: nexus_config::CameraIngest {
            url: Url::parse("virtual://local").unwrap(),
            analysis_url: None,
            enabled: true,
            max_fps: 20,
            codec: None,
        },
        detector: nexus_config::CameraDetector {
            prompts: vec![],
            visual_prompts: vec![],
            model_override: None,
        },
        behavior: CameraBehavior {
            parking_lot_mode: false,
            ..Default::default()
        },
        onvif: Default::default(),
        talk_down: Default::default(),
        zones: vec![],
    };
    store.upsert_camera(&cam).await.expect("seed cameras row");

    let mono0 = Instant::now();
    let mut times: Vec<u64> = (0..=TEN_MINUTES_MS).step_by(1000).collect();
    let n = times.len();
    let mut shots: Vec<Vec<Car>> = times
        .iter()
        .enumerate()
        .map(|(k, &ms)| cars(k, ms))
        .collect();
    shots.push(shots[n - 1].clone());
    times.push(TEN_MINUTES_MS + 500);
    let frames: Vec<Frame> = times
        .iter()
        .enumerate()
        .map(|(k, &ms)| Frame {
            camera_id: 1,
            frame_id: k as u64 + 1,
            captured_at: wall0() + chrono::Duration::milliseconds(ms as i64),
            captured_mono: mono0 + Duration::from_millis(ms),
            width: SIZE.0,
            height: SIZE.1,
            format: PixelFormat::Rgb24,
            data: Arc::new(vec![0; (SIZE.0 * SIZE.1 * 3) as usize]),
            trace_id: format!("shot-{k}"),
        })
        .collect();
    let (go, go_rx) = mpsc::unbounded_channel();
    let recorder = Arc::new(Recorder {
        stub: StubClipRecorder::new(store.clone(), dir.join("clips")),
        source: Mutex::new(Some(Box::new(Scripted { frames, go: go_rx }))),
        opened: Mutex::new(Vec::new()),
        closed: Mutex::new(Vec::new()),
    });
    let stats = Arc::new(FrameStatsRegistry::new());
    let tiling = cam.behavior.effective_tiling(512, "yolo");
    let handle = spawn_camera(
        cam,
        Arc::new(Cars { label, shots }),
        None,
        Arc::from(build_tracker(&tracker_cfg)),
        tracker_cfg.annotator.clone(),
        tracker_cfg.static_object.clone(),
        tracker_cfg.unmoved_object.clone(),
        ClipsConfig::default(),
        dir.to_path_buf(),
        Arc::new(
            RuleEvaluator::new(
                &RulesConfig::default(),
                &[
                    vehicle_rule("any_vehicle", AlertScope::Camera),
                    vehicle_rule("any_vehicle_once", AlertScope::Object),
                ],
            )
            .expect("rules"),
        ),
        store.clone(),
        recorder.clone(),
        bus.clone(),
        Arc::new(LatestFrameCache::new()),
        stats.clone(),
        nexus_pipeline::StaticAnchorClearRegistry::new(),
        SIZE.0,
        SIZE.1,
        tiling,
        Arc::new(nexus_pipeline::NoopSightingHook),
        SightingSchedulerConfig::default(),
        Vec::new(),
        Arc::new(nexus_pipeline::NoopEntityLocalPersist),
        None,
        Arc::new(nexus_pipeline::NoopSinkRouter),
        Arc::new(nexus_pipeline::NoopAlertClipScheduleGate),
    );

    for k in 0..=n {
        go.send(()).expect("source running");
        loop {
            let m = tokio::time::timeout(Duration::from_secs(10), metadata.next())
                .await
                .unwrap_or_else(|_| panic!("frame {k} tracked within 10 s"))
                .expect("bus open")
                .expect("frame.metadata decodes");
            if m.frame_id == k as u64 + 1 {
                break;
            }
        }
    }
    let camera_stats = stats.snapshot(1).expect("camera stats");
    handle.stop.send(true).expect("supervisor running");
    tokio::time::timeout(Duration::from_secs(10), handle.task)
        .await
        .expect("supervisor stops")
        .expect("supervisor did not panic");

    let mut fired = Vec::new();
    while let Ok(Some(a)) = tokio::time::timeout(Duration::from_millis(100), alerts.next()).await {
        fired.push(a.expect("alert.event decodes"));
    }
    let day = chrono::Duration::days(1);
    let motion = store
        .list_motion_events_for_camera(1, wall0() - day, wall0() + day, 100_000)
        .await
        .expect("list motion rows");
    let opened = recorder.opened.lock().clone();
    let closed = recorder.closed.lock().clone();
    assert_eq!(opened.len(), closed.len(), "every clip closed by the stop");
    // The stop closes an open clip on the wall clock, after every frame.
    let clips = opened
        .iter()
        .zip(&closed)
        .map(|(&o, &c)| {
            let c = (c <= wall0() + chrono::Duration::milliseconds(TEN_MINUTES_MS as i64 + 500))
                .then(|| offset_ms(c));
            (offset_ms(o), c)
        })
        .collect();
    Outcome {
        alerts: fired,
        clips,
        motion,
        stats: camera_stats,
    }
}

/// SPEC-263: a frame-sized `vehicle.car` the detector reports in the same
/// place for ten minutes opens one clip, which the post-roll closes after
/// the allowance; its motion ends and stays ended; a rule stops matching it
/// after the allowance, and an object-scoped rule fires once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fixture_stops_holding_the_clip_open() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let o = run(
        |k, _| vec![fixture(k)],
        TrackerConfig::default(),
        dir.path(),
    )
    .await;

    let fired = o.alerts_ms("any_vehicle");
    assert!(
        fired.iter().all(|&ms| ms < ALLOWANCE_MS),
        "fired after the allowance: {:?}",
        fired
            .iter()
            .filter(|&&ms| ms >= ALLOWANCE_MS)
            .take(5)
            .collect::<Vec<_>>()
    );
    assert_eq!(o.alerts_ms("any_vehicle_once"), vec![0], "fires once");
    assert_eq!(o.clips.len(), 1, "one clip: {:?}", o.clips);
    let (opened, closed) = o.clips[0];
    assert_eq!(opened, 0, "the clip opens at birth");
    let closed = closed.expect("the clip closes before the camera stops");
    assert!(
        (ALLOWANCE_MS..=ALLOWANCE_MS + POST_ROLL_MS + 2_000).contains(&closed),
        "closed at {closed} ms"
    );

    let rows = o.rows(true);
    let died = rows
        .iter()
        .find(|r| r.kind == MotionEventKind::Died)
        .expect("a died row for the fixture");
    assert!(
        rows.iter().all(|r| r.captured_at <= died.captured_at),
        "no fixture row after its died row"
    );
    assert_eq!(o.stats.unmoved_marked, 1, "marked on the last frame");
    assert_eq!(o.stats.unmoved_marked_total, 1, "marked once");
}

/// SPEC-263: a real vehicle that enters at the frame edge at minute five and
/// crosses the frame, next to the fixture, is recorded, stored and matched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_real_arrival_is_still_recorded_next_to_a_fixture() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let o = run(
        |k, ms| std::iter::once(fixture(k)).chain(crossing(ms)).collect(),
        TrackerConfig::default(),
        dir.path(),
    )
    .await;

    let rows = o.rows(false);
    assert!(
        rows.iter()
            .any(|r| r.kind == MotionEventKind::Born && offset_ms(r.captured_at) == 300_000),
        "the arrival's rows are written"
    );
    assert!(
        o.alerts_ms("any_vehicle").contains(&300_000),
        "the rule fires for the arrival: {:?}",
        o.alerts_ms("any_vehicle")
    );
    assert!(
        o.clips
            .iter()
            .any(|&(open, close)| open == 300_000 && close.is_none_or(|c| c >= 330_000)),
        "a clip covers the crossing: {:?}",
        o.clips
    );
    // The fixture's own clip still closed after the allowance.
    assert!(
        o.clips[0]
            .1
            .is_some_and(|c| c <= ALLOWANCE_MS + POST_ROLL_MS + 2_000),
        "{:?}",
        o.clips
    );
}

/// SPEC-263: with the filter off, the fixture holds recording open for the
/// whole ten minutes, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_setting_off_restores_todays_behaviour() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let mut tracker_cfg = TrackerConfig::default();
    tracker_cfg.unmoved_object.enabled = false;
    let o = run(|k, _| vec![fixture(k)], tracker_cfg, dir.path()).await;

    assert_eq!(o.clips[0].0, 0);
    assert_eq!(
        o.clips.last().unwrap().1,
        None,
        "recording is still open at the end: {:?}",
        o.clips
    );
    assert_eq!(o.stats.unmoved_marked_total, 0);
}

/// SPEC-273: a fixture the detector reports for 30 s in every 90 s never has
/// a track two minutes long. Each of its tracks opens a clip until their time
/// on the spot adds up to the allowance, four seconds into the fifth; the two
/// after that open none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flickering_fixture_stops_opening_clips() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let o = run(
        |k, ms| {
            let on = ms % 90_000 < 30_000;
            on.then(|| fixture(k)).into_iter().collect()
        },
        TrackerConfig::default(),
        dir.path(),
    )
    .await;

    let opened: Vec<u64> = o.clips.iter().map(|&(open, _)| open).collect();
    assert_eq!(
        opened,
        vec![0, 90_000, 180_000, 270_000, 360_000],
        "{:?}",
        o.clips
    );
    let closed = o.clips[4].1.expect("the last clip closes");
    assert!(
        (364_000..=364_000 + POST_ROLL_MS + 2_000).contains(&closed),
        "the last clip closed at {closed} ms"
    );
    // The fifth track in its course, the sixth and seventh at birth.
    assert_eq!(o.stats.unmoved_marked_total, 3);
}

/// SPEC-273: a person at 0.6 confidence who stands still for ten minutes is
/// recorded for all of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_still_confident_person_keeps_recording() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let standing = Car {
        x: 0.5,
        y: 0.5,
        w: 0.1,
        h: 0.4,
    };
    let o = run_as(
        "person",
        |_, _| vec![standing],
        TrackerConfig::default(),
        dir.path(),
    )
    .await;

    assert_eq!(o.clips[0].0, 0, "{:?}", o.clips);
    assert!(
        o.clips
            .windows(2)
            .all(|w| w[0].1.is_some_and(|closed| w[1].0 <= closed + 1_000)),
        "a gap between clips: {:?}",
        o.clips
    );
    assert_eq!(
        o.clips.last().unwrap().1,
        None,
        "recording is still open at the end: {:?}",
        o.clips
    );
    assert_eq!(o.stats.unmoved_marked_total, 0);
}
