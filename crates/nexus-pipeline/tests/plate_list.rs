//! SPEC-255: a vehicle's plate state in the camera's frame loop. The loop puts
//! it on the objects, rules that read `plate_list` wait for it, and no wait
//! depends on another frame, on the plate worker or on the detector.
//!
//! Each test drives the real supervisor. The gate waits on the capture stamps
//! and in real time, whichever ends first, so a test that stamps a frame 9.5 s
//! after the vehicle became stable leaves half a second of its 10 s, and the
//! loop then wakes once the stream has been quiet for `STALL_AFTER` (1 s).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use nexus_bus::{topic, BroadcastBus, Bus, DynStream};
use nexus_config::{
    AlprMode, CameraBehavior, CameraConfig, ClipsConfig, RuleConfig, RuleDebounce, RuleGates,
    RulePredicate, RulesConfig, StoreConfig, TrackerBackendKind, TrackerConfig,
    UnmovedObjectConfig,
};
use nexus_inference::{Detector, InferenceError};
use nexus_pipeline::cache::LatestFrameCache;
use nexus_pipeline::supervisor::SightingSchedulerConfig;
use nexus_pipeline::{
    spawn_camera_with_alpr_feed, AlprFeed, CameraHandle, ClipFinal, ClipHandle, ClipMeta,
    ClipRecorder, FrameSource, FrameSourceError, OpenClip, RecorderError, SinkRouter,
    StubClipRecorder,
};
use nexus_rules::{PlateListValue, PlateRead, RuleEvaluator, TrackPlateState};
use nexus_store::Store;
use nexus_tracker::build_tracker;
use nexus_types::{AlertEvent, BBox, CameraId, Detection, Frame, PixelFormat, TrackedObject};
use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use url::Url;
use uuid::Uuid;

const W: u32 = 512;
const H: u32 = 288;
/// Between two frames, in capture time: the motion gate passes each.
const STEP_MS: u64 = 600;
/// The vehicle is stable on its fifth frame.
const STABLE_MS: u64 = 4 * STEP_MS;
const LIST: Uuid = Uuid::from_u128(0xa0);
const TOKEN: &str = "c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00";

/// Passes on what the test sends, and ends when the test hangs up.
struct Piped(mpsc::UnboundedReceiver<Frame>);

#[async_trait]
impl FrameSource for Piped {
    async fn run(mut self: Box<Self>, tx: mpsc::Sender<Frame>) -> Result<(), FrameSourceError> {
        while let Some(frame) = self.0.recv().await {
            if tx.send(frame).await.is_err() {
                break;
            }
        }
        Ok(())
    }
}

/// Hands out the sources in turn, and counts the alert clips asked for.
struct Recorder {
    sources: Mutex<VecDeque<Box<dyn FrameSource + Send>>>,
    motion_clips: StubClipRecorder,
    armed: AtomicUsize,
}

#[async_trait]
impl ClipRecorder for Recorder {
    async fn open(&self, args: OpenClip) -> Result<ClipHandle, RecorderError> {
        self.motion_clips.open(args).await
    }
    async fn close(&self, h: ClipHandle, args: ClipFinal) -> Result<ClipMeta, RecorderError> {
        self.motion_clips.close(h, args).await
    }
    async fn arm_alert_clip(&self, _: CameraId, _: DateTime<Utc>) -> Option<i64> {
        self.armed.fetch_add(1, Ordering::SeqCst);
        None
    }
    fn set_panic(&self, _panic: bool) {}
    fn is_panic(&self) -> bool {
        false
    }
    fn kind(&self) -> &'static str {
        "test"
    }
    fn resize_camera_rgb_tap(&self, _: CameraId, _: u32, _: u32) -> Result<bool, RecorderError> {
        Ok(true)
    }
    fn shared_frame_source(&self, _id: CameraId) -> Option<Box<dyn FrameSource + Send>> {
        self.sources.lock().pop_front()
    }
}

const CLOUD: &str = "cloud:console";
const WEBHOOK: &str = "webhook:yard";

/// Routes every rule to the same sinks.
struct Routes(Vec<String>);

impl SinkRouter for Routes {
    fn sinks_for(&self, _rule_id: &str) -> Vec<String> {
        self.0.clone()
    }
}

/// Finds `vehicles` vehicles side by side, or fails, or never answers.
#[derive(Default)]
struct Vehicles {
    vehicles: AtomicUsize,
    fails: AtomicBool,
    hangs: AtomicBool,
    tiles_hang: AtomicBool,
}

#[async_trait]
impl Detector for Vehicles {
    async fn detect(&self, _f: &Frame, _p: &[String]) -> Result<Vec<Detection>, InferenceError> {
        if self.hangs.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.fails.load(Ordering::SeqCst) {
            return Err(InferenceError::Failed("scripted".into()));
        }
        let vehicle = |k: usize| {
            let x = 8.0 + 24.0 * k as f32;
            Detection {
                label: "vehicle.car".into(),
                confidence: 0.5,
                bbox: BBox {
                    x1: x,
                    y1: 40.0,
                    x2: x + 20.0,
                    y2: 120.0,
                },
                attributes: Default::default(),
            }
        };
        Ok((0..self.vehicles.load(Ordering::SeqCst))
            .map(vehicle)
            .collect())
    }

    async fn detect_crop(
        &self,
        _f: &Frame,
        _p: &[String],
    ) -> Result<Vec<Detection>, InferenceError> {
        if self.tiles_hang.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        Ok(Vec::new())
    }

    fn name(&self) -> &'static str {
        "vehicles"
    }
}

/// Answers every call with the same states and counts the calls.
#[derive(Default)]
struct Told {
    states: Mutex<Vec<TrackPlateState>>,
    asked: AtomicUsize,
}

impl AlprFeed for Told {
    fn submit(&self, _: CameraId, _: Arc<Frame>, _: Arc<Vec<TrackedObject>>) {}

    fn plate_states(&self, _camera_id: CameraId) -> Vec<TrackPlateState> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.states.lock().clone()
    }
}

/// Alerts on a vehicle, and waits for its plate with `reads_plate_list`.
fn rule(reads_plate_list: bool) -> RuleConfig {
    let mut when = "object.label.startsWith('vehicle')".to_string();
    if reads_plate_list {
        when += " && object.attributes['plate_list'] != 'allow'";
    }
    RuleConfig {
        id: "gate".into(),
        name: "Gate".into(),
        predicate: RulePredicate {
            when,
            severity: "low".into(),
        },
        gates: RuleGates::default(),
        debounce: RuleDebounce {
            min_track_age_ms: 0,
            consecutive_frames: 1,
            cooldown_ms: 5 * STEP_MS,
            ..Default::default()
        },
        enabled: true,
        sinks: Vec::new(),
        verify: false,
        talk_down: None,
    }
}

struct Rig {
    /// `None` once the source has ended.
    frames: Option<mpsc::UnboundedSender<Frame>>,
    /// Kept so that a rebuilt source stays open.
    _rebuilt: mpsc::UnboundedSender<Frame>,
    metadata: DynStream,
    alerts: DynStream,
    handle: CameraHandle,
    detector: Arc<Vehicles>,
    feed: Arc<Told>,
    evaluator: Arc<RuleEvaluator>,
    recorder: Arc<Recorder>,
    store: Arc<Store>,
    t0: Instant,
    sent: u64,
    dir: tempfile::TempDir,
}

impl Rig {
    /// A camera in `mode`, with one vehicle in view and one rule.
    async fn start(mode: AlprMode, rule: RuleConfig) -> Self {
        Self::with(behavior(mode), &[rule], &[WEBHOOK, CLOUD]).await
    }

    async fn with(behavior: CameraBehavior, rules: &[RuleConfig], sinks: &[&str]) -> Self {
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(1024));
        let metadata = bus.subscribe_raw(topic::FRAME_METADATA).await.unwrap();
        let alerts = bus.subscribe_raw(topic::ALERT_EVENT).await.unwrap();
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
        let cam = CameraConfig {
            id: 1,
            name: "gate".into(),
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
            behavior,
            onvif: Default::default(),
            talk_down: Default::default(),
            zones: vec![],
        };
        store.upsert_camera(&cam).await.unwrap();
        let (frames, first) = mpsc::unbounded_channel();
        let (rebuilt, second) = mpsc::unbounded_channel();
        let sources: VecDeque<Box<dyn FrameSource + Send>> =
            VecDeque::from([Box::new(Piped(first)) as _, Box::new(Piped(second)) as _]);
        let tracker_cfg = TrackerConfig {
            backend: TrackerBackendKind::IouNaive,
            // Longer than any jump of a capture stamp below.
            track_ttl_ms: 60_000,
            unmoved_object: UnmovedObjectConfig {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let detector = Arc::new(Vehicles {
            vehicles: AtomicUsize::new(1),
            ..Default::default()
        });
        let feed = Arc::<Told>::default();
        let evaluator = Arc::new(RuleEvaluator::new(&RulesConfig::default(), rules).unwrap());
        let recorder = Arc::new(Recorder {
            sources: Mutex::new(sources),
            motion_clips: StubClipRecorder::new(store.clone(), dir.path().join("clips")),
            armed: AtomicUsize::new(0),
        });
        let tiling = cam.behavior.effective_tiling(512, "yolo");
        let handle = spawn_camera_with_alpr_feed(
            cam,
            detector.clone(),
            None,
            Arc::from(build_tracker(&tracker_cfg)),
            tracker_cfg.annotator.clone(),
            tracker_cfg.static_object.clone(),
            tracker_cfg.unmoved_object.clone(),
            ClipsConfig::default(),
            dir.path().to_path_buf(),
            evaluator.clone(),
            store.clone(),
            recorder.clone(),
            bus,
            Arc::new(LatestFrameCache::new()),
            Arc::new(nexus_pipeline::FrameStatsRegistry::new()),
            nexus_pipeline::StaticAnchorClearRegistry::new(),
            W,
            H,
            tiling,
            Arc::new(nexus_pipeline::NoopSightingHook),
            SightingSchedulerConfig::default(),
            Vec::new(),
            Arc::new(nexus_pipeline::NoopEntityLocalPersist),
            None,
            Arc::new(Routes(sinks.iter().map(ToString::to_string).collect())),
            Arc::new(nexus_pipeline::NoopAlertClipScheduleGate),
            feed.clone(),
        );
        Self {
            frames: Some(frames),
            _rebuilt: rebuilt,
            metadata,
            alerts,
            handle,
            detector,
            feed,
            evaluator,
            recorder,
            store,
            t0: Instant::now(),
            sent: 0,
            dir,
        }
    }

    /// Sends a frame captured `ms` after the first, and its id.
    fn send(&mut self, ms: u64) -> u64 {
        self.sent += 1;
        let frame = Frame {
            camera_id: 1,
            frame_id: self.sent,
            captured_at: Utc::now(),
            captured_mono: self.t0 + Duration::from_millis(ms),
            width: W,
            height: H,
            format: PixelFormat::Rgb24,
            data: Arc::new(vec![0u8; (W * H * 3) as usize]),
            trace_id: format!("frame-{}", self.sent),
        };
        self.frames.as_ref().unwrap().send(frame).unwrap();
        self.sent
    }

    /// Sends a frame and gives the metadata the loop published for it.
    async fn frame(&mut self, ms: u64) -> Arc<Value> {
        let id = self.send(ms);
        loop {
            let m = tokio::time::timeout(Duration::from_secs(10), self.metadata.next())
                .await
                .expect("a tracked frame within 10 s")
                .unwrap()
                .unwrap();
            if m["frame_id"] == id {
                return m;
            }
        }
    }

    /// The vehicle becomes stable, and the last frame is `rest_ms` before the
    /// capture time at which its wait of 10 s is over.
    async fn pending(&mut self, rest_ms: u64) {
        for n in 0..5 {
            let m = self.frame(n * STEP_MS).await;
            assert_eq!(plate_list(&m), "pending");
        }
        let m = self.frame(STABLE_MS + 10_000 - rest_ms).await;
        assert_eq!(plate_list(&m), "pending");
    }

    async fn alert(&mut self, within: Duration) -> Option<AlertEvent> {
        let alert = tokio::time::timeout(within, self.alerts.next())
            .await
            .ok()?;
        Some(serde_json::from_value((*alert.unwrap().unwrap()).clone()).unwrap())
    }

    /// The alert of a vehicle whose plate was never read.
    async fn unreadable_alert(&mut self, within: Duration) -> AlertEvent {
        let alert = self.alert(within).await.expect("an alert");
        assert_eq!(alert.context["plate_list"], "unreadable");
        assert_eq!(alert.track_id, Some(1));
        alert
    }

    async fn events(&self, as_alert: bool) -> Vec<AlertEvent> {
        let rows = self.store.list_recent_events_with_alerted(100, None).await;
        let rows = rows.unwrap().into_iter();
        rows.filter(|(_, alerted)| *alerted == as_alert)
            .map(|(event, _)| event)
            .collect()
    }

    /// The alerts among the stored events.
    async fn stored(&self) -> Vec<AlertEvent> {
        self.events(true).await
    }

    /// The one event of an alert that an allow list stopped. It is written
    /// after the frame's metadata went out, so it may take a moment.
    async fn suppressed(&self) -> AlertEvent {
        let start = Instant::now();
        loop {
            let mut events = self.events(false).await;
            let linked = match events.first() {
                // The link to the motion clip is the last of it.
                Some(e) => self.clip_of(e).await.is_some(),
                None => false,
            };
            if linked || start.elapsed() > SOON {
                assert_eq!(events.len(), 1);
                return events.remove(0);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn clip_of(&self, event: &AlertEvent) -> Option<i64> {
        let id = event.event_id.to_string();
        self.store.get_event_clip_id(&id).await.unwrap()
    }

    /// The sinks an event was queued for.
    async fn queued(&self, event: &AlertEvent) -> Vec<String> {
        let id = event.event_id.to_string();
        let rows = self.store.outbox_for_event(&id).await.unwrap();
        let mut sinks: Vec<String> = rows.into_iter().map(|r| r.sink_id).collect();
        sinks.sort();
        sinks
    }

    /// This crate has no `sqlx`: a custom BEGIN statement runs the SQL.
    async fn sql(&self, sql: &str) -> bool {
        let tx = self.store.pool().begin_with(format!("BEGIN; {sql}"));
        match tx.await {
            Ok(tx) => tx.commit().await.is_ok(),
            Err(_) => false,
        }
    }

    /// Whether `condition` is true in the database.
    async fn holds(&self, condition: &str) -> bool {
        self.sql(&format!(
            "CREATE TEMP TABLE t (ok INTEGER CHECK(ok = 1)); \
             INSERT INTO t VALUES (COALESCE(({condition}), 0)); DROP TABLE t;"
        ))
        .await
    }

    /// The only suppression row is this event's, holds the whole token, and
    /// names `alert` as what replaced it.
    async fn assert_row(&self, event: &AlertEvent, alert: Option<&AlertEvent>) {
        let superseded = alert.map_or("IS NULL".into(), |a| format!("= '{}'", a.event_id));
        let (id, sighting, now) = (event.event_id, Uuid::from_u128(1), Utc::now());
        let row = format!(
            "SELECT count(*) = 1 AND min(event_id = '{id}' AND camera_id = 1 \
               AND rule_id = 'gate' AND sighting_id = '{sighting}' AND plate_token = '{TOKEN}' \
               AND token_key_version = 1 AND list_id = '{LIST}' AND enrolled_at_ms = 77 \
               AND created_at_ms BETWEEN {now} - 60000 AND {now} \
               AND superseded_by_event_id {superseded}) FROM plate_suppressions",
            now = now.timestamp_millis(),
        );
        assert!(self.holds(&row).await, "no such row: {row}");
    }

    /// `event` is a record with a picture, for the cloud alone.
    async fn assert_record_only(&mut self, event: &AlertEvent) {
        assert_eq!(event.context["plate_list_suppressed"], true);
        assert_eq!(event.context["plate_list"], "allow");
        let snapshot = event.artifacts.snapshot.as_ref().expect("a snapshot");
        assert!(Path::new(snapshot).exists());
        let text = serde_json::to_string(event).unwrap();
        assert!(!text.contains(&TOKEN[..32]), "{text}");
        assert_eq!(self.queued(event).await, [CLOUD]);
        assert!(self.clip_of(event).await.is_some(), "in the open clip");
        assert!(self.alert(QUIET).await.is_none());
        assert!(self.stored().await.is_empty());
        assert_eq!(self.recorder.armed.load(Ordering::SeqCst), 0);
    }
}

fn behavior(alpr_mode: AlprMode) -> CameraBehavior {
    CameraBehavior {
        alpr_mode,
        ..Default::default()
    }
}

fn plate_list(metadata: &Arc<Value>) -> &str {
    metadata["objects"][0]["attributes"]["plate_list"]
        .as_str()
        .expect("a plate state")
}

fn read(value: PlateListValue, is_final: bool) -> PlateRead {
    PlateRead {
        value,
        possible: false,
        list_id: Some(LIST),
        sighting_id: Uuid::from_u128(1),
        is_final,
        token_hex: TOKEN.into(),
        key_version: 1,
        enrolled_at_ms: 77,
    }
}

/// The state of the vehicle that is in view from the first frame on.
fn state(rig: &Rig, read: Option<PlateRead>) -> TrackPlateState {
    TrackPlateState {
        track_id: 1,
        born: rig.t0,
        threshold_at: None,
        read,
    }
}

const AT_ONCE: Duration = Duration::from_secs(5);
/// Longer than what is left of a hold in these tests, and far less than 10 s.
const SOON: Duration = Duration::from_secs(4);
/// What no alert is waited for.
const QUIET: Duration = Duration::from_millis(300);

/// The rules and the live view get the state; nobody gets a token. What the
/// allow list stopped is a record and no alert, and the late alert replaces it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_allow_match_that_ends_in_view_is_a_record_and_then_one_late_alert() {
    let mut rig = Rig::start(AlprMode::Live, rule(true)).await;
    assert_eq!(plate_list(&rig.frame(0).await), "pending");
    let states = vec![state(&rig, Some(read(PlateListValue::Allow, false)))];
    *rig.feed.states.lock() = states;
    for n in 1..4 {
        let m = rig.frame(n * STEP_MS).await;
        assert_eq!(plate_list(&m), "allow");
        let attributes = &m["objects"][0]["attributes"];
        assert_eq!(attributes["plate_list_id"], json!(LIST));
        let text = m.to_string();
        assert!(!text.contains(&TOKEN[..32]), "{text}");
    }
    let record = rig.suppressed().await;
    assert_eq!((record.frame_id, record.track_id), (2, Some(1)));
    rig.assert_record_only(&record).await;
    rig.assert_row(&record, None).await;

    // The match ends while the vehicle is in view, as when the entry expires:
    // it alerts on that frame.
    let states = vec![state(&rig, Some(read(PlateListValue::Unlisted, false)))];
    *rig.feed.states.lock() = states;
    rig.frame(4 * STEP_MS).await;
    let alert = rig.alert(AT_ONCE).await.expect("the late alert");
    assert_eq!(alert.context["plate_list"], "unlisted");
    assert_eq!(alert.context["plate_list_late"], true);
    assert_eq!(
        alert.context["plate_list_supersedes"],
        json!(record.event_id)
    );
    assert_eq!(alert.frame_id, 5);
    let text = serde_json::to_string(&alert).unwrap();
    assert!(!text.contains(&TOKEN[..32]), "{text}");
    // Two frames on, all of the alert's frame is done.
    rig.frame(5 * STEP_MS).await;
    rig.frame(6 * STEP_MS).await;
    assert!(rig.alert(QUIET).await.is_none(), "one late alert");
    assert_eq!(rig.stored().await.len(), 1);
    assert_eq!(rig.queued(&alert).await, [CLOUD, WEBHOOK]);
    assert_eq!(rig.recorder.armed.load(Ordering::SeqCst), 1);
    rig.assert_row(&record, Some(&alert)).await;
    assert_eq!(rig.suppressed().await.event_id, record.event_id);
}

/// The alerts of a frame come first, and a failure to write what an allow list
/// stopped costs none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_that_cannot_be_written_costs_no_alert_of_its_frame() {
    let fail = |table: &str, when: &str| {
        format!(
            "CREATE TRIGGER broken BEFORE INSERT ON {table} {when} \
             BEGIN SELECT RAISE(ABORT, 'scripted'); END;"
        )
    };
    for (broken, records, rows) in [
        (None, 1, 1),
        (Some(fail("plate_suppressions", "")), 1, 0),
        (Some(fail("events", "WHEN NEW.alerted = 0")), 0, 0),
    ] {
        // It alerts on the frame on which the other rule is quieted.
        let mut listed = rule(true);
        listed.id = "listed".into();
        listed.predicate.when = "object.attributes['plate_list'] == 'allow'".into();
        let rules = [rule(true), listed];
        let mut rig = Rig::with(behavior(AlprMode::Live), &rules, &[WEBHOOK, CLOUD]).await;
        if let Some(trigger) = &broken {
            assert!(rig.sql(trigger).await);
        }
        rig.frame(0).await;
        let states = vec![state(&rig, Some(read(PlateListValue::Allow, false)))];
        *rig.feed.states.lock() = states;
        rig.frame(STEP_MS).await;
        rig.frame(2 * STEP_MS).await;
        rig.frame(3 * STEP_MS).await;
        let alert = rig.alert(AT_ONCE).await.expect("the other rule's alert");
        assert_eq!((alert.rule_id.as_str(), alert.frame_id), ("listed", 2));
        assert_eq!(rig.queued(&alert).await, [CLOUD, WEBHOOK]);
        assert_eq!(rig.events(false).await.len(), records, "{broken:?}");
        let count = format!("SELECT count(*) = {rows} FROM plate_suppressions");
        assert!(rig.holds(&count).await, "{broken:?}");
        let first = "SELECT rule_id = 'listed' FROM events ORDER BY rowid LIMIT 1";
        assert!(rig.holds(first).await, "the alert is stored first");
    }
}

/// No row without a read of an allow list, and no other sink in place of a
/// cloud the rule is not routed to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_needs_neither_the_cloud_nor_a_whole_read() {
    for whole in [true, false] {
        let rules = [rule(true)];
        let mut rig = Rig::with(behavior(AlprMode::Live), &rules, &[WEBHOOK]).await;
        rig.frame(0).await;
        let mut allow = read(PlateListValue::Allow, false);
        allow.list_id = allow.list_id.filter(|_| whole);
        let states = vec![state(&rig, Some(allow))];
        *rig.feed.states.lock() = states;
        rig.frame(STEP_MS).await;
        let record = rig.suppressed().await;
        assert!(rig.queued(&record).await.is_empty());
        if whole {
            rig.assert_row(&record, None).await;
        } else {
            let none = "SELECT count(*) = 0 FROM plate_suppressions";
            assert!(rig.holds(none).await);
        }
    }
}

/// Nobody reads a plate and no rule asks: nothing of SPEC-255 runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_a_live_camera_or_a_rule_that_asks_nothing_changes() {
    for mode in [AlprMode::Off, AlprMode::Shadow] {
        let mut rig = Rig::start(mode, rule(false)).await;
        for n in 0..8 {
            let text = rig.frame(n * STEP_MS).await.to_string();
            assert!(!text.contains("plate"), "{text}");
        }
        // The cooldown is 5 frames.
        for frame_id in [1, 6] {
            let alert = rig.alert(AT_ONCE).await.expect("an alert");
            assert_eq!((alert.frame_id, alert.track_id), (frame_id, Some(1)));
            assert!(alert.bbox.is_some() && alert.artifacts.snapshot.is_some());
            let context = json!({"confidence": 0.5, "rule_name": "Gate"});
            assert_eq!(Value::Object(alert.context), context);
        }
        assert!(rig.alert(QUIET).await.is_none());
        rig.handle.stop.send(true).unwrap();
        (&mut rig.handle.task).await.unwrap();
        assert_eq!(rig.stored().await.len(), 2);
        assert_eq!(rig.feed.asked.load(Ordering::SeqCst), 0);
    }
}

/// A rule that reads `plate_list` leaves a plain camera's events as prompt as
/// before, and stops marking its objects once it is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rule_that_asks_on_a_camera_that_is_not_live_alerts_at_once() {
    for mode in [AlprMode::Off, AlprMode::Shadow] {
        let mut rig = Rig::start(mode, rule(true)).await;
        assert_eq!(plate_list(&rig.frame(0).await), "unreadable");
        let alert = rig.unreadable_alert(AT_ONCE).await;
        assert_eq!(alert.frame_id, 1);
        rig.evaluator.reload(&[rule(false)]).unwrap();
        let text = rig.frame(STEP_MS).await.to_string();
        assert!(!text.contains("plate"), "{text}");
        rig.evaluator.reload(&[rule(true)]).unwrap();
        assert_eq!(plate_list(&rig.frame(2 * STEP_MS).await), "unreadable");
        assert_eq!(rig.feed.asked.load(Ordering::SeqCst), 0);
    }
}

/// The plate worker stalled, or never started: its silence ends the wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_that_says_nothing_new_does_not_stop_the_alert() {
    for knows_the_track in [false, true] {
        let mut rig = Rig::start(AlprMode::Live, rule(true)).await;
        if knows_the_track {
            let states = vec![state(&rig, None)];
            *rig.feed.states.lock() = states;
        }
        rig.pending(1_000).await;
        assert!(rig.alert(Duration::ZERO).await.is_none());
        let m = rig.frame(STABLE_MS + 10_000).await;
        assert_eq!(plate_list(&m), "unreadable");
        let alert = rig.unreadable_alert(AT_ONCE).await;
        assert_eq!(alert.frame_id, rig.sent);
    }
}

/// The last read of a vehicle that left is decided on the frame it is known.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_final_read_decides_a_vehicle_that_left() {
    for (value, alerts) in [
        (PlateListValue::Allow, false),
        (PlateListValue::Unlisted, true),
    ] {
        let mut rig = Rig::start(AlprMode::Live, rule(true)).await;
        for n in 0..3 {
            rig.frame(n * STEP_MS).await;
        }
        rig.detector.vehicles.store(0, Ordering::SeqCst);
        let states = vec![state(&rig, Some(read(value, true)))];
        *rig.feed.states.lock() = states;
        rig.frame(3 * STEP_MS).await;
        if !alerts {
            // Written from the final: the gate has dropped the track.
            let record = rig.suppressed().await;
            assert_eq!((record.frame_id, record.bbox), (4, None));
            rig.assert_record_only(&record).await;
            rig.assert_row(&record, None).await;
            continue;
        }
        let alert = rig.alert(AT_ONCE).await.expect("an alert");
        assert_eq!((alert.frame_id, alert.bbox), (4, None));
        assert_eq!(alert.context["plate_list"], "unlisted");
        assert_eq!(rig.stored().await.len(), 1);
    }
}

/// The same when no frame comes after the one it left on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_final_allow_between_frames_is_a_record() {
    let mut rig = Rig::start(AlprMode::Live, rule(true)).await;
    for n in 0..3 {
        rig.frame(n * STEP_MS).await;
    }
    rig.detector.vehicles.store(0, Ordering::SeqCst);
    rig.frame(3 * STEP_MS).await;
    let states = vec![state(&rig, Some(read(PlateListValue::Allow, true)))];
    *rig.feed.states.lock() = states;
    let record = rig.suppressed().await;
    assert_eq!((record.frame_id, record.bbox), (4, None));
    rig.assert_record_only(&record).await;
    rig.assert_row(&record, None).await;
}

/// No frame comes any more: the loop wakes by itself. The alert shows the
/// last frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stream_stops_while_a_vehicle_is_pending() {
    let mut rig = Rig::start(AlprMode::Live, rule(true)).await;
    rig.pending(500).await;
    let before = Utc::now();
    let alert = rig.unreadable_alert(SOON).await;
    assert_eq!((alert.frame_id, alert.bbox), (rig.sent, None));
    assert_eq!((alert.frame_w, alert.frame_h), (W, H));
    assert!(alert.captured_at > before, "the time it was raised at");
    let snapshot = alert.artifacts.snapshot.expect("a snapshot");
    assert!(std::fs::metadata(snapshot).unwrap().len() > 0);
    assert_eq!(rig.stored().await.len(), 1);
    assert!(rig.alert(QUIET).await.is_none(), "raised twice");
}

/// The same for a vehicle that left: its wait is 2 s from then on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stream_stops_after_a_pending_vehicle_left() {
    let mut rig = Rig::start(AlprMode::Live, rule(true)).await;
    for n in 0..3 {
        rig.frame(n * STEP_MS).await;
    }
    rig.detector.vehicles.store(0, Ordering::SeqCst);
    rig.frame(3 * STEP_MS).await;
    assert!(rig.alert(QUIET).await.is_none());
    rig.unreadable_alert(SOON).await;
}

/// Frames that arrive without end and leave the loop early.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frames_that_are_not_analysed_do_not_hold_the_alert_up() {
    for detector_fails in [false, true] {
        let mut rig = Rig::start(AlprMode::Live, rule(true)).await;
        rig.pending(500).await;
        let last = STABLE_MS + 9_500;
        rig.detector.fails.store(detector_fails, Ordering::SeqCst);
        let start = Instant::now();
        let alert = loop {
            // Too soon after the last frame for the motion gate, or late
            // enough for the detector, which then fails.
            let n = rig.sent - 6;
            rig.send(if detector_fails { last + 600 * n } else { last });
            if let Some(alert) = rig.alert(Duration::from_millis(5)).await {
                break alert;
            }
            assert!(start.elapsed() < SOON, "no alert, fails {detector_fails}");
        };
        assert_eq!(alert.context["plate_list"], "unreadable");
        assert_eq!(alert.frame_id, 6, "the last frame that was analysed");
    }
}

/// A detector that never answers holds the frame, not the alert, be it on the
/// whole frame or on a part of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_detector_that_hangs_does_not_hold_the_alert_up() {
    for on_a_tile in [false, true] {
        let behavior = CameraBehavior {
            alpr_mode: AlprMode::Live,
            tile_enabled: Some(true),
            tile_trigger: Some(1),
            ..Default::default()
        };
        let mut rig = Rig::with(behavior, &[rule(true)], &[]).await;
        rig.pending(500).await;
        let detector = &rig.detector;
        if on_a_tile {
            detector.tiles_hang.store(true, Ordering::SeqCst);
        } else {
            detector.hangs.store(true, Ordering::SeqCst);
        }
        rig.send(STABLE_MS + 10_100);
        let alert = rig.unreadable_alert(SOON).await;
        assert_eq!(alert.frame_id, 6, "on a tile {on_a_tile}");
    }
}

/// Stopped by the reconciler, or the source ended: what is pending is raised
/// before the task ends, and nothing waits for the rest of the hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_task_ends_while_a_vehicle_is_pending() {
    for source_ends in [false, true] {
        let mut rig = Rig::start(AlprMode::Live, rule(true)).await;
        for n in 0..3 {
            rig.frame(n * STEP_MS).await;
        }
        if source_ends {
            rig.frames = None;
        } else {
            rig.handle.stop.send(true).unwrap();
        }
        tokio::time::timeout(AT_ONCE, &mut rig.handle.task)
            .await
            .expect("the task ends")
            .unwrap();
        let stored = rig.stored().await;
        assert_eq!(stored.len(), 1, "source ends {source_ends}");
        assert_eq!(stored[0].context["plate_list"], "unreadable");
        rig.unreadable_alert(AT_ONCE).await;
        drop(rig.dir);
    }
}

/// The source is rebuilt at another size, and the new one sends nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_source_is_rebuilt_while_a_vehicle_is_pending() {
    let behavior = CameraBehavior {
        alpr_mode: AlprMode::Live,
        supervisor_downscale_crowded_threshold: Some(1),
        supervisor_downscale_sustained_secs: Some(3),
        supervisor_downscale_to_width: Some(512),
        ..Default::default()
    };
    let mut rig = Rig::with(behavior, &[rule(true)], &[]).await;
    rig.detector.vehicles.store(20, Ordering::SeqCst);
    for n in 0..5 {
        assert_eq!(plate_list(&rig.frame(n * STEP_MS).await), "pending");
    }
    rig.send(STABLE_MS + 5_000);
    let alert = rig.alert(AT_ONCE).await.expect("an alert");
    assert_eq!(alert.context["plate_list"], "unreadable");
    assert_eq!(
        alert.frame_id, 5,
        "the frame that was rebuilt on has no objects"
    );
    assert!(!rig.handle.task.is_finished());
}
