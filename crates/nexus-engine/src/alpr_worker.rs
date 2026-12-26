//! SPEC-252 shadow mode: the in-memory plate pipeline worker.
//!
//! The supervisors hand it the frames of cameras whose ALPR mode is not off
//! (through [`AlprFeed`]); it runs one [`AlprCamera`] per camera and keeps
//! only readiness counts where others can read them ([`AlprHandle`]). Reads
//! never leave this worker: it holds no outbox, bus, store or path, and logs
//! counts and camera ids only.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_alpr::{AlprCamera, PlateLocaliser, PlateRecogniser, ReadinessCounts};
use nexus_pipeline::{AlprFeed, NoopAlprFeed};
use nexus_types::{CameraId, Frame, TrackedObject};
use tokio::sync::mpsc;
use tracing::debug;

/// The plate localiser and recogniser.
pub type PlateModels = (Arc<dyn PlateLocaliser>, Arc<dyn PlateRecogniser>);

/// Frames waiting for the worker. Each pins a supervisor frame, so the queue
/// is short: a frame that finds it full is dropped.
const QUEUE_FRAMES: usize = 4;
/// A camera that sends nothing for this long has its tracks ended.
const TRACK_IDLE: Duration = Duration::from_secs(10);

pub struct AlprWorker;

impl AlprWorker {
    /// Starts the worker. Without models, on a Hailo profile, or with no
    /// profile (the probe did not answer in time), it starts nothing: the
    /// feed drops every frame and [`AlprHandle::available`] says why.
    pub fn spawn(
        models: Option<PlateModels>,
        profile: Option<&str>,
    ) -> (Arc<dyn AlprFeed>, AlprHandle) {
        Self::spawn_with(models, profile, TRACK_IDLE, QUEUE_FRAMES)
    }

    fn spawn_with(
        models: Option<PlateModels>,
        profile: Option<&str>,
        idle: Duration,
        queue: usize,
    ) -> (Arc<dyn AlprFeed>, AlprHandle) {
        let unavailable = match (profile, &models) {
            // An unknown profile may be a Hailo one.
            (None, _) => Some("profile_unknown"),
            // The plate models run on ONNX Runtime, which a Hailo box keeps
            // for its detector.
            (Some("hailo"), _) => Some("hailo"),
            (_, None) => Some("models_missing"),
            _ => None,
        };
        let shared = Arc::<Mutex<Shared>>::default();
        let handle = AlprHandle {
            unavailable,
            shared: shared.clone(),
        };
        let Some(models) = models.filter(|_| unavailable.is_none()) else {
            return (Arc::new(NoopAlprFeed), handle);
        };
        let (tx, rx) = mpsc::channel(queue.max(1));
        tokio::spawn(run(models, rx, shared.clone(), idle));
        (Arc::new(Feed { tx, shared }), handle)
    }
}

#[derive(Default)]
struct Shared {
    counts: HashMap<CameraId, ReadinessCounts>,
    /// Bumped by [`AlprHandle::forget`]: a frame or a state of an earlier
    /// generation is stale.
    generation: HashMap<CameraId, u64>,
}

impl Shared {
    fn generation(&self, camera_id: CameraId) -> u64 {
        self.generation.get(&camera_id).copied().unwrap_or(0)
    }
}

fn lock(shared: &Mutex<Shared>) -> std::sync::MutexGuard<'_, Shared> {
    // Counts only: a panic elsewhere leaves nothing half-written worth refusing.
    shared
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the rest of the engine may know of the worker. Cheap to clone.
#[derive(Clone)]
pub struct AlprHandle {
    unavailable: Option<&'static str>,
    shared: Arc<Mutex<Shared>>,
}

impl AlprHandle {
    /// `Err("hailo")`, `Err("models_missing")` or `Err("profile_unknown")`
    /// when the worker does not run.
    pub fn available(&self) -> Result<(), &'static str> {
        self.unavailable.map_or(Ok(()), Err)
    }

    /// The camera's counts, kept from its first frame until it is forgotten.
    pub fn readiness(&self, camera_id: CameraId) -> Option<ReadinessCounts> {
        lock(&self.shared).counts.get(&camera_id).cloned()
    }

    /// Drops the camera's counts and track state, for a camera whose mode
    /// went back to off. Frames it queued before are dropped too.
    pub fn forget(&self, camera_id: CameraId) {
        let mut shared = lock(&self.shared);
        shared.counts.remove(&camera_id);
        *shared.generation.entry(camera_id).or_default() += 1;
    }
}

struct Queued {
    camera_id: CameraId,
    generation: u64,
    frame: Arc<Frame>,
    tracked: Arc<Vec<TrackedObject>>,
}

struct Feed {
    tx: mpsc::Sender<Queued>,
    shared: Arc<Mutex<Shared>>,
}

impl AlprFeed for Feed {
    fn submit(&self, camera_id: CameraId, frame: Arc<Frame>, tracked: Arc<Vec<TrackedObject>>) {
        let generation = lock(&self.shared).generation(camera_id);
        let queued = Queued {
            camera_id,
            generation,
            frame,
            tracked,
        };
        // try_send: a full queue drops the frame rather than stall the
        // supervisor.
        if let Err(mpsc::error::TrySendError::Full(_)) = self.tx.try_send(queued) {
            debug!(camera_id, "alpr: queue full, frame dropped");
        }
    }
}

/// One camera's pipeline in the worker.
struct Camera {
    alpr: AlprCamera,
    generation: u64,
    last_frame: tokio::time::Instant,
    /// The monotonic time of the last frame, at which idle tracks end.
    last_mono: std::time::Instant,
}

async fn run(
    (localiser, recogniser): PlateModels,
    mut rx: mpsc::Receiver<Queued>,
    shared: Arc<Mutex<Shared>>,
    idle: Duration,
) {
    let mut cameras: HashMap<CameraId, Camera> = HashMap::new();
    loop {
        match tokio::time::timeout(idle, rx.recv()).await {
            Ok(None) => return,
            Ok(Some(q)) => {
                if q.generation != lock(&shared).generation(q.camera_id) {
                    continue;
                }
                let camera = cameras
                    .entry(q.camera_id)
                    .and_modify(|c| {
                        if c.generation != q.generation {
                            c.alpr = AlprCamera::new(localiser.clone(), recogniser.clone());
                            c.generation = q.generation;
                        }
                    })
                    .or_insert_with(|| Camera {
                        alpr: AlprCamera::new(localiser.clone(), recogniser.clone()),
                        generation: q.generation,
                        last_frame: tokio::time::Instant::now(),
                        last_mono: q.frame.captured_mono,
                    });
                camera.last_frame = tokio::time::Instant::now();
                camera.last_mono = q.frame.captured_mono;
                let ended = tokio::task::block_in_place(|| {
                    camera
                        .alpr
                        .on_frame(&q.frame, &q.tracked, q.frame.captured_mono)
                        .len()
                });
                publish(&shared, q.camera_id, camera, ended);
            }
            Err(_) => {}
        }
        // A track that got no update for `idle` ends here: the trailing
        // frame that would have ended it may have been dropped.
        for (id, camera) in &mut cameras {
            // Ended text leaves memory at its window, frames or not.
            camera.alpr.expire(std::time::Instant::now());
            if camera.last_frame.elapsed() >= idle {
                let ended = camera.alpr.end_tracks(camera.last_mono).len();
                if ended > 0 {
                    publish(&shared, *id, camera, ended);
                }
            }
        }
        let shared = lock(&shared);
        cameras.retain(|id, c| c.generation == shared.generation(*id));
    }
}

/// Stores the camera's counts, unless it was forgotten meanwhile.
fn publish(shared: &Mutex<Shared>, camera_id: CameraId, camera: &Camera, ended: usize) {
    if ended > 0 {
        debug!(camera_id, ended, "alpr: tracks ended");
    }
    let counts = camera.alpr.readiness();
    let mut shared = lock(shared);
    if shared.generation(camera_id) == camera.generation {
        shared.counts.insert(camera_id, counts);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Instant;

    use chrono::Utc;
    use nexus_alpr::{AlprError, PlateBox, RawRead};
    use nexus_types::{BBox, PixelFormat};

    use super::*;

    /// What the recogniser reads; it must never leave the worker.
    pub(crate) const MARKER: &str = "QZ7MARKER9";
    const VEHICLE: BBox = BBox {
        x1: 100.0,
        y1: 20.0,
        x2: 700.0,
        y2: 220.0,
    };
    const WAIT: Duration = Duration::from_secs(10);

    /// Finds one 300 px plate, or none with `plates` false; counts calls.
    struct Localiser {
        plates: bool,
        calls: AtomicU32,
    }

    impl PlateLocaliser for Localiser {
        fn locate(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<Vec<PlateBox>, AlprError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let plate = PlateBox {
                bbox: BBox {
                    x1: 100.0,
                    y1: 50.0,
                    x2: 400.0,
                    y2: 110.0,
                },
                confidence: 0.9,
            };
            Ok(if self.plates { vec![plate] } else { Vec::new() })
        }
    }

    /// Reads [`MARKER`] with full confidence; counts calls.
    #[derive(Default)]
    struct Recogniser(AtomicU32);

    impl PlateRecogniser for Recogniser {
        fn read(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<RawRead, AlprError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(RawRead {
                chars: MARKER.chars().map(|c| (c, 0.99)).collect(),
            })
        }
    }

    struct Mocks {
        localiser: Arc<Localiser>,
        recogniser: Arc<Recogniser>,
    }

    impl Mocks {
        fn new(plates: bool) -> Self {
            Self {
                localiser: Arc::new(Localiser {
                    plates,
                    calls: AtomicU32::new(0),
                }),
                recogniser: Arc::default(),
            }
        }

        fn models(&self) -> Option<PlateModels> {
            Some((self.localiser.clone(), self.recogniser.clone()))
        }

        fn calls(&self) -> u32 {
            self.localiser.calls.load(Ordering::SeqCst) + self.recogniser.0.load(Ordering::SeqCst)
        }
    }

    /// A sharp 1536-wide frame, the narrowest the pipeline works on.
    fn frame() -> Arc<Frame> {
        let (width, height) = (1536u32, 240u32);
        let data = (0..height)
            .flat_map(|y| (0..width).map(move |x| if (x + y) % 2 == 0 { 255 } else { 0 }))
            .flat_map(|v| [v, v, v])
            .collect();
        Arc::new(Frame {
            camera_id: 1,
            frame_id: 0,
            captured_at: Utc::now(),
            captured_mono: Instant::now(),
            width,
            height,
            format: PixelFormat::Rgb24,
            data: Arc::new(data),
            trace_id: String::new(),
        })
    }

    fn vehicle(age_frames: u32) -> Arc<Vec<TrackedObject>> {
        vehicle_at(age_frames, VEHICLE)
    }

    /// The vehicle 300 px further right on each of three frames in turn, so
    /// two consecutive boxes overlap at an IoU of at most a third: a moving
    /// vehicle, which no localiser back-off for a parked one may skip.
    fn moving_vehicle(age_frames: u32) -> Arc<Vec<TrackedObject>> {
        let dx = 300.0 * (age_frames % 3) as f32;
        vehicle_at(
            age_frames,
            BBox {
                x1: VEHICLE.x1 + dx,
                x2: VEHICLE.x2 + dx,
                ..VEHICLE
            },
        )
    }

    fn vehicle_at(age_frames: u32, bbox: BBox) -> Arc<Vec<TrackedObject>> {
        Arc::new(vec![TrackedObject {
            track_id: 1,
            label: "vehicle.car".to_string(),
            confidence: 0.9,
            bbox,
            detection_bbox: Some(bbox),
            age_frames,
            age_ms: u64::from(age_frames) * 100,
            attributes: Default::default(),
        }])
    }

    /// One vehicle seen for 20 frames, then, with `trailing`, the empty
    /// frame that tells the worker it left.
    fn pass(feed: &dyn AlprFeed, trailing: bool) {
        let frame = frame();
        for age in 0..20 {
            feed.submit(1, frame.clone(), vehicle(age));
        }
        if trailing {
            feed.submit(1, frame, Arc::new(Vec::new()));
        }
    }

    async fn until(what: &str, mut done: impl FnMut() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn counted_pass(handle: &AlprHandle) -> ReadinessCounts {
        until("a finished track", || {
            handle.readiness(1).is_some_and(|c| c.tracks == 1)
        })
        .await;
        handle.readiness(1).unwrap()
    }

    /// A running worker whose recogniser read [`MARKER`] on one finished
    /// track of camera 1, for the tests of what reads its handle. Needs a
    /// multi-threaded runtime.
    pub(crate) async fn handle_after_a_marker_pass() -> AlprHandle {
        let mocks = Mocks::new(true);
        let (feed, handle) = AlprWorker::spawn_with(mocks.models(), Some("cpu"), WAIT, 64);
        pass(&*feed, true);
        assert_eq!(counted_pass(&handle).await.tracks_read, 1);
        handle
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn readiness_has_the_counts_after_a_run_reaches_consensus() {
        let mocks = Mocks::new(true);
        let (feed, handle) = AlprWorker::spawn_with(mocks.models(), Some("cpu"), WAIT, 64);
        assert_eq!(handle.available(), Ok(()));
        pass(&*feed, true);
        let counts = counted_pass(&handle).await;
        assert_eq!(
            (
                counts.tracks,
                counts.tracks_read,
                counts.crops,
                counts.crops_sharp
            ),
            (1, 1, 2, 2)
        );
        assert_eq!(counts.median_plate_px, Some(300));
        assert_eq!(handle.readiness(2), None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_stays_counted_however_long_the_scene_stays_empty() {
        let mocks = Mocks::new(true);
        let idle = Duration::from_millis(50);
        let (feed, handle) = AlprWorker::spawn_with(mocks.models(), Some("cpu"), idle, 64);
        // No trailing frame: the worker ends the track on its own.
        pass(&*feed, false);
        assert_eq!(counted_pass(&handle).await.tracks_read, 1);
        tokio::time::sleep(idle * 10).await;
        assert_eq!(handle.readiness(1).map(|c| c.tracks_read), Some(1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn forget_drops_the_counts_and_the_track_state() {
        let mocks = Mocks::new(true);
        let (feed, handle) = AlprWorker::spawn_with(mocks.models(), Some("cpu"), WAIT, 64);
        pass(&*feed, true);
        counted_pass(&handle).await;
        handle.forget(1);
        assert_eq!(handle.readiness(1), None);
        // Fed again, the camera starts from no finished track.
        let frame = frame();
        feed.submit(1, frame.clone(), vehicle(0));
        until("the camera fed again", || handle.readiness(1).is_some()).await;
        assert_eq!(handle.readiness(1).map(|c| c.tracks), Some(0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn without_models_or_on_hailo_frames_cost_no_model_call() {
        for (with_models, profile, reason) in
            [(true, "hailo", "hailo"), (false, "cpu", "models_missing")]
        {
            let mocks = Mocks::new(true);
            let models = mocks.models().filter(|_| with_models);
            let (feed, handle) = AlprWorker::spawn_with(models, Some(profile), WAIT, 64);
            assert_eq!(handle.available(), Err(reason));
            pass(&*feed, true);
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(mocks.calls(), 0, "{profile}");
            assert_eq!(handle.readiness(1), None, "{profile}");
        }
    }

    /// A probe that never answered leaves the profile unknown: the box may be
    /// a Hailo one, so the worker does not run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unknown_profile_starts_nothing() {
        let mocks = Mocks::new(true);
        let (feed, handle) = AlprWorker::spawn_with(mocks.models(), None, WAIT, 64);
        assert_eq!(handle.available(), Err("profile_unknown"));
        pass(&*feed, true);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(mocks.calls(), 0);
        assert_eq!(handle.readiness(1), None);
    }

    /// Parks its first call until the test lets it go, and counts calls.
    struct ParkingLocaliser {
        entered: Mutex<std::sync::mpsc::Sender<()>>,
        gate: Mutex<std::sync::mpsc::Receiver<()>>,
        calls: AtomicU32,
    }

    impl PlateLocaliser for ParkingLocaliser {
        fn locate(&self, _rgb: &[u8], _w: u32, _h: u32) -> Result<Vec<PlateBox>, AlprError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = self.entered.lock().unwrap().send(());
                let _ = self.gate.lock().unwrap().recv();
            }
            Ok(Vec::new())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_full_queue_drops_frames_and_never_blocks_submit() {
        let (entered_tx, entered) = std::sync::mpsc::channel();
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let localiser = Arc::new(ParkingLocaliser {
            entered: Mutex::new(entered_tx),
            gate: Mutex::new(gate),
            calls: AtomicU32::new(0),
        });
        let models: PlateModels = (localiser.clone(), Arc::new(Recogniser::default()));
        let (feed, _handle) = AlprWorker::spawn_with(Some(models), Some("cpu"), WAIT, 2);
        let frame = frame();
        feed.submit(1, frame.clone(), moving_vehicle(10));
        entered
            .recv_timeout(WAIT)
            .expect("the worker took the first frame");
        let start = Instant::now();
        for age in 11..61 {
            feed.submit(1, frame.clone(), moving_vehicle(age));
        }
        assert!(start.elapsed() < Duration::from_secs(1), "submit blocked");
        drop(release);
        // The parked frame, then the two the queue held: one call each.
        until("the queued frames", || {
            localiser.calls.load(Ordering::SeqCst) >= 3
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(localiser.calls.load(Ordering::SeqCst), 3);
    }

    /// A buffer the leak test's log lines are written into.
    #[derive(Clone, Default)]
    struct LogBuffer(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuffer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Set in the child process the leak test runs its pass in.
    const LEAK_CHILD: &str = "NEXUS_ALPR_LEAK_TEST_CHILD";

    /// The plate text reaches no `Debug` output of what the handle returns,
    /// no JSON of the counts, no log line at any level, and no file. The
    /// pass runs in a child process whose working, home and temporary
    /// folders are one fresh folder, so the process-wide subscriber and
    /// working folder touch no other test; this process then walks it.
    #[test]
    fn plate_text_reaches_no_debug_json_log_or_file() {
        if std::env::var_os(LEAK_CHILD).is_some() {
            leak_test_child();
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let name = concat!(
            module_path!(),
            "::plate_text_reaches_no_debug_json_log_or_file"
        );
        let name = name.split_once("::").unwrap().1;
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([name, "--exact", "--nocapture", "--test-threads=1"])
            .current_dir(dir.path())
            .env(LEAK_CHILD, "1")
            .env("HOME", dir.path())
            .env("TMPDIR", dir.path())
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{stdout}{stderr}");
        assert!(
            stdout.contains("1 passed"),
            "the child ran no test: {stdout}"
        );
        assert!(!stdout.contains(MARKER), "{stdout}");
        assert!(!stderr.contains(MARKER), "{stderr}");
        let mut stack = vec![dir.path().to_path_buf()];
        while let Some(path) = stack.pop() {
            if path.is_dir() {
                for entry in std::fs::read_dir(&path).unwrap() {
                    stack.push(entry.unwrap().path());
                }
            } else {
                let bytes = std::fs::read(&path).unwrap();
                let text = String::from_utf8_lossy(&bytes);
                assert!(!text.contains(MARKER), "{}", path.display());
            }
        }
    }

    fn leak_test_child() {
        let logs = LogBuffer::default();
        let writer = logs.clone();
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .init();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mocks = Mocks::new(true);
            let (feed, handle) = AlprWorker::spawn_with(mocks.models(), Some("cpu"), WAIT, 64);
            pass(&*feed, true);
            let counts = counted_pass(&handle).await;
            // The marker was read, so there was something to leak.
            assert_eq!(counts.tracks_read, 1);
            let shown = [
                format!("{:?}", handle.available()),
                format!("{:?}", handle.readiness(1)),
                format!("{counts:?}"),
                serde_json::to_string(&counts).unwrap(),
            ];
            for shown in shown {
                assert!(!shown.contains(MARKER), "{shown}");
            }
        });
        drop(runtime);
        let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(!logs.is_empty(), "the subscriber captured nothing");
        assert!(!logs.contains(MARKER), "{logs}");
    }
}
