//! SPEC-211 — preview stills through the real supervisor: a virtual camera
//! with a person in view, the stub recorder and an on-disk store. In
//! `rule_matches` the open clip gets a stills file beside it; in `all` it
//! gets none; the file follows its clip when the clip closes.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus_bus::{BroadcastBus, Bus};
use nexus_config::{
    CameraConfig, ClipsConfig, RuleConfig, RulesBackendKind, RulesConfig, StoreConfig,
    TrackerConfig,
};
use nexus_inference::MockDetector;
use nexus_pipeline::cache::LatestFrameCache;
use nexus_pipeline::stills::read_stills;
use nexus_pipeline::supervisor::spawn_camera;
use nexus_pipeline::{CameraHandle, ClipRecorder, StubClipRecorder};
use nexus_rules::RuleEvaluator;
use nexus_store::{Store, UploadSelection};
use url::Url;

/// Every file under `dir`, recursively.
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&d) else {
            continue;
        };
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else {
                out.push(p);
            }
        }
    }
    out
}

fn ends_with(p: &Path, suffix: &str) -> bool {
    p.to_string_lossy().ends_with(suffix)
}

struct Camera {
    handle: CameraHandle,
    store: Arc<Store>,
    clips_dir: PathBuf,
    _dir: tempfile::TempDir,
}

async fn camera(selection: UploadSelection) -> Camera {
    camera_with(selection, false).await
}

/// With `stills_unwritable`, the supervisor looks for clips under a path
/// that is a file, so every stills file fails to open; the recorder still
/// records under the real clips directory.
async fn camera_with(selection: UploadSelection, stills_unwritable: bool) -> Camera {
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
        .write_cold_replica(None, 0, selection, chrono::Utc::now())
        .await
        .unwrap();
    let rule = RuleConfig {
        id: "any_person".into(),
        name: "Any person".into(),
        predicate: nexus_config::RulePredicate {
            when: "object.label == 'person'".into(),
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
    };
    let rules_cfg = RulesConfig {
        backend: RulesBackendKind::Cel,
        ..Default::default()
    };
    let evaluator = Arc::new(RuleEvaluator::new(&rules_cfg, &[rule]).unwrap());
    let cam = CameraConfig {
        id: 1,
        name: "virtual-stills".into(),
        ingest: nexus_config::CameraIngest {
            url: Url::parse("virtual://local").unwrap(),
            analysis_url: None,
            enabled: true,
            max_fps: 5,
            codec: None,
        },
        detector: nexus_config::CameraDetector {
            prompts: vec!["person".into()],
            visual_prompts: vec![],
            model_override: None,
        },
        behavior: nexus_config::CameraBehavior {
            parking_lot_mode: false,
            anchor_ttl_secs: None,
            ..Default::default()
        },
        onvif: Default::default(),
        talk_down: Default::default(),
        zones: vec![],
    };
    store.upsert_camera(&cam).await.unwrap();
    let clips_dir = dir.path().join("clips");
    let recorder: Arc<dyn ClipRecorder> =
        Arc::new(StubClipRecorder::new(store.clone(), clips_dir.clone()));
    let stills_root = if stills_unwritable {
        let file = dir.path().join("not-a-directory");
        std::fs::write(&file, b"").unwrap();
        file
    } else {
        clips_dir.clone()
    };
    let clips_cfg = ClipsConfig {
        clips_dir: stills_root,
        ..ClipsConfig::default()
    };
    let tracker_cfg = TrackerConfig::default();
    let tracker: Arc<dyn nexus_tracker::Tracker> =
        Arc::from(nexus_tracker::build_tracker(&tracker_cfg));
    let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(64));
    let tiling = cam.behavior.effective_tiling(512, "yolo");
    let handle = spawn_camera(
        cam,
        Arc::new(MockDetector::new()),
        None,
        tracker,
        tracker_cfg.annotator.clone(),
        tracker_cfg.static_object.clone(),
        tracker_cfg.unmoved_object.clone(),
        clips_cfg,
        dir.path().join("state"),
        evaluator,
        store.clone(),
        recorder,
        bus,
        Arc::new(LatestFrameCache::new()),
        Arc::new(nexus_pipeline::FrameStatsRegistry::new()),
        nexus_pipeline::StaticAnchorClearRegistry::new(),
        960,
        540,
        tiling,
        Arc::new(nexus_pipeline::NoopSightingHook),
        nexus_pipeline::supervisor::SightingSchedulerConfig::default(),
        Vec::new(),
        Arc::new(nexus_pipeline::NoopEntityLocalPersist),
        None,
        Arc::new(nexus_pipeline::NoopSinkRouter),
        Arc::new(nexus_pipeline::NoopAlertClipScheduleGate),
    );
    Camera {
        handle,
        store,
        clips_dir,
        _dir: dir,
    }
}

/// Wait up to `budget` for `pred` over the files under `dir`.
async fn wait_for_files(dir: &Path, budget: Duration, pred: impl Fn(&[PathBuf]) -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    while tokio::time::Instant::now() < deadline {
        if pred(&files(dir)) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

async fn stop(handle: CameraHandle) {
    handle.stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(10), handle.task)
        .await
        .expect("the supervisor stops")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_clip_gets_a_stills_file_beside_it_in_rule_matches() {
    let cam = camera(UploadSelection::RuleMatches).await;
    // The file holds a whole still, not only exists.
    assert!(
        wait_for_files(&cam.clips_dir, Duration::from_secs(10), |f| {
            f.iter().any(|p| {
                ends_with(p, ".partial.mp4.stills")
                    && std::fs::read(p)
                        .ok()
                        .is_some_and(|b| read_stills(&b).is_ok_and(|s| !s.is_empty()))
            })
        })
        .await,
        "no stills file beside the open clip: {:?}",
        files(&cam.clips_dir)
    );
    let all = files(&cam.clips_dir);
    let clip = all
        .iter()
        .find(|p| ends_with(p, ".partial.mp4"))
        .expect("the open clip");
    let bytes = std::fs::read(nexus_pipeline::stills::stills_path(clip)).unwrap();
    let stills = read_stills(&bytes).unwrap();
    // The first frame, and no second still inside the first 10 s.
    assert_eq!(stills.len(), 1);
    // The virtual source's 640x480 frame, scaled down to 512 wide.
    let still = image::load_from_memory(stills[0]).unwrap();
    assert_eq!((still.width(), still.height()), (512, 384));
    stop(cam.handle).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_stills_file_is_written_in_all() {
    let cam = camera(UploadSelection::All).await;
    assert!(
        wait_for_files(&cam.clips_dir, Duration::from_secs(10), |f| {
            f.iter().any(|p| ends_with(p, ".partial.mp4"))
        })
        .await,
        "no clip opened"
    );
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let all = files(&cam.clips_dir);
    assert!(
        all.iter().all(|p| !ends_with(p, ".stills")),
        "stills written in `all`: {all:?}"
    );
    stop(cam.handle).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_discarded_clip_leaves_no_stills_file() {
    let cam = camera(UploadSelection::RuleMatches).await;
    assert!(
        wait_for_files(&cam.clips_dir, Duration::from_secs(10), |f| {
            f.iter().any(|p| ends_with(p, ".stills"))
        })
        .await
    );
    // Well under the 3 s floor: the stub recorder discards the clip.
    stop(cam.handle).await;
    let all = files(&cam.clips_dir);
    assert!(
        all.iter().all(|p| !ends_with(p, ".mp4")),
        "clip kept: {all:?}"
    );
    assert!(
        all.iter().all(|p| !ends_with(p, ".stills")),
        "stills outlived the discarded clip: {all:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_clip_keeps_its_stills_beside_its_final_file() {
    let cam = camera(UploadSelection::RuleMatches).await;
    assert!(
        wait_for_files(&cam.clips_dir, Duration::from_secs(10), |f| {
            f.iter().any(|p| ends_with(p, ".stills"))
        })
        .await
    );
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    stop(cam.handle).await;
    let all = files(&cam.clips_dir);
    let clips: Vec<&PathBuf> = all.iter().filter(|p| ends_with(p, ".mp4")).collect();
    assert_eq!(clips.len(), 1, "{all:?}");
    assert!(!ends_with(clips[0], ".partial.mp4"), "{all:?}");
    let stills = nexus_pipeline::stills::stills_path(clips[0]);
    assert!(stills.exists(), "stills not beside the final file: {all:?}");
    assert_eq!(
        all.iter().filter(|p| ends_with(p, ".stills")).count(),
        1,
        "{all:?}"
    );
    let row = cam.store.get_clip(1).await.unwrap().expect("the clip row");
    assert_eq!(cam.clips_dir.join(row.hot_path.unwrap()), *clips[0]);
}

/// A stills error never stops recording: with every stills file failing
/// to open, the clip still closes under its final name and its row is
/// stamped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clip_closes_and_is_stamped_when_its_stills_cannot_be_written() {
    let cam = camera_with(UploadSelection::RuleMatches, true).await;
    assert!(
        wait_for_files(&cam.clips_dir, Duration::from_secs(10), |f| {
            f.iter().any(|p| ends_with(p, ".partial.mp4"))
        })
        .await,
        "no clip opened"
    );
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    stop(cam.handle).await;
    let all = files(&cam.clips_dir);
    let clips: Vec<&PathBuf> = all.iter().filter(|p| ends_with(p, ".mp4")).collect();
    assert_eq!(clips.len(), 1, "{all:?}");
    assert!(!ends_with(clips[0], ".partial.mp4"), "{all:?}");
    assert!(all.iter().all(|p| !ends_with(p, ".stills")), "{all:?}");
    let row = cam.store.get_clip(1).await.unwrap().expect("the clip row");
    assert_eq!(cam.clips_dir.join(row.hot_path.unwrap()), *clips[0]);
    assert!(row.ended_at.is_some(), "the row is stamped closed");
}
