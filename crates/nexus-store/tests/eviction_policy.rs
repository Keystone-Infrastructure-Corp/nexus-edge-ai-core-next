//! Pressure eviction protects recently completed footage.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use std::path::PathBuf;

use chrono::{DateTime, Duration, TimeZone, Utc};
use nexus_config::{CameraConfig, StoreConfig};
use nexus_store::motion::UploadSelection;
use nexus_store::{ClipClose, NewClip, Store};
use tempfile::TempDir;
use url::Url;

async fn open_store() -> (Store, TempDir) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let store = Store::open(&StoreConfig {
        url: format!("sqlite:{}?mode=rwc", dir.path().join("nexus.db").display()),
        seed_from_config: false,
        duckdb_attach: false,
        duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
    })
    .await
    .expect("Store::open");
    for id in [1, 2] {
        store.upsert_camera(&camera(id)).await.unwrap();
    }
    (store, dir)
}

fn camera(id: i64) -> CameraConfig {
    CameraConfig {
        id,
        name: format!("cam{id}"),
        ingest: nexus_config::CameraIngest {
            url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
            analysis_url: None,
            enabled: true,
            max_fps: 0,
            codec: None,
        },
        detector: nexus_config::CameraDetector {
            prompts: vec![],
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
    }
}

async fn clip(
    store: &Store,
    camera_id: i64,
    started: DateTime<Utc>,
    ended: Option<DateTime<Utc>>,
) -> i64 {
    let id = store
        .open_clip(&NewClip {
            camera_id,
            started_at: started,
            hot_path: format!("cam{camera_id}/{}.mp4", started.timestamp_millis()),
            codec: "h264".into(),
            container: "mp4".into(),
            hot_handle: "local".into(),
            frame_width: 960,
            frame_height: 540,
        })
        .await
        .unwrap();
    if let Some(ended) = ended {
        close(store, id, started, ended).await;
    }
    id
}

async fn close(store: &Store, id: i64, started: DateTime<Utc>, ended: DateTime<Utc>) {
    store
        .close_clip(
            id,
            &ClipClose {
                ended_at: ended,
                duration_ms: (ended - started).num_milliseconds(),
                size_bytes: 1000,
                hot_path: None,
                sha256: Some("ab".repeat(32)),
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn hard_candidates_obey_finish_grace_in_every_upload_mode() {
    for mode in [UploadSelection::All, UploadSelection::RuleMatches] {
        let (store, _dir) = open_store().await;
        let now = Utc.with_ymd_and_hms(2026, 12, 29, 12, 0, 0).unwrap();
        store.write_cold_replica(None, 0, mode, now).await.unwrap();
        let recent = clip(
            &store,
            1,
            now - Duration::days(5),
            Some(now - Duration::minutes(29)),
        )
        .await;
        assert!(
            store
                .find_hard_evict_candidate(1, now - Duration::minutes(30))
                .await
                .unwrap()
                .is_none(),
            "an old start cannot waive finished-clip grace"
        );
        let eligible = clip(
            &store,
            1,
            now - Duration::hours(1),
            Some(now - Duration::minutes(30)),
        )
        .await;
        assert_eq!(
            store
                .find_hard_evict_candidate(1, now - Duration::minutes(30))
                .await
                .unwrap()
                .unwrap()
                .id,
            eligible
        );
        assert!(store.get_clip(recent).await.unwrap().is_some());
    }
}

async fn uploaded(store: &Store, id: i64) {
    store
        .upsert_storage_backend("cold", "lan", "{}")
        .await
        .unwrap();
    store
        .mark_cold_replicated(
            id,
            &nexus_store::ClipColdMark {
                cold_handle: "cold".into(),
                cold_path: format!("{id}.mp4"),
                cold_uploaded_at: Utc::now(),
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn pressure_delete_revalidates_upload_and_global_soft_backlog() {
    let (store, _dir) = open_store().await;
    let now = Utc::now();
    let first = clip(
        &store,
        1,
        now - Duration::hours(2),
        Some(now - Duration::hours(1)),
    )
    .await;
    let selected = store.get_clip(first).await.unwrap().unwrap();
    uploaded(&store, first).await;
    let outcome = store
        .pressure_delete_clip(&selected, now - Duration::minutes(30), &["local".into()])
        .await
        .unwrap();
    assert!(
        !matches!(outcome, nexus_store::motion::PressureDelete::Deleted { .. }),
        "upload completion after selection must preserve row and cloud pointer"
    );
    let second = clip(
        &store,
        2,
        now - Duration::hours(2),
        Some(now - Duration::hours(1)),
    )
    .await;
    let selected = store.get_clip(second).await.unwrap().unwrap();
    let outcome = store
        .pressure_delete_clip(&selected, now - Duration::minutes(30), &["local".into()])
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        nexus_store::motion::PressureDelete::SoftAvailable
    ));
    assert!(store.get_clip(second).await.unwrap().is_some());
}

#[tokio::test]
async fn pressure_delete_preserves_owner_until_cancelled() {
    let (store, _dir) = open_store().await;
    let now = Utc::now();
    let id = clip(
        &store,
        1,
        now - Duration::hours(2),
        Some(now - Duration::hours(1)),
    )
    .await;
    let selected = store.get_clip(id).await.unwrap().unwrap();
    let owner = store.clip_operation_lock(id).read_owned().await;
    let outcome = store
        .pressure_delete_clip(&selected, now - Duration::minutes(30), &["local".into()])
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        nexus_store::motion::PressureDelete::Owned
    ));
    drop(owner);
    let outcome = store
        .pressure_delete_clip(&selected, now - Duration::minutes(30), &["local".into()])
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        nexus_store::motion::PressureDelete::Deleted { .. }
    ));
}

#[tokio::test]
async fn global_soft_pages_have_stable_ties_and_ignore_other_backends() {
    let (store, _dir) = open_store().await;
    let now = Utc::now();
    let first = clip(&store, 2, now, Some(now)).await;
    let second = clip(&store, 1, now, Some(now)).await;
    for id in [first, second] {
        uploaded(&store, id).await;
    }
    let page = store
        .pressure_soft_candidates(&["local".into()], None, 1)
        .await
        .unwrap();
    assert_eq!(page[0].id, first);
    let page = store
        .pressure_soft_candidates(&["local".into()], Some((now, first)), 1)
        .await
        .unwrap();
    assert_eq!(page[0].id, second);
    assert!(store
        .pressure_soft_candidates(&["usb-other".into()], None, 128)
        .await
        .unwrap()
        .is_empty());
    store.clear_hot_pointer(first).await.unwrap();
    assert_eq!(
        store
            .pressure_soft_candidates(&["local".into()], None, 128)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(store
        .get_clip(first)
        .await
        .unwrap()
        .unwrap()
        .cold_handle
        .is_some());
}

#[tokio::test]
async fn soft_eviction_preserves_events_and_excludes_deleted_cameras() {
    let (store, _dir) = open_store().await;
    let now = Utc::now();
    let id = clip(&store, 1, now - Duration::days(5), Some(now)).await;
    uploaded(&store, id).await;
    store
        .insert_motion_event(&nexus_store::NewMotionEvent {
            camera_id: 1,
            clip_id: id,
            track_id: 1,
            kind: nexus_store::MotionEventKind::Born,
            captured_at: now,
            bbox: nexus_types::BBox {
                x1: 0.,
                y1: 0.,
                x2: 10.,
                y2: 10.,
            },
            label: "person".into(),
            confidence: 0.9,
            attributes_json: "{}".into(),
        })
        .await
        .unwrap();
    store.clear_hot_pointer(id).await.unwrap();
    assert_eq!(
        store.list_motion_events_for_clip(id).await.unwrap().len(),
        1
    );
    assert_eq!(
        store
            .get_clip(id)
            .await
            .unwrap()
            .unwrap()
            .cold_path
            .as_deref(),
        Some(format!("{id}.mp4").as_str())
    );
    let hidden = clip(&store, 2, now - Duration::days(6), Some(now)).await;
    uploaded(&store, hidden).await;
    sqlx::query("UPDATE cameras SET deleted = 1 WHERE id = 2")
        .execute(store.pool())
        .await
        .unwrap();
    assert!(store
        .pressure_soft_candidates(&["local".into()], None, 128)
        .await
        .unwrap()
        .is_empty());
}
