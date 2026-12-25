//! Migration 0023 — cold-replicator backoff + quarantine gate on
//! `clips_pending_cold_upload` (and the `cold_replica_stats`
//! pending count).
//!
//! Exercises:
//!
//! * A freshly-closed pending clip is eligible by default
//!   (`cold_attempts == 0`, not quarantined).
//! * `record_cold_upload_failure` with a FUTURE `cold_next_attempt_at`
//!   gates the clip out of the pending working set; a PAST value
//!   re-admits it; `cold_attempts` increments on every call.
//! * `quarantine_clip` drops the clip from the pending set AND from
//!   `cold_replica_stats().pending_count` permanently; repeated
//!   `record_cold_upload_failure` calls never quarantine (BUG-395).
//! * Migration 0043 requeues retry-exhausted and unknown-reason rows
//!   and keeps oversize and damaged-layout rows quarantined.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;

use chrono::{Duration, Utc};
use nexus_config::{CameraBehavior, CameraConfig, CameraDetector, CameraIngest, StoreConfig};
use nexus_store::{ClipClose, NewClip, Store};
use tempfile::TempDir;
use url::Url;

async fn fresh_store() -> (Store, TempDir) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let db_path = dir.path().join("nexus.db");
    let cfg = StoreConfig {
        url: format!("sqlite:{}?mode=rwc", db_path.display()),
        seed_from_config: false,
        duckdb_attach: false,
        duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
    };
    let store = Store::open(&cfg).await.expect("Store::open");
    (store, dir)
}

fn sample_camera(id: i64, name: &str) -> CameraConfig {
    CameraConfig {
        id,
        name: name.into(),
        ingest: CameraIngest {
            url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
            analysis_url: None,
            enabled: true,
            max_fps: 0,
            codec: None,
        },
        detector: CameraDetector {
            prompts: vec![],
            visual_prompts: vec![],
            model_override: None,
        },
        behavior: CameraBehavior {
            parking_lot_mode: false,
            anchor_ttl_secs: None,
            ..Default::default()
        },
        onvif: Default::default(),
        talk_down: Default::default(),
        zones: vec![],
    }
}

/// Open a clip at `started`, immediately close it as
/// pending-cold-eligible (`sha256` set, `cold_handle` still NULL).
async fn insert_pending_clip(store: &Store, camera_id: i64, started: chrono::DateTime<Utc>) -> i64 {
    let id = store
        .open_clip(&NewClip {
            camera_id,
            started_at: started,
            hot_path: format!("cam{camera_id}/{}.mp4", started.timestamp()),
            codec: "h264".into(),
            container: "mp4".into(),
            hot_handle: "local".into(),
            frame_width: 960,
            frame_height: 540,
        })
        .await
        .unwrap();
    store
        .close_clip(
            id,
            &ClipClose {
                ended_at: started + Duration::seconds(15),
                duration_ms: 15_000,
                size_bytes: 1_000_000,
                hot_path: None,
                sha256: Some("a".repeat(64)),
            },
        )
        .await
        .unwrap();
    id
}

#[tokio::test]
async fn backoff_gate_excludes_then_readmits_pending_clip() {
    let (store, _dir) = fresh_store().await;
    store
        .upsert_camera(&sample_camera(1, "front"))
        .await
        .unwrap();
    let id = insert_pending_clip(&store, 1, Utc::now() - Duration::minutes(5)).await;

    // Eligible by default, no attempts yet.
    let pending = store.clips_pending_cold_upload(10, None).await.unwrap();
    assert!(pending.iter().any(|c| c.id == id));
    let row = pending.iter().find(|c| c.id == id).unwrap();
    assert_eq!(row.cold_attempts, 0);
    assert!(!row.cold_quarantined);

    // Fail with a FUTURE next-attempt → gated out; attempts -> 1.
    let now = Utc::now();
    store
        .record_cold_upload_failure(id, now, "boom", now + Duration::hours(1))
        .await
        .unwrap();
    let pending = store.clips_pending_cold_upload(10, None).await.unwrap();
    assert!(
        !pending.iter().any(|c| c.id == id),
        "backoff-gated clip must be excluded from the pending set"
    );

    // The row still carries the bookkeeping.
    let row = store.get_clip(id).await.unwrap().unwrap();
    assert_eq!(row.cold_attempts, 1);
    assert_eq!(row.cold_last_error.as_deref(), Some("boom"));
    assert!(row.cold_next_attempt_at.is_some());
    assert!(row.cold_last_attempt_at.is_some());
    assert!(!row.cold_quarantined);

    // Backoff elapsed (PAST next-attempt) → eligible again; attempts -> 2.
    let now2 = Utc::now();
    store
        .record_cold_upload_failure(id, now2, "boom2", now2 - Duration::hours(1))
        .await
        .unwrap();
    let pending = store.clips_pending_cold_upload(10, None).await.unwrap();
    assert!(
        pending.iter().any(|c| c.id == id),
        "clip must be eligible again once its backoff window has elapsed"
    );
    let row = store.get_clip(id).await.unwrap().unwrap();
    assert_eq!(row.cold_attempts, 2);
    assert_eq!(row.cold_last_error.as_deref(), Some("boom2"));
}

#[tokio::test]
async fn quarantine_removes_clip_from_pending_and_stats() {
    let (store, _dir) = fresh_store().await;
    store
        .upsert_camera(&sample_camera(1, "front"))
        .await
        .unwrap();
    let id = insert_pending_clip(&store, 1, Utc::now() - Duration::minutes(5)).await;

    // Sanity: exactly one pending clip before quarantine.
    assert_eq!(
        store.cold_replica_stats(None).await.unwrap().pending_count,
        1,
        "freshly-closed clip should count as pending"
    );

    store
        .quarantine_clip(id, Utc::now(), "too big")
        .await
        .unwrap();

    let pending = store.clips_pending_cold_upload(10, None).await.unwrap();
    assert!(
        pending.is_empty(),
        "quarantined clip must be excluded from the pending set"
    );
    assert_eq!(
        store.cold_replica_stats(None).await.unwrap().pending_count,
        0,
        "quarantined clip must not count toward the pending backlog"
    );

    let row = store.get_clip(id).await.unwrap().unwrap();
    assert!(row.cold_quarantined);
    assert_eq!(row.cold_last_error.as_deref(), Some("too big"));
    // quarantine_clip does NOT consume an attempt.
    assert_eq!(row.cold_attempts, 0);
}

#[tokio::test]
async fn repeated_failures_never_quarantine_a_clip() {
    let (store, _dir) = fresh_store().await;
    store
        .upsert_camera(&sample_camera(1, "front"))
        .await
        .unwrap();
    let id = insert_pending_clip(&store, 1, Utc::now() - Duration::minutes(5)).await;

    let now = Utc::now();
    for _ in 0..10 {
        store
            .record_cold_upload_failure(id, now, "backend down", now - Duration::minutes(1))
            .await
            .unwrap();
    }

    let pending = store.clips_pending_cold_upload(10, None).await.unwrap();
    assert!(pending.iter().any(|c| c.id == id), "still retryable");
    let row = store.get_clip(id).await.unwrap().unwrap();
    assert!(!row.cold_quarantined);
    assert_eq!(row.cold_attempts, 10);
    assert!(store
        .find_largest_quarantined_hot_clip()
        .await
        .unwrap()
        .is_none());
}

/// Migration 0043 requeues quarantined rows that are not provably bad
/// media (retry-exhausted, unknown reason) and leaves oversize and
/// damaged-layout rows quarantined. Nothing is deleted.
#[tokio::test]
async fn migration_0043_requeues_only_rows_not_proven_bad() {
    let (store, _dir) = fresh_store().await;
    store
        .upsert_camera(&sample_camera(1, "front"))
        .await
        .unwrap();
    let mut ids = Vec::new();
    for (n, (attempts, reason)) in [
        (8, "backend: injected put failure"),
        (
            0,
            "size 3000000000 bytes exceeds cold-upload ceiling 2000000 bytes",
        ),
        (0, "clip layout: box after moov is not moof"),
        (3, "something written by hand"),
    ]
    .into_iter()
    .enumerate()
    {
        let id =
            insert_pending_clip(&store, 1, Utc::now() - Duration::minutes(10 - n as i64)).await;
        sqlx::query(
            "UPDATE motion_clips
                SET cold_quarantined = 1, cold_attempts = ?, cold_last_error = ?,
                    cold_next_attempt_at = NULL
              WHERE id = ?",
        )
        .bind(attempts)
        .bind(reason)
        .bind(id)
        .execute(store.pool())
        .await
        .unwrap();
        ids.push(id);
    }
    assert!(store
        .clips_pending_cold_upload(10, None)
        .await
        .unwrap()
        .is_empty());

    sqlx::query(include_str!(
        "../migrations/0043_requeue_retry_exhausted_clips.sql"
    ))
    .execute(store.pool())
    .await
    .unwrap();

    let quarantined = |id: i64| {
        let store = &store;
        async move { store.get_clip(id).await.unwrap().unwrap() }
    };
    let exhausted = quarantined(ids[0]).await;
    assert!(
        !exhausted.cold_quarantined,
        "retry-exhausted row is requeued"
    );
    assert_eq!(exhausted.cold_attempts, 8, "attempt history is kept");
    assert!(exhausted.cold_next_attempt_at.is_none(), "due at once");
    assert!(quarantined(ids[1]).await.cold_quarantined, "oversize stays");
    assert!(quarantined(ids[2]).await.cold_quarantined, "damaged stays");
    assert!(
        !quarantined(ids[3]).await.cold_quarantined,
        "an unknown reason is not assumed corrupt"
    );
    let pending: Vec<i64> = store
        .clips_pending_cold_upload(10, None)
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.id)
        .collect();
    assert_eq!(pending, vec![ids[0], ids[3]]);
    assert_eq!(
        store.cold_replica_stats(None).await.unwrap().pending_count,
        2
    );
}

#[tokio::test]
async fn enrollment_floor_excludes_pre_enrollment_clips_at_selection_time() {
    // Phase 2 · Step 2.9 regression: a large pre-enrollment backlog
    // must NOT head-of-line-block eligible post-enrollment clips. The
    // floor is applied in SQL (before the LIMIT), so the oldest-first
    // batch window is filled only with upload-eligible clips — never
    // consumed entirely by skipped-but-not-drained old clips.
    let (store, _dir) = fresh_store().await;
    store
        .upsert_camera(&sample_camera(1, "front"))
        .await
        .unwrap();

    let enrolled_at = Utc::now() - Duration::minutes(30);

    // 5 pre-enrollment clips (older than the floor) …
    let mut pre_ids = Vec::new();
    for i in 0..5 {
        let started = enrolled_at - Duration::minutes(20 - i);
        pre_ids.push(insert_pending_clip(&store, 1, started).await);
    }
    // … and 2 post-enrollment clips (newer than the floor).
    let post_a = insert_pending_clip(&store, 1, enrolled_at + Duration::minutes(1)).await;
    let post_b = insert_pending_clip(&store, 1, enrolled_at + Duration::minutes(2)).await;

    // With NO floor every clip is eligible (LAN/USB-only behaviour).
    let all = store.clips_pending_cold_upload(10, None).await.unwrap();
    assert_eq!(all.len(), 7, "no floor → all pending clips eligible");

    // With the enrollment floor, only the post-enrollment clips are
    // selected — even with a LIMIT smaller than the pre-enrollment
    // backlog, the pre-enrollment clips can never crowd them out.
    let eligible = store
        .clips_pending_cold_upload(3, Some(enrolled_at))
        .await
        .unwrap();
    let eligible_ids: Vec<i64> = eligible.iter().map(|c| c.id).collect();
    assert_eq!(
        eligible_ids,
        vec![post_a, post_b],
        "floor must select only post-enrollment clips, oldest-first"
    );
    for id in &pre_ids {
        assert!(
            !eligible_ids.contains(id),
            "pre-enrollment clip {id} must be excluded at selection time"
        );
    }
}
