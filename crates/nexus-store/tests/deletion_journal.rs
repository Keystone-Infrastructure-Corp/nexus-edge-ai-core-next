#![allow(clippy::unwrap_used)]

use chrono::{Duration, Utc};
use nexus_config::StoreConfig;
use nexus_store::{ClipClose, ClipColdMark, ClipDeletionReason, ClipUnlinkOutcome, NewClip, Store};
use sqlx::Row;

async fn fixture() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&StoreConfig {
        url: format!("sqlite:{}", dir.path().join("nexus.db").display()),
        seed_from_config: false,
        duckdb_attach: false,
        duckdb_path: dir.path().join("unused.duckdb"),
    })
    .await
    .unwrap();
    sqlx::query("INSERT INTO cameras (id, name, url, enabled, config_json) VALUES (1, 'cam', 'rtsp://user:secret@camera', 1, '{}')")
        .execute(store.pool()).await.unwrap();
    (dir, store)
}

async fn clip(store: &Store) -> i64 {
    store
        .open_clip(&NewClip {
            camera_id: 1,
            started_at: Utc::now() - Duration::minutes(1),
            hot_path: "1/private.partial.mp4".into(),
            codec: "h264".into(),
            container: "mp4".into(),
            hot_handle: "local".into(),
            frame_width: 960,
            frame_height: 540,
        })
        .await
        .unwrap()
}

async fn has_journal(store: &Store) {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'motion_clip_deletions')",
    ).fetch_one(store.pool()).await.unwrap();
    assert!(
        exists,
        "physical clip removals need durable evidence independent of delivery receipts"
    );
}

#[tokio::test]
async fn direct_deletion_records_truthful_unknown_and_survives_restart() {
    let (dir, store) = fixture().await;
    let id = clip(&store).await;
    sqlx::query("DELETE FROM motion_clips WHERE id = ?")
        .bind(id)
        .execute(store.pool())
        .await
        .unwrap();
    has_journal(&store).await;
    let row = sqlx::query("SELECT * FROM motion_clip_deletions WHERE clip_id = ?")
        .bind(id)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>("reason"), "unclassified");
    assert_eq!(row.get::<i64, _>("camera_id"), 1);
    assert_eq!(row.get::<i64, _>("had_hot_copy"), 1);
    assert_eq!(row.get::<i64, _>("had_cold_copy"), 0);
    assert!(row.get::<Option<bool>, _>("selected").is_none());
    assert!(row.get::<Option<String>, _>("deleted_at").is_some());
    assert_eq!(row.get::<String, _>("media_unlink"), "pending");
    drop(store);
    let reopened = Store::open(&StoreConfig {
        url: format!("sqlite:{}", dir.path().join("nexus.db").display()),
        seed_from_config: false,
        duckdb_attach: false,
        duckdb_path: dir.path().join("unused.duckdb"),
    })
    .await
    .unwrap();
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM motion_clip_deletions WHERE clip_id = ?")
            .bind(id)
            .fetch_one(reopened.pool())
            .await
            .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn discard_records_reason_and_selection_before_detaching_alert() {
    let (_dir, store) = fixture().await;
    let id = clip(&store).await;
    sqlx::query("UPDATE storage_cold_replica SET upload_selection = 'rule_matches'")
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("INSERT INTO events (event_id, camera_id, rule_id, label, severity, frame_id, captured_at, trace_id, payload_json, clip_id, alerted) VALUES ('alert', 1, 'r', 'person', 'high', 1, '2026-01-01', 'trace', '{}', ?, 1)")
        .bind(id).execute(store.pool()).await.unwrap();
    store.discard_clip_metadata(id).await.unwrap();
    has_journal(&store).await;
    let row = sqlx::query("SELECT reason, selected FROM motion_clip_deletions WHERE clip_id = ?")
        .bind(id)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>(0), "recorder_discard");
    assert_eq!(row.get::<Option<bool>, _>(1), Some(true));
    let link: Option<i64> =
        sqlx::query_scalar("SELECT clip_id FROM events WHERE event_id = 'alert'")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(link, None);
}

#[tokio::test]
async fn camera_cleanup_remains_bounded_and_attributes_every_physical_removal() {
    let (_dir, store) = fixture().await;
    for _ in 0..513 {
        clip(&store).await;
    }
    store.delete_camera(1).await.unwrap();
    has_journal(&store).await;
    let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clip_deletions")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(before, 0, "logical removal is not a physical deletion");
    assert!(store.cleanup_camera_batch().await.unwrap());
    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clips")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(remaining, 1, "cleanup must keep its existing batch bound");
    while store.cleanup_camera_batch().await.unwrap() {}
    let counts: (i64, i64) = sqlx::query_as("SELECT COUNT(*), COUNT(selected) FROM motion_clip_deletions WHERE reason = 'camera_deleted' AND deleted_at IS NOT NULL")
        .fetch_one(store.pool()).await.unwrap();
    assert_eq!(counts, (513, 0));
}

#[tokio::test]
async fn late_upload_compensation_does_not_remove_deletion_evidence() {
    let (_dir, store) = fixture().await;
    let id = clip(&store).await;
    store
        .close_clip(
            id,
            &ClipClose {
                ended_at: Utc::now(),
                duration_ms: 60_000,
                size_bytes: 321,
                hot_path: None,
                sha256: Some("abc".into()),
            },
        )
        .await
        .unwrap();
    store.cascade_delete_clip_metadata(id).await.unwrap();
    has_journal(&store).await;
    store
        .mark_cold_uploaded(
            id,
            &ClipColdMark {
                cold_handle: "local".into(),
                cold_path: "remote".into(),
                cold_uploaded_at: Utc::now(),
            },
            None,
        )
        .await
        .unwrap();
    let receipts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM motion_clip_evictions WHERE clip_id = ?")
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(receipts, 0);
    let evidence: i64 =
        sqlx::query_scalar("SELECT size_bytes FROM motion_clip_deletions WHERE clip_id = ?")
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(evidence, 321);
}

#[tokio::test]
async fn rollback_keeps_the_clip_without_deletion_evidence() {
    let (_dir, store) = fixture().await;
    let id = clip(&store).await;
    has_journal(&store).await;
    let mut tx = store.begin_tx().await.unwrap();
    sqlx::query("DELETE FROM motion_clips WHERE id = ?")
        .bind(id)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert!(store.get_clip(id).await.unwrap().is_some());
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clip_deletions")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn diagnostics_keeps_real_evidence_without_journaling_private_copy_cleanup() {
    let (dir, store) = fixture().await;
    let removed = clip(&store).await;
    store.discard_clip_metadata(removed).await.unwrap();
    let pending = clip(&store).await;
    store.delete_camera(1).await.unwrap();
    has_journal(&store).await;
    let bytes = store.export_scrubbed_snapshot().await.unwrap();
    assert!(!bytes
        .windows(b"user:secret".len())
        .any(|w| w == b"user:secret"));
    let path = dir.path().join("snapshot.db");
    std::fs::write(&path, bytes).unwrap();
    let snapshot = sqlx::sqlite::SqlitePoolOptions::new()
        .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(path))
        .await
        .unwrap();
    let rows: Vec<i64> = sqlx::query_scalar("SELECT clip_id FROM motion_clip_deletions")
        .fetch_all(&snapshot)
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![removed],
        "snapshot sanitation must not fabricate a deletion of {pending}"
    );
    let live_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clips WHERE id = ?")
        .bind(pending)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(live_count, 1, "only the snapshot was sanitized");
}

#[tokio::test]
async fn reason_intent_is_not_deletion_and_unlink_results_are_independent() {
    let (_dir, store) = fixture().await;
    let id = clip(&store).await;
    let mut tx = store.begin_tx().await.unwrap();
    assert_eq!(
        store
            .prepare_clip_deletion_tx(&mut tx, id, ClipDeletionReason::Retention)
            .await
            .unwrap(),
        1
    );
    tx.commit().await.unwrap();
    let deleted: Option<String> =
        sqlx::query_scalar("SELECT deleted_at FROM motion_clip_deletions WHERE clip_id = ?")
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(deleted, None);
    assert_eq!(
        store
            .record_clip_unlink_outcome(id, Some(ClipUnlinkOutcome::Removed), None)
            .await
            .unwrap(),
        1
    );

    let mut tx = store.begin_tx().await.unwrap();
    assert_eq!(
        store
            .prepare_clip_deletion_tx(&mut tx, id, ClipDeletionReason::Pressure)
            .await
            .unwrap(),
        0
    );
    sqlx::query("DELETE FROM motion_clips WHERE id = ?")
        .bind(id)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        store
            .record_clip_unlink_outcome(id, Some(ClipUnlinkOutcome::Removed), None)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .record_clip_unlink_outcome(id, None, Some(ClipUnlinkOutcome::Failed))
            .await
            .unwrap(),
        1
    );
    let result: (String, String, String, bool) = sqlx::query_as("SELECT reason, media_unlink, stills_unlink, unlink_updated_at IS NOT NULL FROM motion_clip_deletions WHERE clip_id = ?")
        .bind(id).fetch_one(store.pool()).await.unwrap();
    assert_eq!(
        result,
        ("retention".into(), "removed".into(), "failed".into(), true)
    );
    assert_eq!(
        store
            .record_clip_unlink_outcome(id, None, None)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn pruning_is_bounded_and_keeps_pending_intents_and_thirty_day_boundary() {
    let (_dir, store) = fixture().await;
    let now = Utc::now();
    let old = (now - Duration::days(31)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let boundary = (now - Duration::days(30)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    sqlx::query("WITH RECURSIVE ids(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM ids WHERE id < 515)
        INSERT INTO motion_clip_deletions (clip_id, camera_id, started_at, size_bytes, had_hot_copy, had_cold_copy, reason, deleted_at)
        SELECT id, 1, ?1, 0, 1, 0, 'unclassified', ?1 FROM ids")
        .bind(&old).execute(store.pool()).await.unwrap();
    sqlx::query(
        "UPDATE motion_clip_deletions SET deleted_at = NULL, intended_at = ? WHERE clip_id = 514",
    )
    .bind(&old)
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::query("UPDATE motion_clip_deletions SET deleted_at = ? WHERE clip_id = 515")
        .bind(&boundary)
        .execute(store.pool())
        .await
        .unwrap();
    assert_eq!(store.prune_clip_deletions(now, 0).await.unwrap(), 0);
    assert_eq!(
        store.prune_clip_deletions(now, u32::MAX).await.unwrap(),
        512
    );
    assert_eq!(store.prune_clip_deletions(now, 10).await.unwrap(), 1);
    assert_eq!(store.prune_clip_deletions(now, 10).await.unwrap(), 0);
    let remaining: Vec<i64> =
        sqlx::query_scalar("SELECT clip_id FROM motion_clip_deletions ORDER BY clip_id")
            .fetch_all(store.pool())
            .await
            .unwrap();
    assert_eq!(remaining, vec![514, 515]);
}
