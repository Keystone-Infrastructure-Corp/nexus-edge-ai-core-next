#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{Duration, Utc};
use nexus_config::StoreConfig;
use nexus_store::{ClipClose, ClipDeletionReason, ClipUnlinkOutcome, NewClip, Store};
use sqlx::Row;

async fn open(dir: &std::path::Path) -> Store {
    Store::open(&StoreConfig {
        url: format!("sqlite:{}", dir.join("nexus.db").display()),
        seed_from_config: false,
        duckdb_attach: false,
        duckdb_path: dir.join("unused.duckdb"),
    })
    .await
    .unwrap()
}

async fn fixture() -> (tempfile::TempDir, Store, i64) {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path()).await;
    for id in [1, 2] {
        sqlx::query("INSERT INTO cameras (id, name, url, enabled, config_json) VALUES (?, 'cam', 'rtsp://camera', 1, '{}')")
            .bind(id).execute(store.pool()).await.unwrap();
    }
    let id = store
        .open_clip(&NewClip {
            camera_id: 1,
            started_at: Utc::now() - Duration::hours(2),
            hot_path: "1/old.mp4".into(),
            hot_handle: "local".into(),
            codec: "h264".into(),
            container: "mp4".into(),
            frame_width: 960,
            frame_height: 540,
        })
        .await
        .unwrap();
    store
        .close_clip(
            id,
            &ClipClose {
                ended_at: Utc::now() - Duration::hours(1),
                duration_ms: 60_000,
                size_bytes: 123,
                hot_path: None,
                sha256: Some("abc".into()),
            },
        )
        .await
        .unwrap();
    (dir, store, id)
}

async fn intent(store: &Store, id: i64) {
    let mut tx = store.begin_tx().await.unwrap();
    assert_eq!(
        store
            .prepare_clip_deletion_tx(&mut tx, id, ClipDeletionReason::Retention)
            .await
            .unwrap(),
        1
    );
    tx.commit().await.unwrap();
}

async fn children(store: &Store, id: i64, count: i64) {
    sqlx::query("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < ?) INSERT INTO motion_events (camera_id, clip_id, track_id, kind, captured_at, bbox_x1, bbox_y1, bbox_x2, bbox_y2, label, confidence) SELECT 1, ?, x, 'updated', '2026-01-01', 0, 0, 1, 1, 'person', 0.9 FROM n")
        .bind(count).bind(id).execute(store.pool()).await.unwrap();
}

async fn event(store: &Store, id: i64, name: &str, camera: i64) {
    sqlx::query("INSERT INTO events (event_id, camera_id, rule_id, label, severity, frame_id, captured_at, trace_id, payload_json, clip_id, alerted) VALUES (?, ?, 'r', 'person', 'high', 1, '2026-01-01', 'trace', '{}', ?, 1)")
        .bind(name).bind(camera).bind(id).execute(store.pool()).await.unwrap();
}

#[tokio::test]
async fn pressure_claim_keeps_physical_locator_and_children_until_bounded_drain() {
    let (_dir, store, id) = fixture().await;
    children(&store, id, 1025).await;
    let clip = store.get_clip(id).await.unwrap().unwrap();
    let claim = store
        .pressure_delete_clip(&clip, Utc::now() - Duration::minutes(30), &["local".into()])
        .await
        .unwrap();
    assert!(matches!(
        claim,
        nexus_store::motion::PressureDelete::Deleted { .. }
    ));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clips WHERE id = ?")
        .bind(id)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(
        count, 1,
        "claim must retain the physical locator until children and unlink resolve"
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_events WHERE clip_id = ?")
        .bind(id)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(count, 1025, "claim cannot run an unbounded cascade");
    assert!(store.get_clip(id).await.unwrap().is_none());
    let row = sqlx::query("SELECT reason, deleted_at FROM motion_clip_deletions WHERE clip_id = ?")
        .bind(id)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>(0), "pressure");
    assert!(row.get::<Option<String>, _>(1).is_none());
}

#[tokio::test]
async fn logical_claim_hides_pending_history_dispatch_and_queue() {
    let (_dir, store, id) = fixture().await;
    children(&store, id, 1).await;
    event(&store, id, "linked", 2).await;
    sqlx::query("INSERT INTO alert_sink_outbox(event_id, sink_id) VALUES ('linked', 'webhook:x')")
        .execute(store.pool())
        .await
        .unwrap();
    intent(&store, id).await;
    assert!(
        store.get_clip(id).await.unwrap().is_none(),
        "logical deletion must hide the clip before child drain"
    );
    for table in ["active_motion_events", "active_events", "active_outbox"] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(count, 0, "pending history leaked through {table}");
    }
    assert!(store.outbox_pending(10).await.unwrap().is_empty());
    assert!(store
        .upload_queue_partitions(nexus_store::RecordingSource::Ordinary, Utc::now(), None)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn logical_claim_rejects_late_children_and_preserves_known_paths_after_camera_delete() {
    let (_dir, store, id) = fixture().await;
    intent(&store, id).await;
    let inserted = sqlx::query("INSERT INTO events (event_id, camera_id, rule_id, label, severity, frame_id, captured_at, trace_id, payload_json, clip_id) VALUES ('late', 2, 'r', 'person', 'high', 1, '2026-01-01', 'trace', '{}', ?)").bind(id).execute(store.pool()).await;
    assert!(
        inserted.is_err(),
        "late events cannot replenish pending history"
    );
    store.delete_camera(1).await.unwrap();
    assert!(store
        .known_clip_paths()
        .await
        .unwrap()
        .contains(&"1/old.mp4".to_owned()));
    store.cleanup_camera_batch().await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clips WHERE id = ?")
        .bind(id)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(
        count, 1,
        "camera cleanup cannot bypass pending physical deletion"
    );
}

#[tokio::test]
async fn pending_unlink_outcomes_are_recorded_without_inventing_physical_deletion() {
    let (_dir, store, id) = fixture().await;
    intent(&store, id).await;
    assert_eq!(
        store
            .record_clip_unlink_outcome(
                id,
                Some(ClipUnlinkOutcome::Removed),
                Some(ClipUnlinkOutcome::Failed)
            )
            .await
            .unwrap(),
        1
    );
    let row = sqlx::query("SELECT media_unlink, stills_unlink, deleted_at FROM motion_clip_deletions WHERE clip_id = ?").bind(id).fetch_one(store.pool()).await.unwrap();
    assert_eq!(row.get::<String, _>(0), "removed");
    assert_eq!(row.get::<String, _>(1), "failed");
    assert!(row.get::<Option<String>, _>(2).is_none());
}

#[tokio::test]
async fn camera_overlap_preserves_first_explicit_reason() {
    let (_dir, store, id) = fixture().await;
    intent(&store, id).await;
    store.delete_camera(1).await.unwrap();
    // A physical removal must retain the earlier reason even if the camera
    // was logically deleted between the claim and this final transaction.
    sqlx::query("DELETE FROM motion_clips WHERE id = ?")
        .bind(id)
        .execute(store.pool())
        .await
        .unwrap();
    let reason: String =
        sqlx::query_scalar("SELECT reason FROM motion_clip_deletions WHERE clip_id = ?")
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(reason, "retention");
}

#[tokio::test]
async fn drain_bounds_both_delivery_fanout_and_event_pages_and_survives_restart() {
    let (dir, store, id) = fixture().await;
    children(&store, id, 1025).await;
    event(&store, id, "fanout", 2).await;
    sqlx::query("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 1025) INSERT INTO alert_sink_outbox(event_id, sink_id) SELECT 'fanout', 'sink:' || x FROM n").execute(store.pool()).await.unwrap();
    sqlx::query("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 513) INSERT INTO events (event_id, camera_id, rule_id, label, severity, frame_id, captured_at, trace_id, payload_json, clip_id) SELECT 'empty:' || x, 2, 'r', 'person', 'high', 1, '2026-01-01', 'trace', '{}', ? FROM n").bind(id).execute(store.pool()).await.unwrap();
    let clip = store.get_clip(id).await.unwrap().unwrap();
    let claim = store
        .claim_retention_clip(&clip, Utc::now())
        .await
        .unwrap()
        .unwrap();
    assert!(!store.finish_clip_deletion(id).await.unwrap());
    assert_eq!(store.drain_clip_deletion_batch(id).await.unwrap(), 512);
    drop(claim);
    store.pool().close().await;
    drop(store);
    let store = open(dir.path()).await;
    assert_eq!(
        store.pending_clip_deletion_ids(0, 100).await.unwrap(),
        vec![id]
    );
    let _claim = store.clip_operation_lock(id).write_owned().await;
    for expected in [512, 1, 512, 512, 1, 512, 2, 0] {
        let before: i64 = sqlx::query_scalar("SELECT (SELECT COUNT(*) FROM motion_events) + (SELECT COUNT(*) FROM events) + (SELECT COUNT(*) FROM alert_sink_outbox)").fetch_one(store.pool()).await.unwrap();
        assert_eq!(store.drain_clip_deletion_batch(id).await.unwrap(), expected);
        let after: i64 = sqlx::query_scalar("SELECT (SELECT COUNT(*) FROM motion_events) + (SELECT COUNT(*) FROM events) + (SELECT COUNT(*) FROM alert_sink_outbox)").fetch_one(store.pool()).await.unwrap();
        assert_eq!(
            before - after,
            expected as i64,
            "a cascade escaped the child work ceiling"
        );
        // A real writer can commit between every batch.
        sqlx::query("UPDATE cameras SET name = 'writer progressed' WHERE id = 2")
            .execute(store.pool())
            .await
            .unwrap();
    }
    assert!(
        !store.finish_clip_deletion(id).await.unwrap(),
        "children drained does not prove unlink"
    );
    store
        .record_clip_unlink_outcome(
            id,
            Some(ClipUnlinkOutcome::Removed),
            Some(ClipUnlinkOutcome::Failed),
        )
        .await
        .unwrap();
    assert!(
        !store.finish_clip_deletion(id).await.unwrap(),
        "stills failure must retain locator"
    );
    assert!(
        store
            .pending_clip_deletion_ids(0, 100)
            .await
            .unwrap()
            .is_empty(),
        "failed artifact must back off"
    );
    store
        .record_clip_unlink_outcome(id, None, Some(ClipUnlinkOutcome::NotFound))
        .await
        .unwrap();
    assert!(store.finish_clip_deletion(id).await.unwrap());
    assert!(!store.finish_clip_deletion(id).await.unwrap());
    let journal: (String, String, bool) = sqlx::query_as("SELECT media_unlink, stills_unlink, deleted_at IS NOT NULL FROM motion_clip_deletions WHERE clip_id = ?").bind(id).fetch_one(store.pool()).await.unwrap();
    assert_eq!(journal, ("removed".into(), "not_found".into(), true));
    let losses: i64 =
        sqlx::query_scalar("SELECT SUM(evicted_before_upload_count) FROM recording_minute_buckets")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(
        losses, 1,
        "resumption and finalization must not recount the claim"
    );
}

#[tokio::test]
async fn pending_claim_blocks_other_pressure_claims_and_camera_loss_is_not_duplicated() {
    let (_dir, store, id) = fixture().await;
    let clip = store.get_clip(id).await.unwrap().unwrap();
    let claim = store
        .pressure_delete_clip(&clip, Utc::now(), &["local".into()])
        .await
        .unwrap();
    let next = store
        .open_clip(&NewClip {
            camera_id: 2,
            started_at: Utc::now() - Duration::hours(2),
            hot_path: "2/next.mp4".into(),
            hot_handle: "local".into(),
            codec: "h264".into(),
            container: "mp4".into(),
            frame_width: 960,
            frame_height: 540,
        })
        .await
        .unwrap();
    store
        .close_clip(
            next,
            &ClipClose {
                ended_at: Utc::now() - Duration::hours(1),
                duration_ms: 60_000,
                size_bytes: 456,
                hot_path: None,
                sha256: Some("abc".into()),
            },
        )
        .await
        .unwrap();
    let next = store.get_clip(next).await.unwrap().unwrap();
    assert!(matches!(
        store
            .pressure_delete_clip(&next, Utc::now(), &["local".into()])
            .await
            .unwrap(),
        nexus_store::motion::PressureDelete::Pending
    ));
    store.delete_camera(1).await.unwrap();
    let losses: i64 =
        sqlx::query_scalar("SELECT SUM(evicted_before_upload_count) FROM recording_minute_buckets")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(losses, 1);
    assert!(store.pending_clip_deletion(id).await.unwrap().is_some());
    assert_eq!(store.known_clip_paths().await.unwrap().len(), 2);
    drop(claim);
}

#[tokio::test]
async fn diagnostic_copy_scrubs_pending_history_without_fabricating_completion() {
    let (dir, store, id) = fixture().await;
    event(&store, id, "hidden", 2).await;
    intent(&store, id).await;
    let path = dir.path().join("snapshot.db");
    std::fs::write(&path, store.export_scrubbed_snapshot().await.unwrap()).unwrap();
    let snapshot = sqlx::sqlite::SqlitePoolOptions::new()
        .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(path))
        .await
        .unwrap();
    let physical: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clips")
        .fetch_one(&snapshot)
        .await
        .unwrap();
    assert_eq!(
        physical, 0,
        "private diagnostics should omit pending history"
    );
    let journal: Option<String> =
        sqlx::query_scalar("SELECT deleted_at FROM motion_clip_deletions WHERE clip_id = ?")
            .bind(id)
            .fetch_one(&snapshot)
            .await
            .unwrap();
    assert!(journal.is_none(), "scrubbing is not a physical deletion");
    for view in [
        "active_motion_clips",
        "active_motion_events",
        "active_events",
    ] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {view}"))
            .fetch_one(&snapshot)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }
    assert!(store.pending_clip_deletion(id).await.unwrap().is_some());
}

#[tokio::test]
async fn pending_camera_locator_does_not_starve_other_camera_cleanup() {
    let (_dir, store, id) = fixture().await;
    sqlx::query("INSERT INTO cameras (id, name, url, enabled, config_json) VALUES (3, 'live', 'rtsp://camera', 1, '{}')")
        .execute(store.pool()).await.unwrap();
    sqlx::query("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 1025) INSERT INTO motion_events (camera_id, clip_id, track_id, kind, captured_at, bbox_x1, bbox_y1, bbox_x2, bbox_y2, label, confidence) SELECT 3, ?, x, 'updated', '2026-01-01', 0, 0, 1, 1, 'person', 0.9 FROM n")
        .bind(id).execute(store.pool()).await.unwrap();
    intent(&store, id).await;
    sqlx::query("INSERT INTO events (event_id, camera_id, rule_id, label, severity, frame_id, captured_at, trace_id, payload_json) VALUES ('other', 2, 'r', 'person', 'high', 1, '2026-01-01', 'trace', '{}')").execute(store.pool()).await.unwrap();
    store.delete_camera(1).await.unwrap();
    store.delete_camera(2).await.unwrap();
    for _ in 0..4 {
        store.cleanup_camera_batch().await.unwrap();
    }
    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM cameras WHERE id = 2")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(
        remaining, 0,
        "one pending locator cannot starve another camera's cleanup"
    );
    assert!(store.pending_clip_deletion(id).await.unwrap().is_some());
    let pending_children: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM motion_events WHERE clip_id = ?")
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(
        pending_children, 1025,
        "the pending worker owns cross-camera children of its reserved locator"
    );
}

#[tokio::test]
async fn camera_cleanup_shifted_pending_prefix_never_cascades_large_children() {
    let (_dir, store, pending) = fixture().await;
    sqlx::query("UPDATE motion_clips SET started_at = '2000-01-01T00:00:00Z' WHERE id = ?")
        .bind(pending)
        .execute(store.pool())
        .await
        .unwrap();
    intent(&store, pending).await;
    sqlx::query("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 511) INSERT INTO motion_clips (camera_id, started_at, hot_handle, hot_path) SELECT 1, '2001-01-01T00:00:00Z', 'local', 'empty-' || x || '.mp4' FROM n")
        .execute(store.pool()).await.unwrap();
    let large: i64 = sqlx::query_scalar("INSERT INTO motion_clips (camera_id, started_at, hot_handle, hot_path) VALUES (1, '2002-01-01T00:00:00Z', 'local', 'large.mp4') RETURNING id")
        .fetch_one(store.pool()).await.unwrap();
    sqlx::query("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 65536) INSERT INTO motion_events (camera_id, clip_id, track_id, kind, captured_at, bbox_x1, bbox_y1, bbox_x2, bbox_y2, label, confidence) SELECT 2, ?, x, 'updated', '2026-01-01', 0, 0, 1, 1, 'person', 0.9 FROM n")
        .bind(large).execute(store.pool()).await.unwrap();
    store.delete_camera(1).await.unwrap();
    assert!(store.cleanup_camera_batch().await.unwrap());
    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_events WHERE clip_id = ?")
        .bind(large)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let removed = 65536 - remaining;
    assert!(
        (1..=512).contains(&removed),
        "camera cleanup escaped its child work ceiling: removed {removed}"
    );
    let parents: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clips WHERE camera_id = 1")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(
        parents, 513,
        "parent deletion must wait for the matching nonpending child prefix"
    );
}

#[tokio::test]
async fn late_writes_cannot_replenish_a_claimed_clip() {
    let (_dir, store, id) = fixture().await;
    children(&store, id, 1).await;
    event(&store, id, "pending", 1).await;
    sqlx::query("INSERT INTO events (event_id, camera_id, rule_id, label, severity, frame_id, captured_at, trace_id, payload_json) VALUES ('unattached', 2, 'r', 'person', 'high', 1, '2026-01-01', 'trace', '{}')").execute(store.pool()).await.unwrap();
    intent(&store, id).await;
    assert!(
        sqlx::query("UPDATE events SET clip_id = ? WHERE event_id = 'unattached'")
            .bind(id)
            .execute(store.pool())
            .await
            .is_err()
    );
    assert!(sqlx::query(
        "INSERT INTO alert_sink_outbox(event_id, sink_id) VALUES ('pending', 'late')"
    )
    .execute(store.pool())
    .await
    .is_err());
    assert!(sqlx::query("INSERT INTO motion_events(camera_id, clip_id, track_id, kind, captured_at, bbox_x1, bbox_y1, bbox_x2, bbox_y2, label, confidence) VALUES (2, ?, 3, 'updated', '2026-01-01', 0, 0, 1, 1, 'person', 0.9)").bind(id).execute(store.pool()).await.is_err());
    let changed = sqlx::query("UPDATE motion_clips SET hot_path = 'changed.mp4' WHERE id = ?")
        .bind(id)
        .execute(store.pool())
        .await
        .unwrap()
        .rows_affected();
    assert_eq!(changed, 0);
    assert_eq!(
        store
            .pending_clip_deletion(id)
            .await
            .unwrap()
            .unwrap()
            .clip
            .hot_path
            .as_deref(),
        Some("1/old.mp4")
    );
}

#[tokio::test]
async fn claim_accounts_selected_held_uploaded_and_pre_floor_once() {
    for (mode, alerted, uploaded, before_floor, want_loss, want_held) in [
        ("all", false, false, false, 1, 0),
        ("rule_matches", false, false, false, 0, 1),
        ("rule_matches", true, false, false, 1, 0),
        ("all", false, true, false, 0, 0),
        ("all", false, false, true, 0, 0),
    ] {
        let (_dir, store, id) = fixture().await;
        sqlx::query(
            "UPDATE storage_cold_replica SET upload_selection = ?, upload_all_since = NULL",
        )
        .bind(mode)
        .execute(store.pool())
        .await
        .unwrap();
        if alerted {
            event(&store, id, "selected", 1).await;
        }
        if uploaded {
            store
                .mark_cold_replicated(
                    id,
                    &nexus_store::ClipColdMark {
                        cold_handle: "local".into(),
                        cold_path: "cloud/old".into(),
                        cold_uploaded_at: Utc::now(),
                    },
                )
                .await
                .unwrap();
        }
        if before_floor {
            store
                .set_cloud_enrollment(&nexus_store::cloud::CloudEnrollment {
                    core_id: "11111111-2222-3333-4444-555555555555".into(),
                    gateway_url: "wss://gateway.test/v1/tunnel".into(),
                    cert_pem: "x".into(),
                    private_key_pem: "x".into(),
                    ca_chain_pem: "x".into(),
                    entitlement_jwt: "x".into(),
                    signing_key_pem: None,
                    signing_kid: None,
                    enrolled_at: Utc::now(),
                    attach_replay_after: None,
                    server_cert_pem: None,
                    server_private_key_pem: None,
                    ssh_ca_public_key: None,
                })
                .await
                .unwrap();
        }
        let clip = store.get_clip(id).await.unwrap().unwrap();
        if uploaded {
            drop(
                store
                    .claim_retention_clip(&clip, Utc::now())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        } else {
            drop(
                store
                    .pressure_delete_clip(&clip, Utc::now(), &["local".into()])
                    .await
                    .unwrap(),
            );
        }
        let _transfer = store.begin_transfer(nexus_store::RecordingSource::Ordinary, id);
        let snapshot = store
            .recording_delivery_stats(Utc::now, None)
            .await
            .unwrap();
        assert_eq!(snapshot.ordinary.ready.count, 0);
        assert_eq!(snapshot.ordinary.in_flight.unwrap().count, 0);
        store.delete_camera(1).await.unwrap();
        while store.drain_clip_deletion_batch(id).await.unwrap() > 0 {}
        store
            .record_clip_unlink_outcome(
                id,
                Some(ClipUnlinkOutcome::NotFound),
                Some(ClipUnlinkOutcome::NotFound),
            )
            .await
            .unwrap();
        assert!(store.finish_clip_deletion(id).await.unwrap());
        let counts: (i64, i64) = sqlx::query_as("SELECT COALESCE(SUM(evicted_before_upload_count),0), COALESCE(SUM(held_pressure_deleted_count),0) FROM recording_minute_buckets").fetch_one(store.pool()).await.unwrap();
        assert_eq!(
            counts,
            (want_loss, want_held),
            "mode={mode}, alerted={alerted}, uploaded={uploaded}, before_floor={before_floor}"
        );
    }
}

#[tokio::test]
async fn late_upload_compensates_pending_loss_without_reviving_the_locator() {
    let (_dir, store, id) = fixture().await;
    let clip = store.get_clip(id).await.unwrap().unwrap();
    let _claim = store
        .pressure_delete_clip(&clip, Utc::now(), &["local".into()])
        .await
        .unwrap();
    store
        .mark_cold_uploaded(
            id,
            &nexus_store::ClipColdMark {
                cold_handle: "local".into(),
                cold_path: "remote".into(),
                cold_uploaded_at: Utc::now(),
            },
            None,
        )
        .await
        .unwrap();
    let counts: (i64, i64) = sqlx::query_as("SELECT SUM(evicted_before_upload_count), SUM(delivered_bytes) FROM recording_minute_buckets").fetch_one(store.pool()).await.unwrap();
    assert_eq!(counts, (0, 123));
    assert!(store.get_clip(id).await.unwrap().is_none());
    assert!(store.pending_clip_deletion(id).await.unwrap().is_some());
}

#[tokio::test]
async fn pending_alert_clip_stops_selecting_its_neighbour() {
    let (_dir, store, id) = fixture().await;
    sqlx::query("UPDATE storage_cold_replica SET upload_selection = 'rule_matches'")
        .execute(store.pool())
        .await
        .unwrap();
    // The neighbour gate intentionally bounds capture length to real recorder clips.
    sqlx::query("UPDATE motion_clips SET started_at = ? WHERE id = ?")
        .bind((Utc::now() - Duration::minutes(61)).to_rfc3339())
        .bind(id)
        .execute(store.pool())
        .await
        .unwrap();
    let source = store.get_clip(id).await.unwrap().unwrap();
    event(&store, id, "selecting", 1).await;
    let started = source.ended_at.unwrap() + Duration::seconds(5);
    let neighbour = store
        .open_clip(&NewClip {
            camera_id: 1,
            started_at: started,
            hot_path: "1/next.mp4".into(),
            hot_handle: "local".into(),
            codec: "h264".into(),
            container: "mp4".into(),
            frame_width: 960,
            frame_height: 540,
        })
        .await
        .unwrap();
    store
        .close_clip(
            neighbour,
            &ClipClose {
                ended_at: started + Duration::seconds(10),
                duration_ms: 10000,
                size_bytes: 456,
                hot_path: None,
                sha256: Some("abc".into()),
            },
        )
        .await
        .unwrap();
    let before = store
        .upload_queue_partitions(nexus_store::RecordingSource::Ordinary, Utc::now(), None)
        .await
        .unwrap();
    assert!(before.contains(&(neighbour, nexus_store::QueuePartition::Ready)));
    let _claim = store
        .claim_retention_clip(&source, Utc::now())
        .await
        .unwrap()
        .unwrap();
    let after = store
        .upload_queue_partitions(nexus_store::RecordingSource::Ordinary, Utc::now(), None)
        .await
        .unwrap();
    assert_eq!(after, vec![(neighbour, nexus_store::QueuePartition::Held)]);
}
