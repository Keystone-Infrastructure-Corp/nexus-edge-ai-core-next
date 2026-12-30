//! Disposable Store rehearsal for the offline database recovery runbook.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use chrono::{Duration, Utc};
use nexus_config::{CameraConfig, StoreConfig};
use nexus_store::{ClipClose, EventStore, MotionEventKind, NewClip, NewMotionEvent, Store};
use nexus_types::{AlertEvent, Artifacts, BBox, Severity};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{ConnectOptions, Connection, SqlitePool};
use url::Url;
use uuid::Uuid;

fn config(path: &Path) -> StoreConfig {
    StoreConfig {
        url: format!("sqlite:{}?mode=rwc", path.display()),
        seed_from_config: false,
        duckdb_attach: false,
        duckdb_path: path.with_extension("unused.duckdb"),
    }
}

fn file_bytes(path: &Path) -> u64 {
    fs::metadata(path)
        .map(|metadata| metadata.len())
        .unwrap_or(0)
}

async fn pages(pool: &SqlitePool) -> (i64, i64, i64) {
    (
        sqlx::query_scalar("PRAGMA page_size")
            .fetch_one(pool)
            .await
            .unwrap(),
        sqlx::query_scalar("PRAGMA page_count")
            .fetch_one(pool)
            .await
            .unwrap(),
        sqlx::query_scalar("PRAGMA freelist_count")
            .fetch_one(pool)
            .await
            .unwrap(),
    )
}

async fn inspect(path: &Path) -> (Vec<String>, i64, i64, i64, String) {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(SqliteConnectOptions::new().filename(path).read_only(true))
        .await
        .unwrap();
    let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(integrity, "ok", "{}", path.display());
    assert!(
        sqlx::query("PRAGMA foreign_key_check")
            .fetch_all(&pool)
            .await
            .unwrap()
            .is_empty(),
        "foreign keys in {}",
        path.display()
    );
    let schema = sqlx::query_scalar(
        "SELECT type || ':' || name || ':' || COALESCE(sql, '') FROM sqlite_master ORDER BY type, name",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let version = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&pool)
        .await
        .unwrap();
    let cameras = sqlx::query_scalar("SELECT COUNT(*) FROM cameras WHERE name = 'front'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let clips = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clips WHERE size_bytes = 1234")
        .fetch_one(&pool)
        .await
        .unwrap();
    let event: String = sqlx::query_scalar("SELECT event_id FROM events WHERE label = 'person'")
        .fetch_one(&pool)
        .await
        .unwrap();
    pool.close().await;
    (schema, version, cameras, clips, event)
}

#[tokio::test]
async fn offline_backup_and_vacuum_preserve_store_and_refuse_existing_destination() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.db");
    let backup = dir.path().join("backup.db");
    let compacted = dir.path().join("compacted.db");
    let occupied = dir.path().join("occupied.db");
    let store = Store::open(&config(&source)).await.unwrap();
    store
        .upsert_camera(&CameraConfig {
            id: 1,
            name: "front".into(),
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
            behavior: Default::default(),
            onvif: Default::default(),
            talk_down: Default::default(),
            zones: vec![],
        })
        .await
        .unwrap();
    let started = Utc::now() - Duration::minutes(2);
    let clip = store
        .open_clip(&NewClip {
            camera_id: 1,
            started_at: started,
            hot_path: "1/clip.mp4".into(),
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
            clip,
            &ClipClose {
                ended_at: started + Duration::seconds(30),
                duration_ms: 30_000,
                size_bytes: 1234,
                hot_path: None,
                sha256: None,
            },
        )
        .await
        .unwrap();
    let alert = AlertEvent {
        event_id: Uuid::now_v7(),
        camera_id: 1,
        rule_id: "rule.test".into(),
        track_id: Some(42),
        label: "person".into(),
        severity: Severity::Medium,
        bbox: None,
        frame_id: 100,
        captured_at: started,
        trace_id: "trace-1".into(),
        artifacts: Artifacts::default(),
        context: serde_json::Map::new(),
        frame_w: 0,
        frame_h: 0,
    };
    store.record_event(&alert).await.unwrap();
    store
        .link_event_to_clip(&alert.event_id.to_string(), clip)
        .await
        .unwrap();

    let payload = "x".repeat(1024 * 1024);
    let mut synthetic_ids = Vec::new();
    for track_id in 1..=4 {
        let id = store
            .insert_motion_event(&NewMotionEvent {
                camera_id: 1,
                clip_id: clip,
                track_id,
                kind: MotionEventKind::Updated,
                captured_at: started + Duration::seconds(track_id as i64),
                bbox: BBox {
                    x1: 1.0,
                    y1: 1.0,
                    x2: 2.0,
                    y2: 2.0,
                },
                label: "synthetic".into(),
                confidence: 0.5,
                attributes_json: payload.clone(),
            })
            .await
            .unwrap();
        synthetic_ids.push(id);
    }
    for id in synthetic_ids {
        sqlx::query("DELETE FROM motion_events WHERE id = ?")
            .bind(id)
            .execute(store.pool())
            .await
            .unwrap();
    }
    let before = pages(store.pool()).await;
    assert!(before.2 > 0, "deleted payload must leave reusable pages");
    let wal = PathBuf::from(format!("{}-wal", source.display()));
    let wal_before = file_bytes(&wal);
    let (busy, log, checkpointed): (i64, i64, i64) =
        sqlx::query_as("PRAGMA wal_checkpoint(TRUNCATE)")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(busy, 0, "busy checkpoint cannot qualify an offline copy");
    assert_eq!(log, checkpointed, "WAL frames must all be checkpointed");
    store.pool().close().await;
    drop(store);
    assert_eq!(file_bytes(&wal), 0, "copy only after WAL is drained");

    let source_bytes = file_bytes(&source);
    assert_eq!(fs::copy(&source, &backup).unwrap(), source_bytes);
    let expected = inspect(&source).await;
    assert_eq!(inspect(&backup).await, expected);
    assert_eq!(expected.2, 1);
    assert_eq!(expected.3, 1);
    assert_eq!(expected.4, alert.event_id.to_string());

    fs::write(&occupied, b"existing destination").unwrap();
    let mut connection = SqliteConnectOptions::new()
        .filename(&backup)
        .create_if_missing(false)
        .connect()
        .await
        .unwrap();
    let rejected = format!("VACUUM INTO '{}'", occupied.display());
    assert!(sqlx::query(&rejected)
        .execute(&mut connection)
        .await
        .is_err());
    assert_eq!(fs::read(&occupied).unwrap(), b"existing destination");
    assert_eq!(inspect(&source).await, expected);
    assert_eq!(inspect(&backup).await, expected);

    let command = format!("VACUUM INTO '{}'", compacted.display());
    let started_at = Instant::now();
    sqlx::query(&command)
        .execute(&mut connection)
        .await
        .unwrap();
    let elapsed = started_at.elapsed();
    connection.close().await.unwrap();
    let compacted_bytes = file_bytes(&compacted);
    assert!(compacted_bytes < source_bytes);
    assert_eq!(inspect(&compacted).await, expected);
    assert_eq!(inspect(&source).await, expected);
    assert_eq!(inspect(&backup).await, expected);
    let compacted_pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&compacted)
                .read_only(true),
        )
        .await
        .unwrap();
    let after = pages(&compacted_pool).await;
    compacted_pool.close().await;

    let reopened = Store::open(&config(&compacted)).await.unwrap();
    assert_eq!(reopened.list_cameras().await.unwrap()[0].name, "front");
    assert!(reopened.get_clip(clip).await.unwrap().is_some());
    assert!(reopened
        .get_event(&alert.event_id.to_string())
        .await
        .unwrap()
        .is_some());
    let new_started = Utc::now();
    let new_clip = reopened
        .open_clip(&NewClip {
            camera_id: 1,
            started_at: new_started,
            hot_path: "1/new.mp4".into(),
            codec: "h264".into(),
            container: "mp4".into(),
            hot_handle: "local".into(),
            frame_width: 960,
            frame_height: 540,
        })
        .await
        .unwrap();
    reopened
        .close_clip(
            new_clip,
            &ClipClose {
                ended_at: new_started + Duration::seconds(5),
                duration_ms: 5_000,
                size_bytes: 42,
                hot_path: None,
                sha256: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        reopened
            .get_clip(new_clip)
            .await
            .unwrap()
            .unwrap()
            .size_bytes,
        42
    );
    reopened.pool().close().await;

    println!(
        "rehearsal source={} backup={} compacted={} before_page_size={} before_pages={} before_reusable_pages={} before_logical_allocated={} before_reusable_bytes={} after_page_size={} after_pages={} after_reusable_pages={} after_logical_allocated={} after_reusable_bytes={} wal_before={} checkpoint=({busy},{log},{checkpointed}) vacuum_ms={}",
        source_bytes,
        file_bytes(&backup),
        compacted_bytes,
        before.0,
        before.1,
        before.2,
        before.0 * before.1,
        before.0 * before.2,
        after.0,
        after.1,
        after.2,
        after.0 * after.1,
        after.0 * after.2,
        wal_before,
        elapsed.as_millis()
    );
}
