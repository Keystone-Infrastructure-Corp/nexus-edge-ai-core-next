#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{Duration, Utc};
use nexus_config::StoreConfig;
use nexus_store::{ClipClose, NewClip, Store};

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

async fn fixture() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path()).await;
    sqlx::query("INSERT INTO cameras (id, name, url, enabled, config_json) VALUES (1, 'cam', 'rtsp://camera', 1, '{}')")
        .execute(store.pool()).await.unwrap();
    (dir, store)
}

fn new_clip() -> NewClip {
    NewClip {
        camera_id: 1,
        started_at: Utc::now() - Duration::hours(1),
        hot_path: "1/old.partial.mp4".into(),
        hot_handle: "local".into(),
        codec: "h264".into(),
        container: "mp4".into(),
        frame_width: 960,
        frame_height: 540,
    }
}

#[tokio::test]
async fn ownership_is_registered_before_the_new_row_is_visible() {
    let (_dir, store) = fixture().await;
    // Holding the next ID's lock makes the insertion pause at registration.
    // Another pool connection must not observe the INSERT before ownership.
    let held = store.clip_operation_lock(1).write_owned().await;
    let writer = store.clone();
    let task = tokio::spawn(async move { writer.open_owned_clip(&new_clip()).await.unwrap() });
    let mut probe = store.pool().acquire().await.unwrap();
    sqlx::query("PRAGMA busy_timeout = 0")
        .execute(&mut *probe)
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if sqlx::query("BEGIN IMMEDIATE")
                .execute(&mut *probe)
                .await
                .is_err()
            {
                break;
            }
            sqlx::query("ROLLBACK").execute(&mut *probe).await.unwrap();
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("owned open must still hold its insert transaction while ownership is blocked");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clips")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "unowned insert became visible before registration"
    );
    drop(held);
    let (id, ownership) = task.await.unwrap();
    assert!(store.get_clip(id).await.unwrap().is_some());
    assert!(store.clip_operation_lock(id).try_write_owned().is_err());
    drop(ownership);
    assert!(store.clip_operation_lock(id).try_write_owned().is_ok());
}

#[tokio::test]
async fn current_process_rows_never_become_abandoned_by_age() {
    let (_dir, store) = fixture().await;
    let id = store.open_clip(&new_clip()).await.unwrap();
    let row = store.get_clip(id).await.unwrap().unwrap();
    let before = Utc::now() - Duration::minutes(10);
    assert!(store
        .abandoned_clip_candidates(before, 0, 100)
        .await
        .unwrap()
        .is_empty());
    assert!(store
        .delete_abandoned_clip(&row, before)
        .await
        .unwrap()
        .is_none());
    assert!(store.get_clip(id).await.unwrap().is_some());
}

#[tokio::test]
async fn abandoned_claim_revalidates_owner_close_and_path_before_deletion() {
    let (dir, store) = fixture().await;
    let id = store.open_clip(&new_clip()).await.unwrap();
    store.pool().close().await;
    drop(store);
    let store = open(dir.path()).await;
    let before = Utc::now() - Duration::minutes(10);
    let row = store
        .abandoned_clip_candidates(before, 0, 100)
        .await
        .unwrap()
        .remove(0);
    let owner = store.clip_operation_lock(id).read_owned().await;
    assert!(store
        .delete_abandoned_clip(&row, before)
        .await
        .unwrap()
        .is_none());
    drop(owner);
    sqlx::query("UPDATE motion_clips SET hot_path = '1/changed.mp4' WHERE id = ?")
        .bind(id)
        .execute(store.pool())
        .await
        .unwrap();
    assert!(store
        .delete_abandoned_clip(&row, before)
        .await
        .unwrap()
        .is_none());
    let changed = store.get_clip(id).await.unwrap().unwrap();
    store
        .close_clip(
            id,
            &ClipClose {
                ended_at: Utc::now(),
                duration_ms: 5000,
                size_bytes: 123,
                hot_path: None,
                sha256: Some("abc".into()),
            },
        )
        .await
        .unwrap();
    assert!(store
        .delete_abandoned_clip(&changed, before)
        .await
        .unwrap()
        .is_none());
    assert!(store.get_clip(id).await.unwrap().is_some());
}

#[tokio::test]
async fn abandoned_claim_keeps_exclusive_ownership_through_unlink_and_journals_atomically() {
    let (dir, store) = fixture().await;
    let id = store.open_clip(&new_clip()).await.unwrap();
    store.pool().close().await;
    drop(store);
    let store = open(dir.path()).await;
    let row = store.get_clip(id).await.unwrap().unwrap();
    let before = Utc::now() - Duration::minutes(10);
    sqlx::query("CREATE TRIGGER reject_deletion BEFORE INSERT ON motion_clip_deletions BEGIN SELECT RAISE(ABORT, 'injected delete failure'); END")
        .execute(store.pool()).await.unwrap();
    assert!(store.delete_abandoned_clip(&row, before).await.is_err());
    assert!(store.get_clip(id).await.unwrap().is_some());
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM motion_clip_deletions WHERE clip_id = ?")
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(count, 0, "failed deletion committed its journal intent");
    sqlx::query("DROP TRIGGER reject_deletion")
        .execute(store.pool())
        .await
        .unwrap();
    let claim = store
        .delete_abandoned_clip(&row, before)
        .await
        .unwrap()
        .unwrap();
    assert!(store.get_clip(id).await.unwrap().is_none());
    assert!(store.clip_operation_lock(id).try_read_owned().is_err());
    let reason: String = sqlx::query_scalar(
        "SELECT reason FROM motion_clip_deletions WHERE clip_id = ? AND deleted_at IS NULL",
    )
    .bind(id)
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(reason, "abandoned");
    drop(claim);
    assert!(store.clip_operation_lock(id).try_read_owned().is_ok());
}
