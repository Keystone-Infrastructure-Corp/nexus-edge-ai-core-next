//! `Store::list_readable_cameras` returns the camera rows this build can read
//! and the ids of those it cannot. Boot and the reconciler read with it, so a
//! row it cannot read must be reported, never a panic that takes them down;
//! `list_cameras`, which needs every row, must fail on it, not panic.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;

use nexus_config::{CameraConfig, StoreConfig};
use nexus_store::Store;
use tempfile::TempDir;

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

fn camera(id: i64) -> CameraConfig {
    serde_json::from_value(serde_json::json!({
        "id": id,
        "name": format!("c{id}"),
        "url": "virtual://local",
    }))
    .expect("a minimal camera")
}

/// A row that does not decode (a codec from a newer release) and a row whose
/// `config_json` is not text at all (what a hand repair in the sqlite shell
/// can leave) are both reported by id, and the readable row is returned.
#[tokio::test]
async fn a_row_this_build_cannot_read_is_reported_by_id() {
    let (store, _dir) = fresh_store().await;
    for id in [1, 2, 3] {
        store
            .upsert_camera(&camera(id))
            .await
            .expect("store a camera");
    }
    sqlx::query("UPDATE cameras SET config_json = CAST(config_json AS BLOB) WHERE id = 2")
        .execute(store.pool())
        .await
        .expect("store camera 2's row as a blob");
    sqlx::query(
        "UPDATE cameras SET config_json = json_set(config_json, '$.codec', 'av1') WHERE id = 3",
    )
    .execute(store.pool())
    .await
    .expect("give camera 3 a codec this build has no variant for");

    let (readable, unreadable) = store
        .list_readable_cameras()
        .await
        .expect("the rows are read one by one");
    assert_eq!(readable.iter().map(|c| c.id).collect::<Vec<_>>(), vec![1]);
    assert_eq!(unreadable, vec![2, 3]);

    // The reads that need every row fail on them, rather than panic the
    // task that called them (the roster's, say).
    sqlx::query(
        "UPDATE cameras SET config_json = json_set(config_json, '$.codec', 'h264') WHERE id = 3",
    )
    .execute(store.pool())
    .await
    .expect("make camera 3 readable again");
    assert!(
        store.list_cameras().await.is_err(),
        "list_cameras fails on the blob row"
    );
}

fn revision_of(camera: &CameraConfig) -> String {
    camera.behavior.recording_policy_revision.clone()
}

/// The revisions of the rows this build can read, in id order.
async fn readable_revisions(store: &Store) -> Vec<String> {
    let (readable, _) = store.list_readable_cameras().await.unwrap();
    readable.iter().map(revision_of).collect()
}

async fn reopen(store: Store, dir: &TempDir) -> Store {
    store.pool().close().await;
    Store::open(&StoreConfig {
        url: format!("sqlite:{}?mode=rwc", dir.path().join("nexus.db").display()),
        seed_from_config: false,
        duckdb_attach: false,
        duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
    })
    .await
    .expect("reopen the store")
}

/// SPEC-089 — a create assigns the camera a new opaque revision whatever the
/// body carried; a restart keeps it, and a camera deleted and created again
/// gets another.
#[tokio::test]
async fn a_created_camera_gets_a_revision_that_a_restart_keeps() {
    async fn create(store: &Store) -> CameraConfig {
        let mut cam = camera(0);
        cam.behavior.recording_policy_revision = "client-chosen".into();
        let mut tx = store.begin_tx().await.unwrap();
        store.create_camera_tx(&mut tx, &mut cam).await.unwrap();
        Store::commit_tx(tx).await.unwrap();
        cam
    }
    let (store, dir) = fresh_store().await;
    let created = create(&store).await;
    let first = revision_of(&created);
    assert_ne!(first, "client-chosen", "a create keeps no client revision");
    assert!(
        first.len() == 32 && first.chars().all(|c| c.is_ascii_hexdigit()),
        "{first}"
    );
    assert_eq!(revision_of(&store.list_cameras().await.unwrap()[0]), first);

    let store = reopen(store, &dir).await;
    assert_eq!(
        revision_of(&store.list_cameras().await.unwrap()[0]),
        first,
        "a restart keeps the revision"
    );

    store.delete_camera(created.id).await.unwrap();
    let recreated = create(&store).await;
    assert_ne!(revision_of(&recreated), first, "a re-create gets a new one");
    assert_eq!(
        revision_of(&store.list_cameras().await.unwrap()[0]),
        revision_of(&recreated)
    );
}

/// SPEC-089 — a camera an older build saved without a revision gets exactly
/// one, persisted when the store is opened: every read and every later open
/// report that one. A row this build cannot read does not stop the open.
#[tokio::test]
async fn a_camera_saved_without_a_revision_gets_one_persisted_on_first_load() {
    let (store, dir) = fresh_store().await;
    for id in [1, 2] {
        store.upsert_camera(&camera(id)).await.unwrap();
    }
    sqlx::query(
        "INSERT INTO cameras (id, name, url, enabled, config_json) \
         VALUES (3, 'blob', 'virtual://local', 1, CAST('{\"id\":3}' AS BLOB))",
    )
    .execute(store.pool())
    .await
    .unwrap();
    let stored: Vec<String> = sqlx::query_scalar("SELECT config_json FROM cameras WHERE id < 3")
        .fetch_all(store.pool())
        .await
        .unwrap();
    assert!(
        stored
            .iter()
            .all(|j| !j.contains("recording_policy_revision")),
        "precondition: saved without a revision, as an older build did: {stored:?}"
    );

    let store = reopen(store, &dir).await;
    let first: Vec<String> = readable_revisions(&store).await;
    assert!(first.iter().all(|r| r.len() == 32), "{first:?}");
    assert_ne!(first[0], first[1], "each camera gets its own");
    assert_eq!(readable_revisions(&store).await, first, "reads invent none");

    let store = reopen(store, &dir).await;
    assert_eq!(
        readable_revisions(&store).await,
        first,
        "a later open keeps the persisted revision"
    );
    let (_, unreadable) = store.list_readable_cameras().await.unwrap();
    assert_eq!(unreadable, vec![3], "the blob row is left as it was");
}

/// SPEC-089 — cameras seeded from the TOML config are stored with a revision.
#[tokio::test]
async fn the_toml_seed_gives_each_camera_a_revision() {
    let (store, _dir) = fresh_store().await;
    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut cfg = nexus_config::Config::load(repo_root.join("config/single-camera.toml"))
        .expect("load the default config");
    let mut second = cfg.cameras[0].clone();
    second.id += 1;
    cfg.cameras.push(second);
    store.seed_from_config_if_empty(&cfg).await.unwrap();
    let revisions: Vec<String> = store
        .list_cameras()
        .await
        .unwrap()
        .iter()
        .map(revision_of)
        .collect();
    assert_eq!(revisions.len(), 2);
    assert!(revisions.iter().all(|r| r.len() == 32), "{revisions:?}");
    assert_ne!(revisions[0], revisions[1]);
}

/// BUG-427: a second SQLite writer must not have to wait for a clip's
/// entire motion history to be cascaded away by the admin transaction.
#[tokio::test]
async fn camera_delete_releases_writer_before_erasing_motion_history() {
    let (store, dir) = fresh_store().await;
    store.upsert_camera(&camera(1)).await.unwrap();
    let large = std::env::var_os("NEXUS_LARGE_CAMERA_DELETE").is_some();
    let rows = if large { 2_103_997 } else { 65_536 };
    sqlx::query(
        "INSERT INTO motion_clips(camera_id,started_at,hot_handle,hot_path)
                 VALUES(1,CURRENT_TIMESTAMP,'local','c')",
    )
    .execute(store.pool())
    .await
    .unwrap();
    if large {
        // Incident cardinalities. Concentrate all motion on a single clip
        // so even deleting one clip out of order exceeds the row budget.
        sqlx::raw_sql(
            "WITH RECURSIVE c(n) AS (SELECT 2 UNION ALL SELECT n+1 FROM c WHERE n<8095)
             INSERT INTO motion_clips(camera_id,started_at,ended_at,hot_handle,hot_path)
             SELECT 1,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'local',n FROM c;
             WITH RECURSIVE a(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM a WHERE n<8404)
             INSERT INTO alert_clips(camera_id,started_at,path,state)
             SELECT 1,CURRENT_TIMESTAMP,n,'ready' FROM a;
             WITH RECURSIVE e(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM e WHERE n<12804)
             INSERT INTO events(event_id,camera_id,rule_id,label,severity,frame_id,captured_at,
                                trace_id,payload_json,clip_id,alert_clip_id)
             SELECT n,1,'rule','car','info',n,CURRENT_TIMESTAMP,'trace','{}',1,1 FROM e;
             INSERT INTO alert_sink_outbox(event_id,sink_id) SELECT event_id,'s' FROM events;",
        )
        .execute(store.pool())
        .await
        .unwrap();
    }
    sqlx::query(
        "WITH RECURSIVE points(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM points WHERE n < ?)
         INSERT INTO motion_events(camera_id,clip_id,track_id,kind,captured_at,
             bbox_x1,bbox_y1,bbox_x2,bbox_y2,label,confidence)
         SELECT 1,1,n,'updated',CURRENT_TIMESTAMP,0,0,1,1,'car',1 FROM points",
    )
    .bind(rows)
    .execute(store.pool())
    .await
    .unwrap();

    let mut other = store.pool().acquire().await.unwrap();
    sqlx::query(if large {
        "PRAGMA busy_timeout=1000"
    } else {
        "PRAGMA busy_timeout=50"
    })
    .execute(&mut *other)
    .await
    .unwrap();
    let start = std::time::Instant::now();
    let mut tx = store.begin_tx().await.unwrap();
    let (write, ()) = tokio::join!(
        biased;
        sqlx::query("INSERT INTO engine_state VALUES ('other_writer','made progress')").execute(&mut *other),
        async {
            store.delete_camera_tx(&mut tx, 1).await.unwrap();
            Store::commit_tx(tx).await.unwrap();
        }
    );
    if large {
        eprintln!("delete and competing write: {:?}", start.elapsed());
    }
    write.expect("another writer was blocked by the camera delete");
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_events WHERE camera_id=1")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(left, rows, "motion history must be cleaned up separately");
    assert!(store
        .list_motion_events_for_clip(1)
        .await
        .unwrap()
        .is_empty());
    assert!(store.cleanup_camera_batch().await.unwrap());
    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_events")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert!((1..=512).contains(&(rows - remaining)));
    // This connection still has the short busy timeout.
    sqlx::query("UPDATE engine_state SET value = 'between batches' WHERE key = 'other_writer'")
        .execute(&mut *other)
        .await
        .unwrap();
    drop(other);
    let store = reopen(store, &dir).await;
    let mut longest = std::time::Duration::ZERO;
    loop {
        let started = std::time::Instant::now();
        if !store.cleanup_camera_batch().await.unwrap() {
            break;
        }
        longest = longest.max(started.elapsed());
    }
    if large {
        eprintln!("longest batch: {longest:?}");
    }
    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_events")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(remaining, 0);
    store.upsert_camera(&camera(1)).await.unwrap();
}

#[tokio::test]
async fn deleting_camera_reserves_its_id_and_hides_history_until_cleanup() {
    let (store, dir) = fresh_store().await;
    for id in [1, 2] {
        store.upsert_camera(&camera(id)).await.unwrap();
    }
    sqlx::raw_sql(
        "INSERT INTO motion_clips(camera_id, started_at, hot_handle, hot_path)
           VALUES (2,CURRENT_TIMESTAMP,'local','c');
         INSERT INTO alert_clips(camera_id,started_at,path) VALUES(2,CURRENT_TIMESTAMP,'a');
         INSERT INTO events(event_id,camera_id,rule_id,label,severity,frame_id,captured_at,trace_id,payload_json,clip_id,alert_clip_id)
           VALUES ('alert',2,'rule','car','info',1,CURRENT_TIMESTAMP,'trace','{}',1,1);
         WITH RECURSIVE sinks(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM sinks WHERE n<2049)
         INSERT INTO alert_sink_outbox(event_id,sink_id) SELECT 'alert', n FROM sinks;"
    ).execute(store.pool()).await.unwrap();
    let mut tx = store.begin_tx().await.unwrap();
    assert!(store.delete_camera_tx(&mut tx, 2).await.unwrap());
    tx.rollback().await.unwrap();
    assert_eq!(store.outbox_queued_count().await.unwrap(), 2049);
    assert_eq!(store.list_cameras().await.unwrap().len(), 2);
    store.delete_camera(2).await.unwrap();
    let mut tx = store.begin_tx().await.unwrap();
    assert!(!store.delete_camera_tx(&mut tx, 2).await.unwrap());
    Store::commit_tx(tx).await.unwrap();
    let store = reopen(store, &dir).await;
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut cfg = nexus_config::Config::load(root.join("config/single-camera.toml")).unwrap();
    cfg.cameras = vec![camera(2)];
    store.seed_from_config_if_empty(&cfg).await.unwrap();
    assert!(
        matches!(
            store.upsert_camera(&camera(2)).await,
            Err(nexus_store::StoreError::NotFound(_))
        ),
        "pending id was resurrected"
    );
    assert_eq!(store.list_cameras().await.unwrap().len(), 1);
    assert_eq!(store.list_readable_cameras().await.unwrap().0.len(), 1);
    assert!(store.camera_name(2).await.unwrap().is_none());
    assert!(store.get_clip(1).await.unwrap().is_none());
    assert!(store.get_alert_clip(1).await.unwrap().is_none());
    assert!(store.get_event("alert").await.unwrap().is_none());
    assert_eq!(store.outbox_queued_count().await.unwrap(), 0);
    assert!(store.outbox_pending(1).await.unwrap().is_empty());
    assert!(store.outbox_for_event("alert").await.unwrap().is_empty());
    assert!(store
        .mark_alert_clip_ready(1, 5000, 42, None)
        .await
        .is_err());
    assert!(store.discard_clip_metadata(1).await.is_err());
    assert!(store.cascade_delete_clip_metadata(1).await.is_err());
    assert!(sqlx::query(
        "INSERT INTO alert_clips(camera_id,started_at,path) VALUES(2,CURRENT_TIMESTAMP,'a')"
    )
    .execute(store.pool())
    .await
    .is_err());
    let mut tx = store.begin_tx().await.unwrap();
    let mut created = camera(0);
    store.create_camera_tx(&mut tx, &mut created).await.unwrap();
    Store::commit_tx(tx).await.unwrap();
    assert_ne!(created.id, 2);

    sqlx::query(
        "CREATE TRIGGER fail_batch BEFORE DELETE ON alert_sink_outbox
                 BEGIN SELECT RAISE(ABORT, 'injected failure'); END",
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(store.cleanup_camera_batch().await.is_err());
    sqlx::query("DROP TRIGGER fail_batch")
        .execute(store.pool())
        .await
        .unwrap();
    let store = reopen(store, &dir).await;
    assert!(store.cleanup_camera_batch().await.unwrap());
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM alert_sink_outbox")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert!(
        (1537..2049).contains(&left),
        "outbox cascade was not bounded: {left}"
    );
    while store.cleanup_camera_batch().await.unwrap() {}
    assert_eq!(store.list_cameras().await.unwrap().len(), 2);
    for table in ["motion_clips", "events", "alert_clips", "alert_sink_outbox"] {
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
    assert!(sqlx::query("PRAGMA foreign_key_check")
        .fetch_all(store.pool())
        .await
        .unwrap()
        .is_empty());
    store.upsert_camera(&camera(2)).await.unwrap();
}

#[tokio::test]
async fn diagnostic_snapshot_omits_logically_deleted_camera_history() {
    let (store, dir) = fresh_store().await;
    store.upsert_camera(&camera(1)).await.unwrap();
    sqlx::query(
        "INSERT INTO motion_clips(camera_id, started_at, hot_handle, hot_path)
                 VALUES (1,CURRENT_TIMESTAMP,'local','old-camera-file')",
    )
    .execute(store.pool())
    .await
    .unwrap();
    store.delete_camera(1).await.unwrap();
    let path = dir.path().join("snapshot.sqlite");
    let bytes = tokio::spawn(async move { store.export_scrubbed_snapshot().await })
        .await
        .unwrap()
        .unwrap();
    std::fs::write(&path, bytes).unwrap();
    let snapshot = sqlx::SqlitePool::connect(&format!("sqlite:{}", path.display()))
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM motion_clips")
        .fetch_one(&snapshot)
        .await
        .unwrap();
    assert_eq!(count, 0);
}
