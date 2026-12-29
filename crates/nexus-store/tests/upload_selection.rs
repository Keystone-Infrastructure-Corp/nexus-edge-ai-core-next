//! SPEC-202 — hold unmatched motion clips on a metered core.
//!
//! * `storage_cold_replica.upload_selection` defaults to `all` with no
//!   floor; switching `rule_matches -> all` stamps `upload_all_since`.
//! * In `rule_matches` the motion upload queue selects alerted clips,
//!   their direct neighbours and expedited clips; every other clip is in
//!   the `held` partition, apart from `ready` and from `pending_count`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Duration, TimeZone, Utc};
use nexus_config::{CameraConfig, StoreConfig};
use nexus_store::motion::UploadSelection;
use nexus_store::{ClipClose, NewClip, QueuePartition, RecordingSource, Store};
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

fn at(h: u32, m: u32, s: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 1, h, m, s).unwrap()
}

/// Open a clip on `camera_id` at `started`; close it, hashed, at `ended`
/// when given (finalized at `ended`).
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

const SIZE: i64 = 1_000;

async fn close(store: &Store, id: i64, started: DateTime<Utc>, ended: DateTime<Utc>) {
    let close = ClipClose {
        ended_at: ended,
        duration_ms: (ended - started).num_milliseconds(),
        size_bytes: SIZE,
        hot_path: None,
        sha256: Some("a".repeat(64)),
    };
    store.close_clip_at(id, &close, ended).await.unwrap();
}

/// A rule event on `camera_id`, linked to `clip_id` when given.
async fn event(store: &Store, camera_id: i64, clip_id: Option<i64>, alerted: bool) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let event_id = format!("e{}", NEXT.fetch_add(1, Ordering::Relaxed));
    sqlx::query(
        "INSERT INTO events (event_id, camera_id, rule_id, label, severity, frame_id,
                             captured_at, trace_id, payload_json, clip_id, alerted)
         VALUES (?, ?, 'r', 'person', 'high', 0, ?, 't', '{}', ?, ?)",
    )
    .bind(&event_id)
    .bind(camera_id)
    .bind(Utc::now().to_rfc3339())
    .bind(clip_id)
    .bind(alerted)
    .execute(store.pool())
    .await
    .unwrap();
    event_id
}

async fn pending(store: &Store) -> BTreeSet<i64> {
    store
        .clips_pending_cold_upload(1_000, None)
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.id)
        .collect()
}

async fn held(store: &Store) -> BTreeSet<i64> {
    store
        .upload_queue_partitions(RecordingSource::Ordinary, Utc::now(), None)
        .await
        .unwrap()
        .into_iter()
        .filter(|(_, p)| *p == QueuePartition::Held)
        .map(|(id, _)| id)
        .collect()
}

fn set(ids: &[i64]) -> BTreeSet<i64> {
    ids.iter().copied().collect()
}

async fn rule_matches(store: &Store) {
    set_mode(store, UploadSelection::RuleMatches, at(0, 0, 0)).await;
}

async fn set_mode(store: &Store, mode: UploadSelection, now: DateTime<Utc>) {
    store
        .write_cold_replica(None, 0, mode, now)
        .await
        .expect("write_cold_replica");
}

#[tokio::test]
async fn default_is_all_with_no_floor() {
    let (store, _dir) = open_store().await;
    let row = store.read_cold_replica().await.unwrap();
    assert_eq!(row.upload_selection, UploadSelection::All);
    assert_eq!(row.upload_all_since, None);
}

#[tokio::test]
async fn switching_off_stamps_a_new_floor_each_time() {
    let (store, _dir) = open_store().await;
    let floor = || async { store.read_cold_replica().await.unwrap().upload_all_since };

    set_mode(&store, UploadSelection::RuleMatches, at(9, 0, 0)).await;
    assert_eq!(floor().await, None, "all -> rule_matches leaves the floor");
    assert_eq!(
        store.read_cold_replica().await.unwrap().upload_selection,
        UploadSelection::RuleMatches
    );

    set_mode(&store, UploadSelection::All, at(10, 0, 0)).await;
    assert_eq!(floor().await, Some(at(10, 0, 0)));

    set_mode(&store, UploadSelection::RuleMatches, at(11, 0, 0)).await;
    assert_eq!(floor().await, Some(at(10, 0, 0)));
    set_mode(&store, UploadSelection::All, at(12, 0, 0)).await;
    assert_eq!(
        floor().await,
        Some(at(12, 0, 0)),
        "off, on, off stamps again"
    );

    set_mode(&store, UploadSelection::All, at(13, 0, 0)).await;
    assert_eq!(floor().await, Some(at(12, 0, 0)), "all -> all leaves it");
}

/// SPEC-204 — a writer that read the row before a concurrent switch
/// (throttle-only PUT, enrollment auto-bind) passes no selection, so its
/// write cannot put the old value back.
#[tokio::test]
async fn a_write_without_a_selection_keeps_a_concurrent_switch() {
    let (store, _dir) = open_store().await;
    let stale = store.read_cold_replica().await.unwrap();
    set_mode(&store, UploadSelection::RuleMatches, at(9, 0, 0)).await;

    store
        .write_cold_replica(None, stale.throttle_bps + 1, None, at(10, 0, 0))
        .await
        .unwrap();

    let row = store.read_cold_replica().await.unwrap();
    assert_eq!(row.upload_selection, UploadSelection::RuleMatches);
    assert_eq!(row.throttle_bps, stale.throttle_bps + 1);
    assert_eq!(row.upload_all_since, None, "no switch-off, no floor");
}

#[test]
fn upload_selection_round_trips_its_stored_text() {
    for mode in [UploadSelection::All, UploadSelection::RuleMatches] {
        assert_eq!(mode.as_str().parse::<UploadSelection>().unwrap(), mode);
    }
    assert_eq!(UploadSelection::RuleMatches.as_str(), "rule_matches");
    assert!("metered".parse::<UploadSelection>().is_err());
}

#[tokio::test]
async fn all_mode_selects_every_clip() {
    let (store, _dir) = open_store().await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let b = clip(&store, 2, at(11, 0, 0), Some(at(11, 5, 0))).await;
    event(&store, 1, Some(a), false).await;
    assert_eq!(pending(&store).await, set(&[a, b]));
    assert!(held(&store).await.is_empty());
}

#[tokio::test]
async fn rule_matches_selects_only_a_clip_with_an_alerted_event() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let b = clip(&store, 1, at(11, 0, 0), Some(at(11, 5, 0))).await;
    let c = clip(&store, 1, at(12, 0, 0), Some(at(12, 5, 0))).await;
    event(&store, 1, Some(a), true).await;
    event(&store, 1, Some(b), false).await;
    assert_eq!(pending(&store).await, set(&[a]));
    assert_eq!(held(&store).await, set(&[b, c]));
}

#[tokio::test]
async fn the_clip_before_and_the_clip_after_a_match_are_selected() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let b = clip(&store, 1, at(10, 5, 0), Some(at(10, 10, 0))).await;
    let c = clip(&store, 1, at(10, 10, 0), Some(at(10, 15, 0))).await;
    let d = clip(&store, 1, at(10, 15, 0), Some(at(10, 20, 0))).await;
    event(&store, 1, Some(b), true).await;
    assert_eq!(pending(&store).await, set(&[a, b, c]));
    assert_eq!(held(&store).await, set(&[d]));
}

#[tokio::test]
async fn a_neighbour_more_than_30_seconds_away_stays_held() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let far = clip(&store, 1, at(10, 5, 31), Some(at(10, 6, 0))).await;
    event(&store, 1, Some(far), true).await;
    assert_eq!(pending(&store).await, set(&[far]), "a 31 s gap");
    assert_eq!(held(&store).await, set(&[a]));

    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let near = clip(&store, 1, at(10, 5, 30), Some(at(10, 6, 0))).await;
    event(&store, 1, Some(near), true).await;
    assert_eq!(pending(&store).await, set(&[a, near]), "a 30 s gap");
}

#[tokio::test]
async fn a_neighbour_overlapping_by_up_to_10_seconds_is_selected() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    // B overlaps A's end by exactly 10 s; D overlaps C's end by 11 s.
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let b = clip(&store, 1, at(10, 4, 50), Some(at(10, 6, 0))).await;
    let c = clip(&store, 1, at(11, 0, 0), Some(at(11, 5, 0))).await;
    let d = clip(&store, 1, at(11, 4, 49), Some(at(11, 6, 0))).await;
    event(&store, 1, Some(b), true).await;
    event(&store, 1, Some(d), true).await;
    assert_eq!(pending(&store).await, set(&[a, b, d]));
    assert_eq!(held(&store).await, set(&[c]));
}

#[tokio::test]
async fn the_lead_up_is_selected_while_the_matched_clip_is_still_recording() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let b = clip(&store, 1, at(10, 5, 0), None).await;
    event(&store, 1, Some(b), true).await;
    assert_eq!(pending(&store).await, set(&[a]));
}

#[tokio::test]
async fn a_neighbour_on_another_camera_stays_held() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 2, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let b = clip(&store, 1, at(10, 5, 0), Some(at(10, 10, 0))).await;
    event(&store, 1, Some(b), true).await;
    assert_eq!(pending(&store).await, set(&[b]));
    assert_eq!(held(&store).await, set(&[a]));
}

#[tokio::test]
async fn an_audit_only_event_selects_no_neighbours() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let b = clip(&store, 1, at(10, 5, 0), Some(at(10, 10, 0))).await;
    let c = clip(&store, 1, at(10, 10, 0), Some(at(10, 15, 0))).await;
    event(&store, 1, Some(b), false).await;
    assert!(pending(&store).await.is_empty());
    assert_eq!(held(&store).await, set(&[a, b, c]));
}

#[tokio::test]
async fn an_event_linked_after_close_selects_the_clip() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let ev = event(&store, 1, None, true).await;
    assert!(pending(&store).await.is_empty());
    store.link_event_to_clip(&ev, a).await.unwrap();
    assert_eq!(pending(&store).await, set(&[a]));
}

#[tokio::test]
async fn an_event_with_null_clip_id_selects_nothing() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    event(&store, 1, None, true).await;
    assert!(pending(&store).await.is_empty());
    assert_eq!(held(&store).await, set(&[a]));
}

#[tokio::test]
async fn an_expedited_clip_is_selected_in_rule_matches() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    assert_eq!(store.pending_cold_upload_position(a).await.unwrap(), None);
    assert!(store.bump_clip_priority(a, 1).await.unwrap());
    assert_eq!(pending(&store).await, set(&[a]));
    assert_eq!(
        store.pending_cold_upload_position(a).await.unwrap(),
        Some(1)
    );
}

#[tokio::test]
async fn clips_older_than_the_floor_stay_held_after_switching_back() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let old = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    set_mode(&store, UploadSelection::All, at(11, 0, 0)).await;
    let new = clip(&store, 1, at(11, 0, 0), Some(at(11, 5, 0))).await;
    assert_eq!(pending(&store).await, set(&[new]));
    assert_eq!(held(&store).await, set(&[old]));
}

#[tokio::test]
async fn pending_count_excludes_held_and_held_totals_report_them() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    clip(&store, 1, at(11, 0, 0), Some(at(11, 5, 0))).await;
    clip(&store, 2, at(12, 0, 0), Some(at(12, 5, 0))).await;
    event(&store, 1, Some(a), true).await;

    let stats = store.cold_replica_stats(None).await.unwrap();
    assert_eq!(stats.pending_count, 1);
    assert_eq!(stats.held_count, 2);
    assert_eq!(stats.held_bytes, 2 * SIZE);

    let snap = store
        .recording_delivery_stats(Utc::now, None)
        .await
        .unwrap();
    let held = snap.ordinary.held.expect("ordinary queue reports held");
    assert_eq!((held.count, held.known_bytes), (2, 2 * SIZE));
    assert_eq!(held.oldest_capture_at, Some(at(11, 0, 0)));
    assert_eq!(snap.ordinary.ready.count, 1);
    assert_eq!(snap.alert.held, None);
}

#[tokio::test]
async fn the_alert_bump_never_picks_a_held_clip() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let b = clip(&store, 1, at(11, 0, 0), Some(at(11, 5, 0))).await;
    assert_eq!(
        store
            .bump_latest_pending_clip_for_camera(1, 5)
            .await
            .unwrap(),
        None
    );
    event(&store, 1, Some(a), true).await;
    assert_eq!(
        store
            .bump_latest_pending_clip_for_camera(1, 5)
            .await
            .unwrap(),
        Some(a),
        "the newest selected clip, not the newer held one {b}"
    );
}

#[tokio::test]
async fn ready_partition_equals_the_uploader_selection() {
    let (store, _dir) = open_store().await;
    let now = at(23, 0, 0);
    let floor = at(9, 0, 0);
    rule_matches(&store).await;
    let mut ids = Vec::new();
    for i in 0..12 {
        let start = at(8, 0, 0) + Duration::minutes(i * 20);
        ids.push(clip(&store, 1 + i % 2, start, Some(start + Duration::minutes(5))).await);
    }
    for i in [2, 5, 9] {
        event(&store, 1 + (i as i64) % 2, Some(ids[i]), true).await;
    }
    store
        .record_cold_upload_failure(ids[9], now, "boom", now + Duration::hours(1))
        .await
        .unwrap();
    store.bump_clip_priority(ids[0], 1).await.unwrap();
    set_mode(&store, UploadSelection::All, at(10, 30, 0)).await;

    let selected = store
        .clips_pending_cold_upload_at(1_000, Some(floor), now)
        .await
        .unwrap();
    let snap = store
        .recording_delivery_stats(|| now, Some(floor))
        .await
        .unwrap();
    assert_eq!(snap.ordinary.ready.count, selected.len() as i64);
    assert!(snap.ordinary.held.unwrap().count > 0);
    assert!(!selected.is_empty());
}

// ---------------------------------------------------------------------------
// Accounting for held clips.
// ---------------------------------------------------------------------------

/// A closed clip on camera 1 that started `ago` minutes before now and
/// lasted five minutes.
async fn recent(store: &Store, ago: i64) -> i64 {
    let start = Utc::now() - Duration::minutes(ago);
    clip(store, 1, start, Some(start + Duration::minutes(5))).await
}

/// The 1 h window ordinary counters, with the current minute inside it.
async fn hour(store: &Store) -> nexus_store::DeliveryCounters {
    let snap = store
        .recording_delivery_stats(|| Utc::now() + Duration::minutes(2), None)
        .await
        .unwrap();
    snap.windows[0].core.ordinary
}

async fn evictions(store: &Store) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM motion_clip_evictions")
        .fetch_one(store.pool())
        .await
        .unwrap()
}

fn mark() -> nexus_store::ClipColdMark {
    nexus_store::ClipColdMark {
        cold_handle: "cold".into(),
        cold_path: "c.mp4".into(),
        cold_uploaded_at: Utc::now() - Duration::minutes(1),
    }
}

async fn cold_backend(store: &Store) {
    store
        .upsert_storage_backend("cold", "lan", "{\"root\":\"/tmp/c\"}")
        .await
        .unwrap();
}

#[tokio::test]
async fn finalizing_a_held_clip_counts_generated_and_held_bytes() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    recent(&store, 30).await;
    let w = hour(&store).await;
    assert_eq!((w.generated_bytes, w.held_bytes), (SIZE, SIZE));
}

#[tokio::test]
async fn finalizing_a_selected_clip_counts_no_held_bytes() {
    let (store, _dir) = open_store().await;
    recent(&store, 30).await;
    rule_matches(&store).await;
    let start = Utc::now() - Duration::minutes(20);
    let a = clip(&store, 1, start, None).await;
    event(&store, 1, Some(a), true).await;
    close(&store, a, start, start + Duration::minutes(5)).await;
    let w = hour(&store).await;
    assert_eq!((w.generated_bytes, w.held_bytes), (2 * SIZE, 0));
}

#[tokio::test]
async fn delivering_a_clip_that_was_counted_as_held_releases_its_bytes() {
    let (store, _dir) = open_store().await;
    cold_backend(&store).await;
    rule_matches(&store).await;
    let lead_up = recent(&store, 30).await;
    assert_eq!(hour(&store).await.held_bytes, SIZE);
    let start = Utc::now() - Duration::minutes(25);
    let matched = clip(&store, 1, start, None).await;
    event(&store, 1, Some(matched), true).await;
    assert!(pending(&store).await.contains(&lead_up));

    store.mark_cold_replicated(lead_up, &mark()).await.unwrap();
    store.mark_cold_replicated(lead_up, &mark()).await.unwrap();
    let w = hour(&store).await;
    assert_eq!(w.held_released_bytes, SIZE, "counted once");
    assert_eq!(w.delivered_bytes, SIZE);
}

#[tokio::test]
async fn delivering_a_clip_that_was_never_held_releases_nothing() {
    let (store, _dir) = open_store().await;
    cold_backend(&store).await;
    let a = recent(&store, 30).await;
    store.mark_cold_replicated(a, &mark()).await.unwrap();
    let w = hour(&store).await;
    assert_eq!((w.delivered_bytes, w.held_released_bytes), (SIZE, 0));
}

#[tokio::test]
async fn deleting_a_held_clip_is_not_a_loss() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = recent(&store, 30).await;
    let deleted = store.cascade_delete_clip_metadata(a).await.unwrap();
    assert_eq!(
        deleted,
        nexus_store::DeletedClip {
            camera_id: 1,
            size_bytes: SIZE,
            held: true
        }
    );
    assert_eq!(hour(&store).await.evicted_before_upload_count, 0);
    assert_eq!(evictions(&store).await, 0);
}

#[tokio::test]
async fn deleting_a_camera_counts_only_its_selected_clips_as_lost() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let matched = recent(&store, 30).await;
    recent(&store, 90).await; // held: an hour from the match
    event(&store, 1, Some(matched), true).await;
    store.delete_camera(1).await.unwrap();
    assert_eq!(hour(&store).await.evicted_before_upload_count, 1);
    assert_eq!(evictions(&store).await, 1);
}

#[tokio::test]
async fn deleting_a_matched_undelivered_clip_is_still_a_loss() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = recent(&store, 30).await;
    event(&store, 1, Some(a), true).await;
    let deleted = store.cascade_delete_clip_metadata(a).await.unwrap();
    assert!(!deleted.held, "the gate is read before the cascade");
    assert_eq!(hour(&store).await.evicted_before_upload_count, 1);
    assert_eq!(evictions(&store).await, 1);
}

#[tokio::test]
async fn deleting_a_neighbour_selected_undelivered_clip_is_still_a_loss() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let start = Utc::now() - Duration::minutes(30);
    let lead_up = clip(&store, 1, start, Some(start + Duration::minutes(5))).await;
    let matched = clip(
        &store,
        1,
        start + Duration::minutes(5),
        Some(start + Duration::minutes(10)),
    )
    .await;
    event(&store, 1, Some(matched), true).await;
    let deleted = store.cascade_delete_clip_metadata(lead_up).await.unwrap();
    assert!(!deleted.held);
    assert_eq!(hour(&store).await.evicted_before_upload_count, 1);
    assert_eq!(evictions(&store).await, 1);
}

#[tokio::test]
async fn pressure_deletes_of_held_clips_are_counted() {
    let (store, _dir) = open_store().await;
    let t0 = Utc::now() - Duration::minutes(1);
    assert_eq!(store.held_pressure_deleted_since(t0).await.unwrap(), 0);
    store
        .record_held_pressure_delete(1, Utc::now())
        .await
        .unwrap();
    store
        .record_held_pressure_delete(2, Utc::now())
        .await
        .unwrap();
    assert_eq!(store.held_pressure_deleted_since(t0).await.unwrap(), 2);
    assert_eq!(hour(&store).await.held_pressure_deleted_count, 2);
}

/// BUG-334 class: the delete reads the gate before it writes, so its
/// transaction must take the write lock up front. A deferred one fails
/// with SQLITE_BUSY (or BUSY_SNAPSHOT) when another delete writes in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_deletes_all_succeed() {
    let (store, _dir) = open_store().await;
    let mut ids = Vec::new();
    for i in 0..48 {
        let started = at(10, 0, 0) + Duration::minutes(i);
        ids.push(clip(&store, 1, started, Some(started + Duration::seconds(50))).await);
    }
    let deletes: Vec<_> = ids
        .into_iter()
        .map(|id| {
            let store = store.clone();
            tokio::spawn(async move { store.cascade_delete_clip_metadata(id).await })
        })
        .collect();
    for delete in deletes {
        delete.await.unwrap().expect("a concurrent delete");
    }
}

// ---------------------------------------------------------------------------
// SPEC-203 — announcing held clips and reporting what the core holds.
// ---------------------------------------------------------------------------

async fn enroll(store: &Store, core_id: &str) {
    store
        .set_cloud_enrollment(&nexus_store::cloud::CloudEnrollment {
            core_id: core_id.into(),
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

/// Held clips due for a `clip_held` at `now`, with their attempts.
async fn held_due(store: &Store, now: DateTime<Utc>) -> Vec<(i64, i64)> {
    store
        .held_clips_pending_cloud_announce(100, now, None)
        .await
        .unwrap()
        .into_iter()
        .map(|(c, _, attempts)| (c.id, attempts))
        .collect()
}

/// `(cloud_announced_at, cloud_announce_error, attempts, next_at)` of a clip.
async fn announce_cols(
    store: &Store,
    id: i64,
) -> (Option<String>, Option<String>, i64, Option<String>) {
    sqlx::query_as(
        "SELECT cloud_announced_at, cloud_announce_error, cloud_announce_attempts,
                cloud_announce_next_at
           FROM motion_clips WHERE id = ?",
    )
    .bind(id)
    .fetch_one(store.pool())
    .await
    .unwrap()
}

#[tokio::test]
async fn a_held_clip_is_pending_announce_until_acked() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let now = at(12, 0, 0);
    assert_eq!(held_due(&store, now).await, vec![(a, 0)]);

    store.stamp_held_clip_announce(a, "h1").await.unwrap();
    store
        .record_clip_announce_sent(a, now + Duration::minutes(5))
        .await
        .unwrap();
    assert!(held_due(&store, now).await.is_empty(), "inside the backoff");
    assert_eq!(
        held_due(&store, now + Duration::minutes(5)).await,
        vec![(a, 1)],
        "unacked: due again once the backoff elapses"
    );

    assert_eq!(
        store
            .record_clip_announce_ack("h1", now, None)
            .await
            .unwrap(),
        1
    );
    assert!(held_due(&store, now + Duration::days(1)).await.is_empty());
}

#[tokio::test]
async fn a_selected_clip_is_never_in_the_held_announce_set() {
    let (store, _dir) = open_store().await;
    let all = clip(&store, 1, at(9, 0, 0), Some(at(9, 5, 0))).await;
    assert!(
        held_due(&store, at(12, 0, 0)).await.is_empty(),
        "mode all holds nothing: {all}"
    );

    rule_matches(&store).await;
    let matched = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let expedited = clip(&store, 2, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let held = clip(&store, 1, at(11, 0, 0), Some(at(11, 5, 0))).await;
    event(&store, 1, Some(matched), true).await;
    store.bump_clip_priority(expedited, 1).await.unwrap();
    let due: Vec<i64> = held_due(&store, at(12, 0, 0))
        .await
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(
        due,
        vec![all, held],
        "{all} predates the switch and is held"
    );
}

#[tokio::test]
async fn a_held_announce_stamped_by_another_enrollment_is_not_resent() {
    const CORE_A: &str = "11111111-2222-3333-4444-555555555555";
    const CORE_B: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    enroll(&store, CORE_A).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    store.stamp_held_clip_announce(a, "h1").await.unwrap();
    let now = at(12, 0, 0);

    enroll(&store, CORE_B).await;
    assert!(
        held_due(&store, now).await.is_empty(),
        "overwritten in place"
    );
    store.clear_cloud_enrollment().await.unwrap();
    enroll(&store, CORE_B).await;
    assert!(held_due(&store, now).await.is_empty(), "cleared first");

    let b = clip(&store, 1, at(11, 0, 0), Some(at(11, 5, 0))).await;
    assert_eq!(held_due(&store, now).await, vec![(b, 0)], "never stamped");
    enroll(&store, CORE_A).await;
    assert_eq!(
        held_due(&store, now).await,
        vec![(a, 0), (b, 0)],
        "its own core"
    );
}

#[tokio::test]
async fn stamping_a_blob_url_on_an_acked_held_clip_reopens_the_announce() {
    let (store, _dir) = open_store().await;
    cold_backend(&store).await;
    enroll(&store, "11111111-2222-3333-4444-555555555555").await;
    rule_matches(&store).await;
    let a = clip(&store, 1, at(10, 0, 0), Some(at(10, 5, 0))).await;
    let now = at(12, 0, 0);
    store.stamp_held_clip_announce(a, "h1").await.unwrap();
    store
        .record_clip_announce_sent(a, now + Duration::hours(1))
        .await
        .unwrap();
    store
        .record_clip_announce_ack("h1", now, Some("rejected"))
        .await
        .unwrap();
    let acked = announce_cols(&store, a).await;
    assert!(acked.0.is_some() && acked.1.is_some() && acked.2 == 1 && acked.3.is_some());

    // Fetched later: uploaded, then its first clip_replicated is stamped.
    store.bump_clip_priority(a, 1).await.unwrap();
    store.mark_cold_replicated(a, &mark()).await.unwrap();
    store
        .stamp_clip_announce(a, "https://blob.test/a.mp4", "r1")
        .await
        .unwrap();
    assert_eq!(announce_cols(&store, a).await, (None, None, 0, None));
    let pending = store
        .clips_pending_cloud_announce(10, now, None)
        .await
        .unwrap();
    assert_eq!(
        pending.iter().map(|p| (p.0.id, p.2)).collect::<Vec<_>>(),
        vec![(a, 0)],
        "clip_replicated is sent afresh"
    );

    store
        .record_clip_announce_sent(a, now + Duration::hours(1))
        .await
        .unwrap();
    store
        .record_clip_announce_ack("r1", now, None)
        .await
        .unwrap();
    let before = announce_cols(&store, a).await;
    store
        .stamp_clip_announce(a, "https://blob.test/a.mp4", "r2")
        .await
        .unwrap();
    assert_eq!(
        announce_cols(&store, a).await,
        before,
        "a second stamp with the same url clears nothing"
    );
}

#[tokio::test]
async fn held_state_reports_oldest_local_and_oldest_held_per_camera() {
    let (store, _dir) = open_store().await;
    cold_backend(&store).await;
    rule_matches(&store).await;
    let held = clip(&store, 1, at(10, 0, 0), Some(at(10, 1, 0))).await;
    let requested = clip(&store, 1, at(9, 55, 0), Some(at(9, 56, 0))).await;
    let unacked = clip(&store, 1, at(9, 52, 0), Some(at(9, 53, 0))).await;
    let acked = clip(&store, 1, at(9, 50, 0), Some(at(9, 51, 0))).await;
    for (id, announce) in [(requested, None), (unacked, Some("u")), (acked, Some("a"))] {
        store.bump_clip_priority(id, 1).await.unwrap();
        if let Some(announce) = announce {
            store.mark_cold_replicated(id, &mark()).await.unwrap();
            store
                .stamp_clip_announce(id, "https://blob.test/x.mp4", announce)
                .await
                .unwrap();
        }
    }
    store
        .record_clip_announce_ack("a", Utc::now(), None)
        .await
        .unwrap();

    let camera_1 = |oldest_local| nexus_store::HeldCameraState {
        camera_id: 1,
        oldest_local_started_at: Some(oldest_local),
        oldest_held_started_at: Some(at(10, 0, 0)),
        held_count: 1,
        held_bytes: SIZE,
    };
    let camera_2 = nexus_store::HeldCameraState {
        camera_id: 2,
        oldest_local_started_at: None,
        oldest_held_started_at: None,
        held_count: 0,
        held_bytes: 0,
    };
    assert_eq!(
        store.held_clips_state(None).await.unwrap(),
        vec![camera_1(at(9, 52, 0)), camera_2.clone()],
        "held {held}"
    );

    store
        .record_clip_announce_ack("u", Utc::now(), None)
        .await
        .unwrap();
    assert_eq!(
        store.held_clips_state(None).await.unwrap(),
        vec![camera_1(at(9, 55, 0)), camera_2]
    );
}

// SPEC-249 — the storage view's held figures take the same floor as the
// held report to the cloud; `pending_count` does not.
#[tokio::test]
async fn the_storage_view_and_the_held_report_count_the_same_clips_after_a_re_enrollment() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let matched = clip(&store, 1, at(8, 0, 0), Some(at(8, 1, 0))).await;
    event(&store, 1, Some(matched), true).await;
    clip(&store, 1, at(9, 0, 0), Some(at(9, 1, 0))).await;
    clip(&store, 1, at(10, 0, 0), Some(at(10, 1, 0))).await;
    let floor = Some(at(9, 30, 0));

    let stats = store.cold_replica_stats(floor).await.unwrap();
    let reported: i64 = store
        .held_clips_state(floor)
        .await
        .unwrap()
        .iter()
        .map(|c| c.held_count)
        .sum();
    assert_eq!((stats.held_count, stats.held_bytes), (1, SIZE));
    assert_eq!(reported, 1);
    assert_eq!(stats.pending_count, 1, "the floor does not change pending");
}

// A clip from before the enrollment floor never uploads, so it must not count
// as held, be announced, or hold back the watermark the cloud prunes against.
#[tokio::test]
async fn held_state_and_announce_ignore_clips_before_the_enrollment_floor() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    clip(&store, 1, at(9, 0, 0), Some(at(9, 1, 0))).await;
    let after = clip(&store, 1, at(10, 0, 0), Some(at(10, 1, 0))).await;
    let floor = Some(at(9, 30, 0));

    let state = store.held_clips_state(floor).await.unwrap();
    assert_eq!(
        state[0],
        nexus_store::HeldCameraState {
            camera_id: 1,
            oldest_local_started_at: Some(at(10, 0, 0)),
            oldest_held_started_at: Some(at(10, 0, 0)),
            held_count: 1,
            held_bytes: SIZE,
        }
    );
    let due: Vec<i64> = store
        .held_clips_pending_cloud_announce(10, at(12, 0, 0), floor)
        .await
        .unwrap()
        .into_iter()
        .map(|(clip, _, _)| clip.id)
        .collect();
    assert_eq!(due, vec![after]);
}

// ---------------------------------------------------------------------------
// SPEC-249 — stills that missed a held clip's acknowledged announce.
// ---------------------------------------------------------------------------

/// A held clip on camera 1 announced as `announce` and acknowledged with
/// `rejection`.
async fn acked_held(
    store: &Store,
    started: DateTime<Utc>,
    announce: &str,
    rejection: Option<&str>,
) -> i64 {
    let id = clip(store, 1, started, Some(started + Duration::minutes(5))).await;
    store.stamp_held_clip_announce(id, announce).await.unwrap();
    store
        .record_clip_announce_sent(id, started + Duration::hours(1))
        .await
        .unwrap();
    store
        .record_clip_announce_ack(announce, started + Duration::minutes(6), rejection)
        .await
        .unwrap();
    id
}

async fn late_stills(
    store: &Store,
    since: DateTime<Utc>,
    floor: Option<DateTime<Utc>>,
) -> Vec<i64> {
    store
        .held_clips_announced_without_stills(32, since, floor)
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.id)
        .collect()
}

#[tokio::test]
async fn an_acked_held_clip_without_stills_is_listed_for_late_stills() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let unacked = clip(&store, 1, at(9, 0, 0), Some(at(9, 5, 0))).await;
    let older = acked_held(&store, at(10, 0, 0), "h1", None).await;
    let newer = acked_held(&store, at(11, 0, 0), "h2", None).await;
    let with_stills = acked_held(&store, at(12, 0, 0), "h3", None).await;
    store
        .set_clip_stills_url(with_stills, "https://blob.test/s.stills")
        .await
        .unwrap();
    assert_eq!(
        late_stills(&store, at(0, 0, 0), None).await,
        vec![newer, older],
        "newest first; {unacked} is still the held loop's and {with_stills} has stills"
    );
}

#[tokio::test]
async fn one_older_than_the_window_is_not() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    acked_held(&store, at(10, 0, 0), "h1", None).await;
    assert!(late_stills(&store, at(10, 5, 1), None).await.is_empty());
}

#[tokio::test]
async fn one_before_the_enrollment_floor_is_not() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    acked_held(&store, at(10, 0, 0), "h1", None).await;
    assert!(late_stills(&store, at(0, 0, 0), Some(at(10, 0, 1)))
        .await
        .is_empty());
}

#[tokio::test]
async fn one_with_an_announce_error_is_not() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    acked_held(&store, at(10, 0, 0), "h1", Some("rejected")).await;
    assert!(late_stills(&store, at(0, 0, 0), None).await.is_empty());
}

#[tokio::test]
async fn storing_late_stills_reopens_the_announce() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let a = acked_held(&store, at(10, 0, 0), "h1", None).await;
    store
        .set_clip_stills_url_and_reopen_announce(a, "https://blob.test/a.stills")
        .await
        .unwrap();
    assert_eq!(announce_cols(&store, a).await, (None, None, 0, None));
    let due = store
        .held_clips_pending_cloud_announce(10, at(12, 0, 0), None)
        .await
        .unwrap();
    assert_eq!(
        due.into_iter()
            .map(|(c, stills, attempts)| (c.id, stills, attempts))
            .collect::<Vec<_>>(),
        vec![(a, Some("https://blob.test/a.stills".to_string()), 0)],
        "clip_held is sent again with the stills"
    );
    assert!(late_stills(&store, at(0, 0, 0), None).await.is_empty());
}

#[tokio::test]
async fn camera_cleanup_cannot_select_another_cameras_clip_or_its_neighbour() {
    let (store, _dir) = open_store().await;
    rule_matches(&store).await;
    let now = Utc::now();
    let a = clip(
        &store,
        2,
        now - Duration::minutes(2),
        Some(now - Duration::minutes(1)),
    )
    .await;
    let b = clip(&store, 2, now - Duration::minutes(1), Some(now)).await;
    event(&store, 1, Some(a), true).await;
    store.delete_camera(1).await.unwrap();

    assert_eq!(held(&store).await, set(&[a, b]));
    assert!(pending(&store).await.is_empty());
    event(&store, 2, Some(a), true).await;
    assert_eq!(pending(&store).await, set(&[a, b]));
    store.delete_camera(2).await.unwrap();
    assert_eq!(
        evictions(&store).await,
        2,
        "the deleted camera keeps its own match evidence"
    );
}
