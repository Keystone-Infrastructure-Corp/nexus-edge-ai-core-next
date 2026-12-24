//! SPEC-202 — hold unmatched motion clips on a metered core.
//!
//! * `storage_cold_replica.upload_selection` defaults to `all` with no
//!   floor; switching `rule_matches -> all` stamps `upload_all_since`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;

use chrono::{DateTime, TimeZone, Utc};
use nexus_config::StoreConfig;
use nexus_store::motion::UploadSelection;
use nexus_store::Store;
use tempfile::TempDir;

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
    (store, dir)
}

fn at(h: u32, m: u32, s: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 1, h, m, s).unwrap()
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

#[test]
fn upload_selection_round_trips_its_stored_text() {
    for mode in [UploadSelection::All, UploadSelection::RuleMatches] {
        assert_eq!(mode.as_str().parse::<UploadSelection>().unwrap(), mode);
    }
    assert_eq!(UploadSelection::RuleMatches.as_str(), "rule_matches");
    assert!("metered".parse::<UploadSelection>().is_err());
}
