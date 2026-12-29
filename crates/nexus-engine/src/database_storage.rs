//! Read-only SQLite file, WAL, and database-filesystem visibility.

use nexus_store::Store;
use std::path::{Path, PathBuf};

#[derive(Debug, serde::Serialize)]
pub(crate) struct DatabaseStorage {
    pub path: PathBuf,
    /// SQLite logical pages, including pages reusable by later writes.
    pub logical_bytes: Option<u64>,
    pub reusable_bytes: Option<u64>,
    /// An absent WAL is zero; an unreadable WAL is unknown.
    pub wal_bytes: Option<u64>,
    /// User-available bytes on the database filesystem.
    pub fs_free_bytes: Option<u64>,
    pub fs_total_bytes: Option<u64>,
    /// Unknown when either filesystem identity cannot be read.
    pub same_filesystem_as_clips: Option<bool>,
}

pub(crate) async fn sample(store: &Store, clips_dir: &Path) -> Option<DatabaseStorage> {
    let path: String =
        sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name = 'main'")
            .fetch_one(store.pool())
            .await
            .ok()?;
    let path = database_path(path)?;
    let page_size = pragma_count(store, "PRAGMA page_size").await;
    let page_count = pragma_count(store, "PRAGMA page_count").await;
    let freelist_count = pragma_count(store, "PRAGMA freelist_count").await;
    let logical_bytes = page_size
        .zip(page_count)
        .and_then(|(size, count)| size.checked_mul(count));
    let reusable_bytes = page_size
        .zip(freelist_count)
        .and_then(|(size, count)| size.checked_mul(count));
    let wal_bytes = wal_file_bytes(&path).await;
    let (fs_total_bytes, fs_free_bytes) = filesystem_space(&path).await;
    let same_filesystem_as_clips = same_filesystem(&path, clips_dir).await;

    Some(DatabaseStorage {
        path,
        logical_bytes,
        reusable_bytes,
        wal_bytes,
        fs_free_bytes,
        fs_total_bytes,
        same_filesystem_as_clips,
    })
}

fn database_path(path: String) -> Option<PathBuf> {
    (!path.is_empty()).then(|| PathBuf::from(path))
}

async fn wal_file_bytes(database: &Path) -> Option<u64> {
    let mut wal_path = database.as_os_str().to_os_string();
    wal_path.push("-wal");
    match tokio::fs::metadata(PathBuf::from(wal_path)).await {
        Ok(meta) => Some(meta.len()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(0),
        Err(_) => None,
    }
}

/// A separate database disk cannot be relieved by deleting clips elsewhere.
pub(crate) fn classify_distinct_pressure(
    reading: &DatabaseStorage,
    low_pct: u8,
    panic_pct: u8,
) -> Option<&'static str> {
    if reading.same_filesystem_as_clips != Some(false) {
        return None;
    }
    let (Some(free), Some(total)) = (reading.fs_free_bytes, reading.fs_total_bytes) else {
        return None;
    };
    if total == 0 {
        return None;
    }
    let free_pct = (free as f64 / total as f64) * 100.0;
    if free_pct <= panic_pct as f64 {
        Some("panic")
    } else if free_pct <= low_pct as f64 {
        Some("low")
    } else {
        Some("ok")
    }
}

async fn pragma_count(store: &Store, statement: &str) -> Option<u64> {
    let value: i64 = sqlx::query_scalar(statement)
        .fetch_one(store.pool())
        .await
        .ok()?;
    u64::try_from(value).ok()
}

#[cfg(unix)]
async fn filesystem_space(path: &Path) -> (Option<u64>, Option<u64>) {
    let path = path.to_path_buf();
    match tokio::task::spawn_blocking(move || nix::sys::statvfs::statvfs(&path)).await {
        Ok(Ok(stat)) => {
            let fragment = stat.fragment_size();
            #[allow(clippy::unnecessary_cast)]
            let blocks = stat.blocks() as u64;
            #[allow(clippy::unnecessary_cast)]
            let available = stat.blocks_available() as u64;
            (
                blocks.checked_mul(fragment),
                available.checked_mul(fragment),
            )
        }
        _ => (None, None),
    }
}

#[cfg(not(unix))]
async fn filesystem_space(_path: &Path) -> (Option<u64>, Option<u64>) {
    (None, None)
}

#[cfg(unix)]
async fn same_filesystem(database: &Path, clips: &Path) -> Option<bool> {
    use std::os::unix::fs::MetadataExt;
    let database = tokio::fs::metadata(database).await.ok()?;
    let clips = tokio::fs::metadata(clips).await.ok()?;
    Some(database.dev() == clips.dev())
}

#[cfg(not(unix))]
async fn same_filesystem(_database: &Path, _clips: &Path) -> Option<bool> {
    None
}

#[cfg(test)]
mod tests {
    use super::sample;
    use nexus_config::StoreConfig;
    use nexus_store::Store;
    use std::path::PathBuf;

    async fn fixture() -> (tempfile::TempDir, Store, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nexus.db");
        let clips = dir.path().join("clips");
        tokio::fs::create_dir(&clips).await.unwrap();
        let store = Store::open(&StoreConfig {
            url: format!("sqlite:{}?mode=rwc", db_path.display()),
            seed_from_config: false,
            duckdb_attach: false,
            duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
        })
        .await
        .unwrap();
        (dir, store, clips)
    }

    #[tokio::test]
    async fn database_storage_reports_pages_wal_and_shared_filesystem() {
        let (_dir, store, clips) = fixture().await;
        let before = sample(&store, &clips).await.unwrap();
        assert!(before.logical_bytes.unwrap() > 0);
        assert!(before.fs_free_bytes.unwrap() > 0);
        assert_eq!(before.same_filesystem_as_clips, Some(true));

        sqlx::query("CREATE TABLE monitor_payload (data BLOB)")
            .execute(store.pool())
            .await
            .unwrap();
        sqlx::query("INSERT INTO monitor_payload VALUES (zeroblob(65536))")
            .execute(store.pool())
            .await
            .unwrap();
        let grown = sample(&store, &clips).await.unwrap();
        assert!(grown.wal_bytes.unwrap() > before.wal_bytes.unwrap());

        sqlx::query("DELETE FROM monitor_payload")
            .execute(store.pool())
            .await
            .unwrap();
        let deleted = sample(&store, &clips).await.unwrap();
        assert!(deleted.reusable_bytes.unwrap() > 0);
        assert!(deleted.logical_bytes.unwrap() >= before.logical_bytes.unwrap());
    }

    #[tokio::test]
    async fn database_storage_unknown_clips_filesystem_stays_unknown() {
        let (dir, store, _clips) = fixture().await;
        let missing_clips = dir.path().join("missing-clips");
        let reading = sample(&store, &missing_clips).await.unwrap();
        assert!(reading.logical_bytes.unwrap() > 0);
        assert_eq!(reading.same_filesystem_as_clips, None);
    }

    #[tokio::test]
    async fn database_storage_unavailable_pool_has_no_fabricated_measurements() {
        let (_dir, store, clips) = fixture().await;
        assert_eq!(
            super::pragma_count(&store, "PRAGMA no_such_pragma").await,
            None
        );
        store.pool().close().await;
        assert!(sample(&store, &clips).await.is_none());
    }

    #[tokio::test]
    async fn database_storage_absent_wal_is_zero() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            super::wal_file_bytes(&dir.path().join("nexus.db")).await,
            Some(0)
        );
    }

    #[test]
    fn database_storage_memory_database_has_no_file_snapshot() {
        // SQLite reports an empty `file` for an in-memory main database.
        assert!(super::database_path(String::new()).is_none());
    }

    #[test]
    fn database_storage_classifies_only_distinct_known_disk_pressure() {
        let mut reading = super::DatabaseStorage {
            path: PathBuf::from("nexus.db"),
            logical_bytes: Some(1),
            reusable_bytes: Some(0),
            wal_bytes: Some(0),
            fs_free_bytes: Some(2),
            fs_total_bytes: Some(100),
            same_filesystem_as_clips: Some(false),
        };
        assert_eq!(
            super::classify_distinct_pressure(&reading, 5, 2),
            Some("panic")
        );
        reading.fs_free_bytes = Some(5);
        assert_eq!(
            super::classify_distinct_pressure(&reading, 5, 2),
            Some("low")
        );
        reading.fs_free_bytes = Some(6);
        assert_eq!(
            super::classify_distinct_pressure(&reading, 5, 2),
            Some("ok")
        );
        reading.same_filesystem_as_clips = Some(true);
        assert_eq!(super::classify_distinct_pressure(&reading, 5, 2), None);
        reading.same_filesystem_as_clips = Some(false);
        reading.fs_total_bytes = Some(0);
        assert_eq!(super::classify_distinct_pressure(&reading, 5, 2), None);
        reading.fs_total_bytes = None;
        assert_eq!(super::classify_distinct_pressure(&reading, 5, 2), None);
        reading.fs_total_bytes = Some(100);
        reading.fs_free_bytes = None;
        assert_eq!(super::classify_distinct_pressure(&reading, 5, 2), None);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn database_storage_distinguishes_separate_filesystems() {
        let (_dir, store, _clips) = fixture().await;
        let other = tempfile::tempdir_in("/dev/shm").unwrap();
        let reading = sample(&store, other.path()).await.unwrap();
        assert_eq!(reading.same_filesystem_as_clips, Some(false));
    }
}
