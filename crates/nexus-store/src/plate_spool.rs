//! SPEC-253 — the durable plate spool.
//!
//! Holds sightings (keyed tokens and sealed text, never plate text) until the
//! cloud acks them, so they survive an outage and a restart. The cloud keeps
//! the highest revision of a `sighting_id`, and so does the spool.

use nexus_cloud_protocol::v1::PlateSighting;
use sqlx::Row;

use crate::{Store, StoreError};

/// Rows older than this are dropped by [`Store::plate_spool_prune`].
pub const SPOOL_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 60 * 60);
/// The spool keeps at most this many rows, newest first.
pub const SPOOL_MAX_ROWS: u64 = 100_000;

/// One spooled sighting. `revision` and `is_final` come from the columns and
/// are already applied to `item`.
#[derive(Debug, Clone, PartialEq)]
pub struct SpoolRow {
    pub sighting_id: String,
    pub revision: u64,
    pub is_final: bool,
    pub item: PlateSighting,
}

impl Store {
    /// Inserts a sighting, or replaces the stored one when `item.revision` is
    /// higher. `created_at_ms` of an existing row is kept.
    pub async fn plate_spool_upsert(&self, item: &PlateSighting) -> Result<(), StoreError> {
        self.plate_spool_upsert_at(item, chrono::Utc::now().timestamp_millis())
            .await
    }

    async fn plate_spool_upsert_at(
        &self,
        item: &PlateSighting,
        now_ms: i64,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO plate_spool (sighting_id, revision, is_final, item_json, created_at_ms)
             VALUES (?, ?, ?, ?, ?)
             ON CONFLICT(sighting_id) DO UPDATE SET
                 revision = excluded.revision,
                 is_final = excluded.is_final,
                 item_json = excluded.item_json
             WHERE excluded.revision > plate_spool.revision",
        )
        .bind(&item.sighting_id)
        .bind(i64::try_from(item.revision).unwrap_or(i64::MAX))
        .bind(item.is_final)
        .bind(serde_json::to_string(item)?)
        .bind(now_ms)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Oldest rows first. `revision` and `is_final` in `item` are the column
    /// values. A row whose `item_json` no longer parses (written by another
    /// engine version, say) is deleted and skipped, so it cannot stall the
    /// uplink; one warning reports how many were dropped.
    pub async fn plate_spool_oldest(&self, limit: u32) -> Result<Vec<SpoolRow>, StoreError> {
        let rows = sqlx::query(
            "SELECT sighting_id, revision, is_final, item_json FROM plate_spool
             ORDER BY created_at_ms, sighting_id LIMIT ?",
        )
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        let mut good = Vec::with_capacity(rows.len());
        let mut bad = Vec::new();
        for r in &rows {
            let sighting_id: String = r.get("sighting_id");
            let revision = u64::try_from(r.get::<i64, _>("revision")).unwrap_or(0);
            let is_final: bool = r.get("is_final");
            // Never the parse error: it can quote the row.
            let Ok(mut item) = serde_json::from_str::<PlateSighting>(r.get("item_json")) else {
                bad.push((sighting_id, revision));
                continue;
            };
            item.revision = revision;
            item.is_final = is_final;
            good.push(SpoolRow {
                sighting_id,
                revision,
                is_final,
                item,
            });
        }
        if !bad.is_empty() {
            self.plate_spool_delete_sent(&bad).await?;
            tracing::warn!(
                dropped = bad.len(),
                "plate spool: dropped rows that no longer parse"
            );
        }
        Ok(good)
    }

    /// Deletes each `(sighting_id, revision)` only if the row is still at
    /// that revision.
    pub async fn plate_spool_delete_sent(&self, sent: &[(String, u64)]) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        for (id, revision) in sent {
            sqlx::query("DELETE FROM plate_spool WHERE sighting_id = ? AND revision = ?")
                .bind(id)
                .bind(i64::try_from(*revision).unwrap_or(i64::MAX))
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Marks every open row final and bumps its revision. Called once at
    /// engine start, so a sighting left open by a stop is resent as final.
    pub async fn plate_spool_finalise_open(&self) -> Result<u64, StoreError> {
        let done = sqlx::query(
            "UPDATE plate_spool SET is_final = 1, revision = revision + 1 WHERE is_final = 0",
        )
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected())
    }

    /// Drops rows older than [`SPOOL_MAX_AGE`], then the oldest rows beyond
    /// [`SPOOL_MAX_ROWS`]. Returns how many it dropped.
    pub async fn plate_spool_prune(&self, now_ms: i64) -> Result<u64, StoreError> {
        let age_ms = i64::try_from(SPOOL_MAX_AGE.as_millis()).unwrap_or(i64::MAX);
        self.plate_spool_prune_with(now_ms, age_ms, SPOOL_MAX_ROWS)
            .await
    }

    async fn plate_spool_prune_with(
        &self,
        now_ms: i64,
        max_age_ms: i64,
        max_rows: u64,
    ) -> Result<u64, StoreError> {
        let mut tx = self.pool.begin().await?;
        let by_age = sqlx::query("DELETE FROM plate_spool WHERE created_at_ms < ?")
            .bind(now_ms.saturating_sub(max_age_ms))
            .execute(&mut *tx)
            .await?
            .rows_affected();
        let by_count = sqlx::query(
            "DELETE FROM plate_spool WHERE sighting_id IN (
                 SELECT sighting_id FROM plate_spool
                 ORDER BY created_at_ms DESC, sighting_id DESC LIMIT -1 OFFSET ?)",
        )
        .bind(i64::try_from(max_rows).unwrap_or(i64::MAX))
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        Ok(by_age + by_count)
    }

    pub async fn plate_spool_clear(&self) -> Result<u64, StoreError> {
        Ok(sqlx::query("DELETE FROM plate_spool")
            .execute(&self.pool)
            .await?
            .rows_affected())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn open(dir: &std::path::Path) -> Store {
        let cfg = nexus_config::StoreConfig {
            url: format!("sqlite:{}?mode=rwc", dir.join("spool.db").display()),
            seed_from_config: false,
            duckdb_attach: false,
            duckdb_path: std::path::PathBuf::from("/tmp/unused.duckdb"),
        };
        Store::open(&cfg).await.expect("open")
    }

    fn item(id: &str, revision: u64, is_final: bool) -> PlateSighting {
        PlateSighting {
            bbox: vec![1, 2, 3, 4],
            camera_id: 1,
            confidence: 0.5,
            entity_local_id: "e1".into(),
            frame_h: 720,
            frame_w: 1280,
            is_final,
            plate_px_width: 90,
            plate_text_sealed_b64: "U0VBTEVE".into(),
            plate_token: "1".repeat(64),
            plate_token_folded: "2".repeat(64),
            recogniser_model: "test-model".into(),
            revision,
            sighting_id: id.into(),
            started_ts: "2026-01-01T00:00:00Z".into(),
            token_key_version: 1,
            ts: "2026-01-01T00:00:01Z".into(),
        }
    }

    async fn created_at(store: &Store, id: &str) -> i64 {
        sqlx::query("SELECT created_at_ms FROM plate_spool WHERE sighting_id = ?")
            .bind(id)
            .fetch_one(store.pool())
            .await
            .expect("row")
            .get(0)
    }

    async fn ids(store: &Store) -> Vec<String> {
        let rows = store.plate_spool_oldest(1000).await.expect("oldest");
        rows.into_iter().map(|r| r.sighting_id).collect()
    }

    #[tokio::test]
    async fn upsert_keeps_the_higher_revision() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        store
            .plate_spool_upsert_at(&item("a", 2, false), 100)
            .await
            .expect("up");
        store
            .plate_spool_upsert_at(&item("a", 1, false), 200)
            .await
            .expect("up");
        store
            .plate_spool_upsert_at(&item("a", 2, true), 200)
            .await
            .expect("up");
        let rows = store.plate_spool_oldest(10).await.expect("oldest");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].revision, 2);
        assert!(!rows[0].is_final);

        store
            .plate_spool_upsert_at(&item("a", 3, true), 300)
            .await
            .expect("up");
        let rows = store.plate_spool_oldest(10).await.expect("oldest");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].revision, 3);
        assert!(rows[0].is_final);
        assert_eq!(rows[0].item, item("a", 3, true));
        assert_eq!(created_at(&store, "a").await, 100);
    }

    #[tokio::test]
    async fn rows_survive_a_restart() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        store
            .plate_spool_upsert(&item("a", 1, false))
            .await
            .expect("up");
        store.pool().close().await;
        drop(store);
        let store = open(dir.path()).await;
        assert_eq!(ids(&store).await, vec!["a".to_string()]);
    }

    #[tokio::test]
    async fn prune_drops_the_oldest_by_age_then_by_count() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        for (id, at) in [("a", 10), ("b", 20), ("c", 30), ("d", 40), ("e", 50)] {
            store
                .plate_spool_upsert_at(&item(id, 1, false), at)
                .await
                .expect("up");
        }
        // Age: now 60, max age 45 drops rows created before 15.
        assert_eq!(
            store
                .plate_spool_prune_with(60, 45, 100)
                .await
                .expect("prune"),
            1
        );
        assert_eq!(ids(&store).await, ["b", "c", "d", "e"]);
        // Count: keep the newest 2.
        assert_eq!(
            store
                .plate_spool_prune_with(60, 1000, 2)
                .await
                .expect("prune"),
            2
        );
        assert_eq!(ids(&store).await, ["d", "e"]);
        assert_eq!(
            store
                .plate_spool_prune_with(60, 1000, 2)
                .await
                .expect("prune"),
            0
        );
    }

    #[tokio::test]
    async fn delete_sent_only_deletes_the_revision_that_was_sent() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        store
            .plate_spool_upsert(&item("a", 1, false))
            .await
            .expect("up");
        store
            .plate_spool_upsert(&item("b", 1, false))
            .await
            .expect("up");
        store
            .plate_spool_upsert(&item("a", 2, false))
            .await
            .expect("up");
        store
            .plate_spool_delete_sent(&[("a".into(), 1), ("b".into(), 1)])
            .await
            .expect("delete");
        assert_eq!(ids(&store).await, ["a"]);
    }

    #[tokio::test]
    async fn finalise_open_marks_open_rows_final_and_bumps_their_revision() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        store
            .plate_spool_upsert_at(&item("a", 4, false), 1)
            .await
            .expect("up");
        store
            .plate_spool_upsert_at(&item("b", 7, true), 2)
            .await
            .expect("up");
        assert_eq!(store.plate_spool_finalise_open().await.expect("fin"), 1);
        let rows = store.plate_spool_oldest(10).await.expect("oldest");
        assert_eq!((rows[0].revision, rows[0].is_final), (5, true));
        assert_eq!((rows[0].item.revision, rows[0].item.is_final), (5, true));
        assert_eq!((rows[1].revision, rows[1].is_final), (7, true));
        assert_eq!(store.plate_spool_finalise_open().await.expect("fin"), 0);
    }

    #[tokio::test]
    async fn oldest_deletes_and_skips_a_row_that_no_longer_parses() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        store
            .plate_spool_upsert_at(&item("a", 1, false), 10)
            .await
            .expect("up");
        sqlx::query(
            "INSERT INTO plate_spool (sighting_id, revision, is_final, item_json, created_at_ms)
             VALUES ('b', 1, 0, '{\"sighting_id\":\"b\"}', 20)",
        )
        .execute(store.pool())
        .await
        .expect("raw insert");
        store
            .plate_spool_upsert_at(&item("c", 1, false), 30)
            .await
            .expect("up");
        let rows = store.plate_spool_oldest(10).await.expect("oldest");
        assert_eq!(
            rows.into_iter().map(|r| r.item).collect::<Vec<_>>(),
            vec![item("a", 1, false), item("c", 1, false)]
        );
        let left: i64 = sqlx::query("SELECT COUNT(*) FROM plate_spool WHERE sighting_id = 'b'")
            .fetch_one(store.pool())
            .await
            .expect("count")
            .get(0);
        assert_eq!(left, 0);
    }

    #[tokio::test]
    async fn clear_empties_the_table() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        store
            .plate_spool_upsert(&item("a", 1, false))
            .await
            .expect("up");
        store
            .plate_spool_upsert(&item("b", 1, false))
            .await
            .expect("up");
        assert_eq!(store.plate_spool_clear().await.expect("clear"), 2);
        assert_eq!(ids(&store).await, Vec::<String>::new());
    }
}
