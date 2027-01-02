//! SPEC-255: the alerts an allow list stopped.
//!
//! One row per audit event, with the plate token that matched, so that a later
//! alert for the same track can name the event it replaces. Rows stay on the
//! box: no upload and no diagnostics snapshot carries them.

use std::fmt;

use nexus_types::CameraId;

use crate::{Store, StoreError};

/// Rows older than this are dropped by [`Store::prune_plate_suppressions`].
pub const SUPPRESSION_MAX_AGE: std::time::Duration =
    std::time::Duration::from_secs(30 * 24 * 60 * 60);

/// One alert an allow list stopped.
#[derive(Clone, PartialEq, Eq)]
pub struct PlateSuppression {
    /// The audit event recorded in place of the alert.
    pub event_id: String,
    pub camera_id: CameraId,
    pub rule_id: String,
    pub sighting_id: String,
    /// The exact plate token. Never logged and never in an event.
    pub plate_token: String,
    pub token_key_version: u32,
    pub list_id: String,
    /// When the enrolment that its key came under was stored.
    pub enrolled_at_ms: i64,
    pub created_at_ms: i64,
}

impl fmt::Debug for PlateSuppression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `plate_token` is left out: a plate token is never logged.
        f.debug_struct("PlateSuppression")
            .field("event_id", &self.event_id)
            .field("camera_id", &self.camera_id)
            .field("rule_id", &self.rule_id)
            .field("sighting_id", &self.sighting_id)
            .field("token_key_version", &self.token_key_version)
            .field("list_id", &self.list_id)
            .field("enrolled_at_ms", &self.enrolled_at_ms)
            .field("created_at_ms", &self.created_at_ms)
            .finish_non_exhaustive()
    }
}

impl Store {
    pub async fn record_plate_suppression(&self, s: &PlateSuppression) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO plate_suppressions (event_id, camera_id, rule_id, sighting_id,
                                             plate_token, token_key_version, list_id,
                                             enrolled_at_ms, created_at_ms)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&s.event_id)
        .bind(s.camera_id)
        .bind(&s.rule_id)
        .bind(&s.sighting_id)
        .bind(&s.plate_token)
        .bind(s.token_key_version)
        .bind(&s.list_id)
        .bind(s.enrolled_at_ms)
        .bind(s.created_at_ms)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Names the alert that replaced the suppressed one. No error when the row
    /// is gone, pruned or cleared: the alert does not depend on it.
    pub async fn supersede_plate_suppression(
        &self,
        event_id: &str,
        by_event_id: &str,
    ) -> Result<(), StoreError> {
        sqlx::query("UPDATE plate_suppressions SET superseded_by_event_id = ? WHERE event_id = ?")
            .bind(by_event_id)
            .bind(event_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Drops rows older than [`SUPPRESSION_MAX_AGE`]. Returns how many.
    pub async fn prune_plate_suppressions(&self, now_ms: i64) -> Result<u64, StoreError> {
        let age_ms = i64::try_from(SUPPRESSION_MAX_AGE.as_millis()).unwrap_or(i64::MAX);
        Ok(
            sqlx::query("DELETE FROM plate_suppressions WHERE created_at_ms < ?")
                .bind(now_ms.saturating_sub(age_ms))
                .execute(&self.pool)
                .await?
                .rows_affected(),
        )
    }

    /// Drops the rows of every enrolment but `current`. That is asked after the
    /// rows are looked at: one that is recorded meanwhile is of an enrolment
    /// that had not ended, and stays.
    pub async fn keep_plate_suppressions_of(
        &self,
        current: impl FnOnce() -> Option<i64> + Send,
    ) -> Result<(), StoreError> {
        let held: Vec<i64> =
            sqlx::query_scalar("SELECT DISTINCT enrolled_at_ms FROM plate_suppressions")
                .fetch_all(&self.pool)
                .await?;
        let current = current();
        for ended in held.into_iter().filter(|at| Some(*at) != current) {
            sqlx::query("DELETE FROM plate_suppressions WHERE enrolled_at_ms = ?")
                .bind(ended)
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    /// Drops every row. Returns how many.
    pub async fn clear_plate_suppressions(&self) -> Result<u64, StoreError> {
        Ok(sqlx::query("DELETE FROM plate_suppressions")
            .execute(&self.pool)
            .await?
            .rows_affected())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY_MS: i64 = 24 * 60 * 60 * 1000;

    async fn open(dir: &std::path::Path) -> Store {
        let cfg = nexus_config::StoreConfig {
            url: format!("sqlite:{}?mode=rwc", dir.join("nexus.db").display()),
            seed_from_config: false,
            duckdb_attach: false,
            duckdb_path: std::path::PathBuf::from("/tmp/unused.duckdb"),
        };
        Store::open(&cfg).await.expect("open")
    }

    fn row(event_id: &str, created_at_ms: i64) -> PlateSuppression {
        PlateSuppression {
            event_id: event_id.into(),
            camera_id: 7,
            rule_id: "r-1".into(),
            sighting_id: "s-1".into(),
            plate_token: "4d".repeat(32),
            token_key_version: 3,
            list_id: "l-1".into(),
            enrolled_at_ms: 1,
            created_at_ms,
        }
    }

    /// Every event id and what superseded it.
    async fn rows(store: &Store) -> Vec<(String, Option<String>)> {
        sqlx::query_as(
            "SELECT event_id, superseded_by_event_id FROM plate_suppressions ORDER BY event_id",
        )
        .fetch_all(store.pool())
        .await
        .expect("rows")
    }

    #[tokio::test]
    async fn a_recorded_suppression_holds_every_value_and_survives_a_restart() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        store
            .record_plate_suppression(&row("e-1", 5))
            .await
            .expect("record");
        store.pool().close().await;
        let store = open(dir.path()).await;
        type Row = (
            String,
            i64,
            String,
            String,
            String,
            i64,
            String,
            i64,
            Option<String>,
        );
        let got: Vec<Row> = sqlx::query_as(
            "SELECT event_id, camera_id, rule_id, sighting_id, plate_token,
                    token_key_version, list_id, created_at_ms, superseded_by_event_id
             FROM plate_suppressions",
        )
        .fetch_all(store.pool())
        .await
        .expect("rows");
        let want: Row = (
            "e-1".into(),
            7,
            "r-1".into(),
            "s-1".into(),
            "4d".repeat(32),
            3,
            "l-1".into(),
            5,
            None,
        );
        assert_eq!(got, [want]);
    }

    #[tokio::test]
    async fn only_the_named_suppression_is_superseded() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        for id in ["e-1", "e-2"] {
            store
                .record_plate_suppression(&row(id, 5))
                .await
                .expect("record");
        }
        for id in ["e-2", "unknown"] {
            store
                .supersede_plate_suppression(id, "alert-9")
                .await
                .expect("supersede");
        }
        assert_eq!(
            rows(&store).await,
            [
                ("e-1".to_string(), None),
                ("e-2".to_string(), Some("alert-9".to_string()))
            ]
        );
    }

    #[tokio::test]
    async fn prune_drops_what_is_older_than_30_days() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        let now = 100 * DAY_MS;
        for (id, at) in [
            ("older", now - 30 * DAY_MS - 1),
            ("just 30 days", now - 30 * DAY_MS),
            ("new", now),
        ] {
            store
                .record_plate_suppression(&row(id, at))
                .await
                .expect("record");
        }
        assert_eq!(store.prune_plate_suppressions(now).await.expect("prune"), 1);
        assert_eq!(
            rows(&store).await,
            [
                ("just 30 days".to_string(), None),
                ("new".to_string(), None)
            ]
        );
        assert_eq!(store.prune_plate_suppressions(now).await.expect("prune"), 0);
    }

    #[tokio::test]
    async fn clear_empties_the_table() {
        let dir = tempfile::tempdir().expect("dir");
        let store = open(dir.path()).await;
        for id in ["e-1", "e-2"] {
            store
                .record_plate_suppression(&row(id, 5))
                .await
                .expect("record");
        }
        assert_eq!(store.clear_plate_suppressions().await.expect("clear"), 2);
        assert_eq!(rows(&store).await, []);
    }

    #[test]
    fn debug_leaves_the_token_out() {
        let shown = format!("{:?}", row("e-1", 5));
        assert!(!shown.contains("4d4d"), "{shown}");
        assert!(shown.contains("e-1"), "{shown}");
    }
}
