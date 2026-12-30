//! Durable removal evidence, separate from upload-loss accounting.

use chrono::{DateTime, SecondsFormat, Utc};

use crate::recording_delivery::SELECTED_GATE;
use sqlx::Row;

use crate::{ClipId, ClipRow, SqliteTx, Store, StoreError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClipDeletionReason {
    Pressure,
    Quarantine,
    Retention,
    Abandoned,
    RecorderDiscard,
}

impl ClipDeletionReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pressure => "pressure",
            Self::Quarantine => "quarantine",
            Self::Retention => "retention",
            Self::Abandoned => "abandoned",
            Self::RecorderDiscard => "recorder_discard",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClipUnlinkOutcome {
    Removed,
    NotFound,
    Failed,
}

impl ClipUnlinkOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Removed => "removed",
            Self::NotFound => "not_found",
            Self::Failed => "failed",
        }
    }
}

/// Physical locator and actual artifact outcomes; absent from ordinary readers.
#[derive(Debug)]
pub struct PendingClipDeletion {
    pub clip: ClipRow,
    pub reason: String,
    pub media_unlink: String,
    pub stills_unlink: String,
}

impl Store {
    /// The claim snapshots selection before its journal intent hides the row.
    /// The same writer transaction applies loss/held accounting exactly once.
    pub(crate) async fn claim_clip_deletion_tx(
        &self,
        tx: &mut SqliteTx<'_>,
        clip_id: ClipId,
        reason: ClipDeletionReason,
        floor: Option<String>,
    ) -> Result<crate::motion::DeletedClip, StoreError> {
        let now = Utc::now();
        let deleted = self
            .account_clip_deletion_tx(tx, clip_id, floor, now)
            .await?;
        self.prepare_clip_deletion_tx(tx, clip_id, reason).await?;
        if deleted.held
            && matches!(
                reason,
                ClipDeletionReason::Pressure | ClipDeletionReason::Quarantine
            )
        {
            crate::recording_delivery::add_to_bucket(
                self,
                tx,
                deleted.camera_id,
                crate::RecordingSource::Ordinary,
                now,
                &crate::recording_delivery::DeliveryCounters {
                    held_pressure_deleted_count: 1,
                    ..Default::default()
                },
            )
            .await?;
        }
        Ok(deleted)
    }

    /// Revalidate expiration and source under ownership and the writer lock.
    /// No filesystem work is performed while this transaction is open.
    pub async fn claim_retention_clip(
        &self,
        selected: &ClipRow,
        cutoff: DateTime<Utc>,
    ) -> Result<Option<tokio::sync::OwnedRwLockWriteGuard<()>>, StoreError> {
        let Ok(guard) = self.clip_operation_lock(selected.id).try_write_owned() else {
            return Ok(None);
        };
        let floor = self.eviction_floor().await;
        let mut tx = self.begin_tx().await?;
        let eligible: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM active_motion_clips WHERE id = ?1
               AND ended_at IS NOT NULL AND started_at < ?2
               AND hot_handle IS ?3 AND hot_path IS ?4)",
        )
        .bind(selected.id)
        .bind(cutoff.to_rfc3339())
        .bind(&selected.hot_handle)
        .bind(&selected.hot_path)
        .fetch_one(&mut *tx)
        .await?;
        if !eligible {
            return Ok(None);
        }
        self.claim_clip_deletion_tx(&mut tx, selected.id, ClipDeletionReason::Retention, floor)
            .await?;
        tx.commit().await?;
        Ok(Some(guard))
    }

    /// Fair keyset page, independent of active cameras, retention and pressure.
    /// Failed artifacts back off for a minute; progress on children stays ready.
    pub async fn pending_clip_deletion_ids(
        &self,
        after_id: ClipId,
        limit: u32,
    ) -> Result<Vec<ClipId>, StoreError> {
        Ok(sqlx::query_scalar(
            "SELECT clip_id FROM motion_clip_deletions
              WHERE deleted_at IS NULL AND clip_id > ?1
                AND ((media_unlink != 'failed' AND stills_unlink != 'failed')
                     OR unlink_updated_at <= ?2)
              ORDER BY clip_id LIMIT ?3",
        )
        .bind(after_id)
        .bind(
            (Utc::now() - chrono::Duration::minutes(1))
                .to_rfc3339_opts(SecondsFormat::Millis, true),
        )
        .bind(i64::from(limit.min(100)))
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn has_pending_clip_deletions(
        &self,
        hot_handles: &[String],
    ) -> Result<bool, StoreError> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM motion_clips WHERE id IN pending_clip_deletions
              AND hot_handle IN (SELECT value FROM json_each(?1)))",
        )
        .bind(serde_json::to_string(hot_handles)?)
        .fetch_one(&self.pool)
        .await?)
    }

    /// Caller retains exclusive clip ownership while using this locator.
    pub async fn pending_clip_deletion(
        &self,
        clip_id: ClipId,
    ) -> Result<Option<PendingClipDeletion>, StoreError> {
        let Some(journal) = sqlx::query(
            "SELECT reason, media_unlink, stills_unlink FROM motion_clip_deletions
              WHERE clip_id = ? AND deleted_at IS NULL",
        )
        .bind(clip_id)
        .fetch_optional(&self.pool)
        .await?
        else {
            return Ok(None);
        };
        let select =
            crate::motion::CLIP_SELECT_COLUMNS_BASE.replace("active_motion_clips", "motion_clips");
        let Some(row) = sqlx::query(&format!("{select} WHERE id = ?"))
            .bind(clip_id)
            .fetch_optional(&self.pool)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(PendingClipDeletion {
            clip: crate::motion::clip_row_from_row(row)?,
            reason: journal.get(0),
            media_unlink: journal.get(1),
            stills_unlink: journal.get(2),
        }))
    }

    /// At most 512 child rows and only the first nonempty statement per call.
    /// Zero means ready for unlink, never permission to use an FK cascade.
    pub async fn drain_clip_deletion_batch(&self, clip_id: ClipId) -> Result<u64, StoreError> {
        let mut tx = self.begin_tx().await?;
        let pending: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pending_clip_deletions WHERE clip_id = ?)",
        )
        .bind(clip_id)
        .fetch_one(&mut *tx)
        .await?;
        if !pending {
            return Ok(0);
        }
        for statement in [
            "DELETE FROM motion_events WHERE id IN (SELECT id FROM motion_events WHERE clip_id = ?1 LIMIT 512)",
            "DELETE FROM alert_sink_outbox WHERE id IN (
                SELECT id FROM alert_sink_outbox WHERE event_id IN (
                    SELECT event_id FROM events WHERE clip_id = ?1 ORDER BY rowid LIMIT 512) LIMIT 512)",
            "DELETE FROM events WHERE rowid IN (
                SELECT rowid FROM events WHERE clip_id = ?1 ORDER BY rowid LIMIT 512)
                AND NOT EXISTS (SELECT 1 FROM alert_sink_outbox o WHERE o.event_id = events.event_id)",
        ] {
            let changed = sqlx::query(statement).bind(clip_id).execute(&mut *tx).await?.rows_affected();
            if changed > 0 {
                tx.commit().await?;
                return Ok(changed);
            }
        }
        tx.commit().await?;
        Ok(0)
    }

    /// Only resolved artifacts and an empty child set allow physical removal.
    /// Keep the exclusive operation guard through this call; retry never recounts.
    pub async fn finish_clip_deletion(&self, clip_id: ClipId) -> Result<bool, StoreError> {
        let mut tx = self.begin_tx().await?;
        let changed = sqlx::query(
            "DELETE FROM motion_clips WHERE id = ?1
               AND EXISTS (SELECT 1 FROM motion_clip_deletions d WHERE d.clip_id = ?1
                 AND d.deleted_at IS NULL AND d.media_unlink IN ('removed', 'not_found')
                 AND d.stills_unlink IN ('removed', 'not_found'))
               AND NOT EXISTS (SELECT 1 FROM motion_events WHERE clip_id = ?1)
               AND NOT EXISTS (SELECT 1 FROM events WHERE clip_id = ?1)",
        )
        .bind(clip_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        Ok(changed > 0)
    }

    /// Record filesystem results separately from the committed row deletion.
    /// `None` leaves that artifact's outcome unchanged; a crash before this
    /// call leaves `pending`, never an invented successful unlink.
    pub async fn record_clip_unlink_outcome(
        &self,
        clip_id: ClipId,
        media: Option<ClipUnlinkOutcome>,
        stills: Option<ClipUnlinkOutcome>,
    ) -> Result<u64, StoreError> {
        if media.is_none() && stills.is_none() {
            return Ok(0);
        }
        Ok(sqlx::query(
            "UPDATE motion_clip_deletions
                SET media_unlink = COALESCE(?2, media_unlink),
                    stills_unlink = COALESCE(?3, stills_unlink),
                    unlink_updated_at = ?4
              WHERE clip_id = ?1",
        )
        .bind(clip_id)
        .bind(media.map(ClipUnlinkOutcome::as_str))
        .bind(stills.map(ClipUnlinkOutcome::as_str))
        .bind(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true))
        .execute(&self.pool)
        .await?
        .rows_affected())
    }

    /// Prune completed deletions older than 30 days, at most 512 per call.
    /// Pending intents remain available for a resumed deletion after restart.
    pub async fn prune_clip_deletions(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StoreError> {
        let cutoff =
            (now - chrono::Duration::days(30)).to_rfc3339_opts(SecondsFormat::Millis, true);
        Ok(sqlx::query(
            "DELETE FROM motion_clip_deletions WHERE clip_id IN (
                SELECT clip_id FROM motion_clip_deletions
                 WHERE deleted_at < ?1 ORDER BY deleted_at, clip_id LIMIT ?2)",
        )
        .bind(cutoff)
        .bind(i64::from(limit.min(512)))
        .execute(&self.pool)
        .await?
        .rows_affected())
    }

    /// Snapshot the reason and selection BEFORE detaching/draining children.
    /// The caller owns the writer transaction and deletion claim. Committing
    /// this intent alone is not evidence of deletion: only the DELETE trigger
    /// stamps `deleted_at`. A retry preserves the original snapshot.
    pub async fn prepare_clip_deletion_tx(
        &self,
        tx: &mut SqliteTx<'_>,
        clip_id: ClipId,
        reason: ClipDeletionReason,
    ) -> Result<u64, StoreError> {
        Ok(sqlx::query(&format!(
            "INSERT INTO motion_clip_deletions (
                clip_id, camera_id, started_at, ended_at, size_bytes,
                had_hot_copy, had_cold_copy, selected, reason, intended_at
             ) SELECT id, camera_id, started_at, ended_at, size_bytes,
                      hot_handle IS NOT NULL, cold_handle IS NOT NULL,
                      {SELECTED_GATE}, ?2, ?3
                 FROM active_motion_clips AS motion_clips WHERE id = ?1
             ON CONFLICT(clip_id) DO NOTHING"
        ))
        .bind(clip_id)
        .bind(reason.as_str())
        .bind(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true))
        .execute(&mut **tx)
        .await?
        .rows_affected())
    }
}
