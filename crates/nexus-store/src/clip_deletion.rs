//! Durable removal evidence, separate from upload-loss accounting.

use chrono::{DateTime, SecondsFormat, Utc};

use crate::recording_delivery::SELECTED_GATE;
use crate::{ClipId, SqliteTx, Store, StoreError};

#[derive(Debug, Clone, Copy)]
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

#[derive(Debug, Clone, Copy)]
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

impl Store {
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
              WHERE clip_id = ?1 AND deleted_at IS NOT NULL",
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
