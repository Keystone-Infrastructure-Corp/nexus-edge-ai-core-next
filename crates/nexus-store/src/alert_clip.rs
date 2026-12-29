//! Alert-clip metadata store (M-Alert-Clip P2/P3).
//!
//! CRUD for the `alert_clips` table (migration 0026) and the
//! `events.alert_clip_id` link. An alert clip is the short, burned-in
//! MP4 that covers only the alert timeframe; it is built asynchronously
//! by the pipeline's `AlertClipBuilder` and reclaimed from hot storage
//! once every alert event that shares it has been delivered to all
//! sinks. See
//! `../../../nexus-cloud-console/docs/edge-core/M_ALERT_CLIP.md`.
//!
//! Lifecycle (`alert_clips.state`):
//! ```text
//!   building ──build ok──> ready ──all sinks delivered──> evicted
//!       └──build error──> failed
//! ```

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;

use nexus_types::CameraId;

use crate::recording_delivery::{
    add_to_bucket, take_back_loss, DeliveryCounters, RecordingSource, ALERT_GATES,
};
use crate::{Store, StoreError};

/// Primary key of an `alert_clips` row.
pub type AlertClipId = i64;

/// Args to open a fresh `alert_clips` row (inserted `state='building'`).
#[derive(Debug, Clone)]
pub struct NewAlertClip {
    pub camera_id: CameraId,
    /// Window start (`alert_ts - pre_secs`).
    pub started_at: DateTime<Utc>,
    /// Path relative to `clips.clips_dir` (same root as motion clips),
    /// under the `alert/` subdir. See `alert_clip::alert_clip_rel_path`
    /// in `nexus-pipeline`.
    pub path: String,
}

/// Hydrated `alert_clips` row.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertClipRow {
    pub id: AlertClipId,
    pub camera_id: CameraId,
    pub path: String,
    pub started_at: DateTime<Utc>,
    /// `NULL` until the MP4 is finalized (`state='ready'`).
    pub ready_at: Option<DateTime<Utc>>,
    pub state: String,
    pub duration_ms: i64,
    pub size_bytes: i64,
    /// 64-char lowercase hex of the finalized MP4, stamped when the
    /// builder marks the clip `ready`. `None` if hashing failed (the
    /// clip still serves local sinks but is skipped by the cold
    /// replicator, since the cloud `clip_replicated` envelope requires
    /// `sha256_hex`). Migration 0027.
    pub sha256: Option<String>,
    /// Active cold backend handle when the clip was replicated, or
    /// `None` while still hot-only. Migration 0027.
    pub cold_handle: Option<String>,
    /// Backend-relative path of the cold copy, or `None`. Migration 0027.
    pub cold_path: Option<String>,
    /// Wall-clock the clip was durably cold-replicated, or `None`.
    /// Gates the P6 evictor: a hot alert file is only reclaimed after
    /// this is set OR the grace window elapses. Migration 0027.
    pub cold_uploaded_at: Option<DateTime<Utc>>,
    /// Count of consecutive failed cold-upload attempts (diagnostics /
    /// retry gating). Migration 0027.
    pub cold_attempts: i64,
}

impl AlertClipRow {
    /// True once the MP4 is finalized and safe for a sink to read.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.state == "ready"
    }
}

fn parse_dt(s: &str) -> Result<DateTime<Utc>, StoreError> {
    DateTime::parse_from_rfc3339(s)
        .map(|d| d.with_timezone(&Utc))
        .map_err(|e| StoreError::Decode(format!("alert_clips timestamp `{s}`: {e}")))
}

fn alert_clip_row_from_row(row: sqlx::sqlite::SqliteRow) -> Result<AlertClipRow, StoreError> {
    let ready_at = row
        .get::<Option<String>, _>("ready_at")
        .map(|s| parse_dt(&s))
        .transpose()?;
    let cold_uploaded_at = row
        .get::<Option<String>, _>("cold_uploaded_at")
        .map(|s| parse_dt(&s))
        .transpose()?;
    Ok(AlertClipRow {
        id: row.get::<i64, _>("id"),
        camera_id: row.get::<i64, _>("camera_id") as CameraId,
        path: row.get::<String, _>("path"),
        started_at: parse_dt(&row.get::<String, _>("started_at"))?,
        ready_at,
        state: row.get::<String, _>("state"),
        duration_ms: row.get::<i64, _>("duration_ms"),
        size_bytes: row.get::<i64, _>("size_bytes"),
        sha256: row.get::<Option<String>, _>("sha256"),
        cold_handle: row.get::<Option<String>, _>("cold_handle"),
        cold_path: row.get::<Option<String>, _>("cold_path"),
        cold_uploaded_at,
        cold_attempts: row.get::<i64, _>("cold_attempts"),
    })
}

const ALERT_CLIP_COLUMNS: &str = "id, camera_id, path, started_at, ready_at, state, \
     duration_ms, size_bytes, sha256, cold_handle, cold_path, cold_uploaded_at, cold_attempts";

/// Args for [`Store::mark_alert_clip_cold_replicated`]. Mirrors
/// [`crate::ClipColdMark`] for motion clips.
#[derive(Debug, Clone)]
pub struct AlertClipColdMark {
    pub cold_handle: String,
    pub cold_path: String,
    pub cold_uploaded_at: DateTime<Utc>,
}

impl Store {
    /// Every `alert_clips.path` that may currently have a file at it,
    /// for the orphan-file scanner. Alert clips share the motion
    /// recorder's `clips_dir` root by design (`alert_clip_rel_path` is
    /// relative to it), so the scanner walks them and must be told they
    /// are spoken for.
    ///
    /// `building` and `ready` only, and the exclusions are not
    /// symmetric with each other:
    ///
    /// * `evicted` — the evictor unlinked the file before marking the
    ///   row, so there is nothing to spare.
    /// * `failed` — the final path **never existed**. Every
    ///   `mark_alert_clip_failed` call site is reached because the
    ///   rename did not happen or the encode died with its partial
    ///   already removed. Nothing deletes `alert_clips` rows, so
    ///   including them would make the scanner's `missing` counter
    ///   report every historical failure on every sweep, forever.
    ///
    /// `building` must stay: the file sits at the final path while the
    /// sha256 is hashed, before the row flips to `ready`.
    /// Returns `(id, path, state)` because the scanner needs two different
    /// sets from it: everything here is spared from deletion, but only
    /// `ready` is expected to have a file. A `building` row's final path
    /// legitimately does not exist yet — the encoder is still writing
    /// the partial — so counting it as "missing" would warn on every
    /// in-flight clip. The id lets it evict a `ready` row whose file is
    /// gone (#343).
    pub async fn known_alert_clip_paths(
        &self,
    ) -> Result<Vec<(AlertClipId, String, String)>, StoreError> {
        let rows = sqlx::query(
            "SELECT id, path, state FROM active_alert_clips WHERE state IN ('building', 'ready')",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    r.get::<i64, _>(0),
                    r.get::<String, _>(1),
                    r.get::<String, _>(2),
                )
            })
            .collect())
    }

    /// Insert a fresh `building` alert clip and return its id. The
    /// builder later stamps it ready (or failed); alert events fired
    /// in the same motion burst link to this id via
    /// [`Self::link_event_alert_clip`].
    pub async fn insert_alert_clip(&self, new: &NewAlertClip) -> Result<AlertClipId, StoreError> {
        let row = sqlx::query(
            "INSERT INTO alert_clips (camera_id, started_at, path, state)
             VALUES (?, ?, ?, 'building')
             RETURNING id",
        )
        .bind(new.camera_id)
        .bind(new.started_at.to_rfc3339())
        .bind(&new.path)
        .fetch_one(&self.pool)
        .await?;
        Ok(row.get::<i64, _>(0))
    }

    /// Stamp a built alert clip `ready`: record its final duration /
    /// size, `sha256`, and `ready_at = now`. Only transitions a
    /// `building` row, so a late/duplicate call after eviction is a
    /// no-op error rather than resurrecting a reclaimed clip. `sha256`
    /// is `None` when hashing the finalized MP4 failed — the clip still
    /// serves local sinks, but the cold replicator skips NULL-sha256
    /// rows (the cloud `clip_replicated` envelope requires `sha256_hex`).
    /// SPEC-090 — generation is counted in the same transaction; the
    /// one-way `building -> ready` transition makes it count once.
    pub async fn mark_alert_clip_ready(
        &self,
        id: AlertClipId,
        duration_ms: i64,
        size_bytes: i64,
        sha256: Option<&str>,
    ) -> Result<(), StoreError> {
        let now = Utc::now();
        let mut tx = self.pool.begin().await?;
        let camera_id: CameraId = sqlx::query_scalar(
            "UPDATE alert_clips
                SET state = 'ready', duration_ms = ?, size_bytes = ?, sha256 = ?, ready_at = ?
              WHERE id = ? AND state = 'building'
              RETURNING camera_id",
        )
        .bind(duration_ms)
        .bind(size_bytes)
        .bind(sha256)
        .bind(now.to_rfc3339())
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            StoreError::NotFound(format!("alert_clip id={id} not in 'building' state"))
        })?;
        let generated = DeliveryCounters::generated(size_bytes, duration_ms);
        add_to_bucket(
            self,
            &mut tx,
            camera_id,
            RecordingSource::Alert,
            now,
            &generated,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// `(id, path)` of every row still `building`. At engine start these
    /// belong to a previous process, whose build died with it.
    pub async fn building_alert_clips(&self) -> Result<Vec<(AlertClipId, String)>, StoreError> {
        let rows = sqlx::query("SELECT id, path FROM active_alert_clips WHERE state = 'building'")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get::<i64, _>(0), r.get::<String, _>(1)))
            .collect())
    }

    /// Mark a `building` alert clip `failed` (build/encode error). The
    /// dispatcher then delivers the alarm clip-less once the build
    /// timeout elapses.
    pub async fn mark_alert_clip_failed(&self, id: AlertClipId) -> Result<(), StoreError> {
        sqlx::query("UPDATE alert_clips SET state = 'failed' WHERE id = ? AND state = 'building'")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Mark a `ready` alert clip `evicted` after its hot file has been
    /// reclaimed. Keeps the row (audit trail: this alert HAD a clip)
    /// but flips state so the dispatcher never re-attaches it.
    ///
    /// SPEC-090 — every alert evictor (the delivered/grace sweep and the
    /// missing-file scan) ends here, so an undelivered clip at or after
    /// the enrollment floor is counted as evicted before upload, once.
    /// The time is kept in `acct_evicted_at` so a PUT that already read
    /// the file and completes later can take the loss back.
    pub async fn mark_alert_clip_evicted(&self, id: AlertClipId) -> Result<(), StoreError> {
        let floor = self.eviction_floor().await;
        let now = Utc::now();
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(&format!(
            "UPDATE alert_clips SET state = 'evicted',
                    acct_evicted_at = CASE WHEN cold_uploaded_at IS NULL AND {} THEN ?3 END
              WHERE id = ?1 AND state = 'ready'
             RETURNING camera_id, size_bytes, acct_evicted_at IS NOT NULL AS lost",
            ALERT_GATES.after_floor
        ))
        .bind(id)
        .bind(floor)
        .bind(now.to_rfc3339_opts(SecondsFormat::Millis, true))
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(r) = row.filter(|r| r.get::<bool, _>(2)) {
            let evicted = DeliveryCounters::evicted(r.get(1));
            add_to_bucket(
                self,
                &mut tx,
                r.get(0),
                RecordingSource::Alert,
                now,
                &evicted,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Stamp the cold pointer after a successful cold-replication PUT
    /// (M-Alert-Clip cloud delivery). Records where the clip landed so
    /// the P6 evictor can reclaim the hot file. Mirrors
    /// [`Store::mark_cold_replicated`] for motion clips, including its
    /// SPEC-090 count-once delivery accounting.
    pub async fn mark_alert_clip_cold_replicated(
        &self,
        id: AlertClipId,
        mark: &AlertClipColdMark,
    ) -> Result<(), StoreError> {
        self.mark_alert_clip_cold_uploaded(id, mark, None).await
    }

    /// [`Store::mark_alert_clip_cold_replicated`] after a transfer of
    /// `payload_bytes`, counted as delivered like
    /// [`Store::mark_cold_uploaded`]. `None` counts the stored size. A
    /// clip evicted, or whose camera was deleted, while this transfer was
    /// in flight is counted delivered once and its loss taken back.
    pub async fn mark_alert_clip_cold_uploaded(
        &self,
        id: AlertClipId,
        mark: &AlertClipColdMark,
        payload_bytes: Option<i64>,
    ) -> Result<(), StoreError> {
        let _gate = self.delivery.snapshot_gate.read().await;
        let mut tx = self.pool.begin().await?;
        let updated: Option<Option<String>> = sqlx::query_scalar(
            "UPDATE alert_clips
                SET cold_handle = ?, cold_path = ?, cold_uploaded_at = ?
              WHERE id = ?
              RETURNING acct_evicted_at",
        )
        .bind(&mark.cold_handle)
        .bind(&mark.cold_path)
        .bind(mark.cold_uploaded_at.to_rfc3339())
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let (counted, evicted_at) = match updated {
            Some(evicted_at) => {
                let counted = sqlx::query(
                    "UPDATE alert_clips SET acct_delivered = 1, acct_evicted_at = NULL
                      WHERE id = ? AND acct_delivered = 0
                      RETURNING camera_id, size_bytes",
                )
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?;
                (counted, evicted_at)
            }
            // Its camera was deleted mid-transfer: the loss was kept apart.
            None => {
                let lost = sqlx::query(
                    "DELETE FROM alert_clip_evictions WHERE clip_id = ?
                     RETURNING camera_id, size_bytes, evicted_at",
                )
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| StoreError::NotFound(format!("alert_clip id={id}")))?;
                let at = lost.get(2);
                (Some(lost), Some(at))
            }
        };
        if let Some(r) = counted {
            if let Some(at) = evicted_at {
                take_back_loss(&mut tx, r.get(0), RecordingSource::Alert, &at, r.get(1)).await?;
            }
            let delivered = DeliveryCounters::delivered(payload_bytes.unwrap_or_else(|| r.get(1)));
            add_to_bucket(
                self,
                &mut tx,
                r.get(0),
                RecordingSource::Alert,
                mark.cold_uploaded_at,
                &delivered,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// #759 — alert-clip twin of [`Store::stamp_clip_announce`]: record
    /// the blob URL and the `meta.id` of the `clip_replicated` about to
    /// be sent, before sending it, under the enrolled `core_id`.
    ///
    /// Does NOT advance `cloud_announce_attempts` / `cloud_announce_next_at`
    /// — a send that then fails must not burn an attempt or push the
    /// backoff out. Call [`Self::record_alert_clip_announce_sent`] once
    /// `send_announce` returns `Ok`.
    pub async fn stamp_alert_clip_announce(
        &self,
        id: AlertClipId,
        blob_url: &str,
        announce_id: &str,
    ) -> Result<(), StoreError> {
        let res = sqlx::query(
            "UPDATE alert_clips
                SET cloud_blob_url = ?, cloud_announce_id = ?,
                    cloud_announce_core_id = (SELECT core_id FROM cloud_enrollment WHERE id = 1)
              WHERE id = ?",
        )
        .bind(blob_url)
        .bind(announce_id)
        .bind(id)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("alert_clip id={id}")));
        }
        Ok(())
    }

    /// #759 — alert-clip twin of [`Store::record_clip_announce_sent`]:
    /// counts a successful send and holds the clip back until
    /// `next_at`. Call only after `send_announce` returns `Ok`; see
    /// [`Self::stamp_alert_clip_announce`].
    pub async fn record_alert_clip_announce_sent(
        &self,
        id: AlertClipId,
        next_at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        let res = sqlx::query(
            "UPDATE alert_clips
                SET cloud_announce_attempts = cloud_announce_attempts + 1,
                    cloud_announce_next_at = ?
              WHERE id = ?",
        )
        .bind(next_at.to_rfc3339())
        .bind(id)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("alert_clip id={id}")));
        }
        Ok(())
    }

    /// #759 — alert-clip twin of [`Store::clips_pending_cloud_announce`]:
    /// cold-uploaded alert clips the cloud has not acked yet whose
    /// backoff has elapsed at `now`, each paired with its blob URL and
    /// send count, earliest next attempt first — current enrollment's
    /// `core_id` only, started at or after `floor`.
    pub async fn alert_clips_pending_cloud_announce(
        &self,
        limit: i64,
        now: DateTime<Utc>,
        floor: Option<DateTime<Utc>>,
    ) -> Result<Vec<(AlertClipRow, String, i64)>, StoreError> {
        let floor_str = floor.map(|f| f.to_rfc3339());
        let rows = sqlx::query(&format!(
            "SELECT {ALERT_CLIP_COLUMNS}, cloud_blob_url, cloud_announce_attempts FROM active_alert_clips
              WHERE cloud_blob_url IS NOT NULL
                AND cloud_announced_at IS NULL
                AND cold_uploaded_at IS NOT NULL
                AND cloud_announce_core_id = (SELECT core_id FROM cloud_enrollment WHERE id = 1)
                AND (? IS NULL OR started_at >= ?)
                AND (cloud_announce_next_at IS NULL OR cloud_announce_next_at <= ?)
              ORDER BY cloud_announce_next_at ASC
              LIMIT ?"
        ))
        .bind(&floor_str)
        .bind(&floor_str)
        .bind(now.to_rfc3339())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let url = row.get::<String, _>("cloud_blob_url");
                let attempts = row.get::<i64, _>("cloud_announce_attempts");
                alert_clip_row_from_row(row).map(|clip| (clip, url, attempts))
            })
            .collect()
    }

    /// Record a failed cold-upload attempt (increment `cold_attempts`,
    /// stamp the error + attempt time). The `cold_last_attempt_at`
    /// gate in [`Self::alert_clips_pending_cold_upload`] then holds the
    /// clip out of the working set for `retry_after`, so a persistently
    /// unreachable backend is retried at a bounded cadence rather than
    /// every replicator tick. Unlike motion clips there is no
    /// quarantine flag: the evictor's grace window is the ultimate
    /// backstop that removes a stuck alert clip from the hot tier.
    /// SPEC-090 — the failure is counted in the same transaction.
    pub async fn record_alert_clip_cold_failure(
        &self,
        id: AlertClipId,
        now: DateTime<Utc>,
        error: &str,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        let camera_id: CameraId = sqlx::query_scalar(
            "UPDATE alert_clips
                SET cold_attempts = cold_attempts + 1,
                    cold_last_attempt_at = ?,
                    cold_last_error = ?
              WHERE id = ?
              RETURNING camera_id",
        )
        .bind(now.to_rfc3339())
        .bind(error)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StoreError::NotFound(format!("alert_clip id={id}")))?;
        let failed = DeliveryCounters {
            failure_count: 1,
            ..DeliveryCounters::default()
        };
        add_to_bucket(
            self,
            &mut tx,
            camera_id,
            RecordingSource::Alert,
            now,
            &failed,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Alert clips eligible for cold replication: `ready`, hashed, not
    /// yet cold, and past the per-clip retry gate. `floor` mirrors the
    /// motion-clip enrollment floor (pre-enrollment clips stay
    /// local-only). `retry_cutoff` is `now - retry_after`: a clip whose
    /// last attempt is newer than this is held back so a failing
    /// backend isn't hammered every tick. Oldest-first, bounded by
    /// `limit`.
    pub async fn alert_clips_pending_cold_upload(
        &self,
        limit: i64,
        floor: Option<DateTime<Utc>>,
        retry_cutoff: DateTime<Utc>,
    ) -> Result<Vec<AlertClipRow>, StoreError> {
        // Built from the same gates as the SPEC-090 alert queue partitions.
        let rows = sqlx::query(&format!(
            "SELECT {ALERT_CLIP_COLUMNS} FROM active_alert_clips
              WHERE {}
              ORDER BY ready_at ASC
              LIMIT ?3",
            ALERT_GATES.ready_where()
        ))
        .bind(retry_cutoff.to_rfc3339())
        .bind(floor.map(|f| f.to_rfc3339()))
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(alert_clip_row_from_row).collect()
    }

    /// Fetch one alert clip by id.
    pub async fn get_alert_clip(
        &self,
        id: AlertClipId,
    ) -> Result<Option<AlertClipRow>, StoreError> {
        let row = sqlx::query(&format!(
            "SELECT {ALERT_CLIP_COLUMNS} FROM active_alert_clips WHERE id = ?"
        ))
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(alert_clip_row_from_row).transpose()
    }

    /// Resolve the alert clip linked to an event, if any. The sink
    /// dispatcher calls this for `wants_clip()` sinks instead of the
    /// motion-clip lookup: an alert clip is ready within ~`post_secs`,
    /// not after the up-to-5-minute motion clip closes. Returns `None`
    /// when the event has no linked alert clip (feature disabled, or
    /// the row was hard-deleted).
    pub async fn get_event_alert_clip(
        &self,
        event_id: &str,
    ) -> Result<Option<AlertClipRow>, StoreError> {
        let row = sqlx::query(&format!(
            "SELECT {} FROM active_alert_clips ac
               JOIN active_events e ON e.alert_clip_id = ac.id
              WHERE e.event_id = ?",
            ALERT_CLIP_COLUMNS
                .split(", ")
                .map(|c| format!("ac.{c}"))
                .collect::<Vec<_>>()
                .join(", ")
        ))
        .bind(event_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(alert_clip_row_from_row).transpose()
    }

    /// Link an alert event to its burst alert clip
    /// (`events.alert_clip_id = ?`). Called for every event in a motion
    /// burst so they share one clip (burst coalescing).
    pub async fn link_event_alert_clip(
        &self,
        event_id: &str,
        alert_clip_id: AlertClipId,
    ) -> Result<(), StoreError> {
        let res = sqlx::query(
            "UPDATE events SET alert_clip_id = ?1 WHERE event_id = ?2
              AND camera_id = (SELECT camera_id FROM active_alert_clips WHERE id = ?1)",
        )
        .bind(alert_clip_id)
        .bind(event_id)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("event_id={event_id}")));
        }
        Ok(())
    }

    /// Count the non-terminal (`pending` / `failed`) outbox deliveries
    /// still outstanding across **every** event linked to this alert
    /// clip. Zero means all sinks for all sharing events reached a
    /// terminal outcome, so the hot file can be reclaimed (P6). A clip
    /// with no linked outbox rows at all also returns 0.
    pub async fn alert_clip_pending_deliveries(
        &self,
        alert_clip_id: AlertClipId,
    ) -> Result<i64, StoreError> {
        let row = sqlx::query(
            "SELECT COUNT(*) FROM alert_sink_outbox o
               JOIN active_events e ON e.event_id = o.event_id
              WHERE e.alert_clip_id = ?1 AND o.status IN ('pending', 'failed')
                AND EXISTS (SELECT 1 FROM active_alert_clips WHERE id = ?1)",
        )
        .bind(alert_clip_id)
        .fetch_one(&self.pool)
        .await?;
        Ok(row.get::<i64, _>(0))
    }

    /// Alert clips that are `ready` with no outstanding deliveries AND
    /// either already cold-replicated or past the cold grace window —
    /// the P6 evictor unlinks their hot files then calls
    /// [`Self::mark_alert_clip_evicted`]. Bounded by `limit` so one
    /// sweep stays cheap.
    ///
    /// `cold_grace_cutoff` is `now - cold_grace`: a clip that has not
    /// cold-replicated is held in the hot tier until this cutoff so an
    /// enrolled core has time to ship it to the cloud. Past the cutoff
    /// (un-enrolled, cold disabled, or a persistently-down backend) the
    /// hot file is reclaimed anyway — the local experience never
    /// depends on cloud reachability (fail-open).
    pub async fn alert_clips_evictable(
        &self,
        limit: i64,
        cold_grace_cutoff: DateTime<Utc>,
    ) -> Result<Vec<AlertClipRow>, StoreError> {
        let rows = sqlx::query(&format!(
            "SELECT {ALERT_CLIP_COLUMNS} FROM active_alert_clips ac
              WHERE ac.state = 'ready'
                AND (ac.cold_uploaded_at IS NOT NULL OR ac.ready_at <= ?)
                AND NOT EXISTS (
                    SELECT 1 FROM alert_sink_outbox o
                      JOIN active_events e ON e.event_id = o.event_id
                     WHERE e.alert_clip_id = ac.id
                       AND o.status IN ('pending', 'failed')
                )
              ORDER BY ac.ready_at ASC
              LIMIT ?"
        ))
        .bind(cold_grace_cutoff.to_rfc3339())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(alert_clip_row_from_row).collect()
    }
}
