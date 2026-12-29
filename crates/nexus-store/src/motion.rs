//! Motion timeline & clip recording.
//!
//! Two tables back this module:
//!
//! * `motion_clips` — one row per recorded clip. M2.2 introduced the
//!   *dual-pointer* shape: every row tracks an optional **hot**
//!   pointer (`hot_handle` + `hot_path`, where `hot_handle` always
//!   resolves to a local-disk-backed [`storage_backends`] entry like
//!   `'local'` or `'usb-vault'`) and an optional **cold** pointer
//!   (`cold_handle` + `cold_path` + `cold_uploaded_at`, populated by
//!   the cold-mirror replicator). The schema CHECK guarantees at
//!   least one of the two is non-NULL — a clip row never points at
//!   nothing.
//! * `motion_events` — many-rows-per-clip; the per-track lifecycle
//!   timeline (`born` / `updated` / `died`) keyed by `(camera_id,
//!   captured_at)`.
//!
//! All FKs to `motion_clips(id)` are `ON DELETE CASCADE` (see
//! `0002_motion_clips.sql` + `0003_events_clip_cascade.sql`), so
//! hard-eviction is a single `DELETE motion_clips WHERE id = ?`.
//! Hard-eviction is only legal for clips that were NEVER replicated
//! to cold (M2.2 invariant) — soft-eviction
//! ([`Store::clear_hot_pointer`]) is the right call when a cold copy
//! exists and we just need the bytes off hot disk.
//!
//! The FKs from `motion_clips.hot_handle` and `motion_clips.cold_handle`
//! to `storage_backends.handle` are `ON DELETE RESTRICT` — operators
//! cannot delete a backend while any clip still references it. The
//! application's [`Store::delete_storage_backend`] helper enforces the
//! same rule explicitly so the error surfaces as `DeleteBackendError`
//! instead of a raw `sqlx::Error`.

use chrono::{DateTime, SecondsFormat, Utc};
use nexus_types::{BBox, CameraId, TrackId};
use serde::{Deserialize, Serialize};
use sqlx::Row;

use crate::recording_delivery::{
    add_to_bucket, take_back_loss, DeliveryCounters, RecordingSource, MOTION_GATES, SELECTED_GATE,
};
use crate::{Store, StoreError};

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

pub type ClipId = i64;
pub type MotionEventId = i64;

/// Lifecycle event kind written into `motion_events.kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MotionEventKind {
    Born,
    Updated,
    Died,
}

impl MotionEventKind {
    pub fn as_str(self) -> &'static str {
        match self {
            MotionEventKind::Born => "born",
            MotionEventKind::Updated => "updated",
            MotionEventKind::Died => "died",
        }
    }

    pub fn parse(s: &str) -> Result<Self, StoreError> {
        match s {
            "born" => Ok(Self::Born),
            "updated" => Ok(Self::Updated),
            "died" => Ok(Self::Died),
            other => Err(StoreError::NotFound(format!("motion_event.kind={other}"))),
        }
    }
}

/// Args for opening a new `motion_clips` row.
///
/// The recorder is **unaware of cold storage**, so this struct only
/// carries the hot pointer. The cold-mirror replicator stamps the
/// cold pointer later via [`Store::mark_cold_replicated`].
#[derive(Debug, Clone)]
pub struct NewClip {
    pub camera_id: CameraId,
    pub started_at: DateTime<Utc>,
    /// Path relative to `RuntimeConfig.clips.clips_dir`. Required —
    /// every newly-opened clip is hot.
    pub hot_path: String,
    /// `storage_backends.handle` for the hot target. Defaults to
    /// `'local'` for the M2.1 single-disk recorder; multi-disk + USB
    /// recorders may pass `'usb-vault'` etc. once they exist.
    pub hot_handle: String,
    pub codec: String,
    pub container: String,
    /// Width (px) of the supervisor / analysis RGB frame at the
    /// moment the clip was opened. Stored on the row so the
    /// `/api/v1/clips/:id/tracks` overlay scales `motion_events`
    /// bboxes against the correct denominator even after the
    /// operator later changes the camera's detector size. Per the
    /// per-camera supervisor-frame work — see
    /// [`crate::supervisor_frame_for`] (in `nexus-pipeline`).
    pub frame_width: u32,
    /// Companion to [`Self::frame_width`].
    pub frame_height: u32,
}

/// Args for closing an in-progress `motion_clips` row.
#[derive(Debug, Clone)]
pub struct ClipClose {
    pub ended_at: DateTime<Utc>,
    pub duration_ms: i64,
    pub size_bytes: i64,
    /// Optional hot-pointer rename. M2.1 spec requires the on-disk
    /// filename to include `duration_ms` (e.g.
    /// `{start_unix_ms}_{duration_ms}.mp4`) which is only known at
    /// close time. The recorder renames the in-flight file then
    /// sets this so the DB pointer stays valid. `None` means "leave
    /// `hot_path` unchanged" (Stage A stub recorder when no rename
    /// is needed).
    pub hot_path: Option<String>,
    /// Streaming SHA-256 computed by the recorder over the final
    /// clip bytes. The cold replicator gates upload on this being
    /// `Some` — legacy/unhashed clips are skipped until an operator
    /// opts into a one-shot rehash sweep (Phase 2 work). `None`
    /// here leaves the column unchanged (stays NULL on a fresh row,
    /// keeps any prior value on re-close).
    pub sha256: Option<String>,
}

/// What [`Store::close_damaged_clip`] records with a damaged clip's close.
#[derive(Debug, Clone)]
pub struct ClipDamage {
    /// Samples the recorder's live pump never pushed into the muxer.
    pub dropped_samples: i64,
    /// Why the clip is quarantined from cold upload, when it is.
    pub quarantine: Option<String>,
}

/// Hydrated `motion_clips` row.
///
/// `hot_*` columns are non-NULL while a clip is readable from a hot
/// backend; soft-eviction clears them while leaving the row intact
/// (with `cold_*` pointing at the surviving copy). `cold_*` columns
/// are non-NULL once the cold replicator finishes uploading and stay
/// set forever (replicator never deletes; hard-eviction is forbidden
/// on cold-replicated clips).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClipRow {
    pub id: ClipId,
    pub camera_id: CameraId,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub duration_ms: i64,
    pub size_bytes: i64,
    pub codec: String,
    pub container: String,
    pub hot_handle: Option<String>,
    pub hot_path: Option<String>,
    pub cold_handle: Option<String>,
    pub cold_path: Option<String>,
    pub cold_uploaded_at: Option<DateTime<Utc>>,
    pub sha256: Option<String>,
    /// Phase 2 Step 2.1c — cold-replicator priority lane. `0`
    /// (default) keeps the existing FIFO behaviour; the cloud
    /// Expedite RPC handler bumps this to `1` so the clip jumps to
    /// the head of the next replicator tick.
    pub priority: i64,
    /// Supervisor (analysis) frame width — the coordinate space
    /// every `motion_events.bbox_*` value for this clip lives in.
    /// Stamped on `open_clip`; default 960 for legacy rows. See
    /// migration `0017_motion_clips_frame_size.sql`.
    pub frame_width: u32,
    /// Companion to [`Self::frame_width`].
    pub frame_height: u32,
    /// Cold-replicator backoff bookkeeping (migration 0023). Count of
    /// consecutive failed cold-upload attempts; drives the
    /// exponential backoff schedule and the quarantine threshold.
    pub cold_attempts: i64,
    /// Wall-clock of the most recent cold-upload attempt (RFC3339 in
    /// the DB), or `None` if never attempted.
    pub cold_last_attempt_at: Option<DateTime<Utc>>,
    /// Earliest time the clip is eligible for another cold-upload
    /// attempt. `None` means "eligible now" (no backoff pending);
    /// a future value gates the clip out of the pending working set
    /// until it elapses.
    pub cold_next_attempt_at: Option<DateTime<Utc>>,
    /// When true the clip is permanently excluded from the cold-upload
    /// queue because the clip itself is proven bad media: its on-disk
    /// size exceeded the cold-upload ceiling (corrupt byte-explosion
    /// guard) or the recorder found a damaged layout at close. Upload
    /// failures never set it; they only back off (BUG-395).
    pub cold_quarantined: bool,
    /// Last cold-upload error string (for the admin UI / diagnostics),
    /// or `None` if never failed.
    pub cold_last_error: Option<String>,
}

/// Args for [`Store::mark_cold_replicated`]. All three fields are
/// required because the schema CHECK enforces them as a unit.
#[derive(Debug, Clone)]
pub struct ClipColdMark {
    pub cold_handle: String,
    pub cold_path: String,
    pub cold_uploaded_at: DateTime<Utc>,
}

/// Hydrated `storage_backends` row.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageBackendRow {
    pub handle: String,
    pub kind: String,
    /// Opaque to the schema; each backend kind has its own settings
    /// shape (e.g. `{"root":"/mnt/lan-archive"}` for kind `'lan'`).
    pub config_json: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Hydrated singleton `storage_cold_replica` row. `backend_handle`
/// is `None` when cold replication is disabled.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColdReplicaRow {
    pub backend_handle: Option<String>,
    pub throttle_bps: i64,
    pub updated_at: DateTime<Utc>,
    /// SPEC-202 — which closed motion clips the replicator uploads.
    pub upload_selection: UploadSelection,
    /// Stamped each time `upload_selection` goes `rule_matches -> all`:
    /// a held clip that started before it never uploads on its own.
    pub upload_all_since: Option<DateTime<Utc>>,
}

/// SPEC-202 — `storage_cold_replica.upload_selection`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadSelection {
    /// Every closed motion clip (the default).
    All,
    /// Clips with an alert, the clip directly before and after each, and
    /// expedited clips; every other clip is held on the core.
    RuleMatches,
}

impl UploadSelection {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::RuleMatches => "rule_matches",
        }
    }
}

impl std::str::FromStr for UploadSelection {
    type Err = StoreError;

    fn from_str(s: &str) -> Result<Self, StoreError> {
        match s {
            "all" => Ok(Self::All),
            "rule_matches" => Ok(Self::RuleMatches),
            other => Err(StoreError::Decode(format!("upload_selection `{other}`"))),
        }
    }
}

/// Aggregate counts over `motion_clips` from the cold-mirror
/// perspective. Computed in a single SQL pass by
/// [`Store::cold_replica_stats`] so the API handler can render the
/// admin "replica" card + the storage tab "N clips cold-only"
/// subtitle without four round-trips.
///
/// Properties:
///
/// * `pending_count` — closed, hashed, hot-resident clips that
///   have not yet been uploaded to cold. The replicator drains
///   these on every tick; a persistent non-zero number with a
///   healthy backend is the signal to widen `BATCH_SIZE` or relax
///   the throttle.
/// * `replicated_count` — clips with a cold pointer set. Includes
///   both still-hot replicated clips and soft-evicted (cold-only)
///   clips. Strictly monotonic for a given cold backend (the
///   replicator never deletes from cold).
/// * `cold_only_count` — clips with `hot_path IS NULL AND
///   cold_handle IS NOT NULL`. These are the soft-evicted clips
///   served by the M2.2 Phase 4 cold-read cache. Drives the
///   storage tab subtitle and the playback latency expectation
///   (first request rehydrates from cold).
/// * `lifetime_uploaded_bytes` — `SUM(size_bytes)` over all
///   clips with a cold pointer. Lifetime-cumulative; matches the
///   bytes-on-cold-tier baseline because the replicator never
///   deletes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColdReplicaStats {
    pub pending_count: i64,
    pub replicated_count: i64,
    pub cold_only_count: i64,
    pub lifetime_uploaded_bytes: i64,
    /// SPEC-202 — closed, hashed, hot-resident, unquarantined clips the
    /// upload selection holds on the core; not in `pending_count`.
    pub held_count: i64,
    pub held_bytes: i64,
}

/// SPEC-203 — one camera's entry in the core's held-clip state report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldCameraState {
    pub camera_id: CameraId,
    /// Oldest closed motion clip whose upload the cloud has not
    /// acknowledged: the cloud prunes held rows older than this.
    pub oldest_local_started_at: Option<DateTime<Utc>>,
    pub oldest_held_started_at: Option<DateTime<Utc>>,
    pub held_count: i64,
    pub held_bytes: i64,
}

/// What [`Store::cascade_delete_clip_metadata`] deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeletedClip {
    pub camera_id: CameraId,
    pub size_bytes: i64,
    /// Queued and not selected for upload (SPEC-202): not counted a loss.
    pub held: bool,
}

/// A successful pressure claim is logical deletion; the durable worker drains
/// children and files before physical removal. Ownership extends through each step.
#[derive(Debug)]
pub enum PressureDelete {
    Deleted {
        deleted: DeletedClip,
        guard: tokio::sync::OwnedRwLockWriteGuard<()>,
    },
    Owned,
    Changed,
    SoftAvailable,
    /// Finish previously claimed work before destroying more unique footage.
    Pending,
}

/// Failure modes for [`Store::delete_storage_backend`]. The store
/// rejects deletion when removing the row would either violate the
/// `ON DELETE RESTRICT` FK on `motion_clips` or strand the
/// currently-active cold replica policy.
#[derive(Debug, thiserror::Error)]
pub enum DeleteBackendError {
    /// Backend is referenced by at least one `motion_clips` row
    /// (via `hot_handle` or `cold_handle`). The operator must
    /// migrate or evict those clips first.
    #[error("backend handle '{0}' is referenced by motion_clips and cannot be deleted")]
    InUse(String),
    /// Backend is the active cold replica. The operator must clear
    /// `storage_cold_replica` (point at NULL or another backend)
    /// first.
    #[error("backend handle '{0}' is the active cold replica; clear it first")]
    ActiveCold(String),
    /// The implicit `'local'` backend is owned by the engine and
    /// cannot be removed by an operator.
    #[error("backend handle '{0}' is the implicit local backend and cannot be deleted")]
    Local(String),
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Per-camera clip-occupancy snapshot for the storage health endpoint.
///
/// Returned by [`Store::per_camera_clip_stats`]. Cameras with zero
/// clips are NOT in the result; the API handler may zero-fill if it
/// wants a row per known camera.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerCameraClipStats {
    pub camera_id: CameraId,
    /// Number of `motion_clips` rows owned by this camera.
    pub clip_count: i64,
    /// `SUM(size_bytes)` across those rows. In-flight clips
    /// (size_bytes still 0) contribute 0 — eventually correct
    /// once `close_clip` stamps the finalised file size.
    pub bytes: i64,
    /// `MIN(started_at)` across those rows. Drives "retention
    /// horizon for camera X" in the UI.
    pub oldest_started_at: DateTime<Utc>,
}

/// Args for writing a single `motion_events` row.
#[derive(Debug, Clone)]
pub struct NewMotionEvent {
    pub camera_id: CameraId,
    pub clip_id: ClipId,
    pub track_id: TrackId,
    pub kind: MotionEventKind,
    pub captured_at: DateTime<Utc>,
    pub bbox: BBox,
    pub label: String,
    pub confidence: f32,
    /// Free-form annotator output (motion.speed_class, group.size, etc).
    pub attributes_json: String,
}

/// Hydrated `motion_events` row.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MotionEventRow {
    pub id: MotionEventId,
    pub camera_id: CameraId,
    pub clip_id: ClipId,
    pub track_id: TrackId,
    pub kind: MotionEventKind,
    pub captured_at: DateTime<Utc>,
    pub bbox: BBox,
    pub label: String,
    pub confidence: f32,
    pub attributes_json: String,
}

/// One time-bucket aggregation of motion activity for a camera.
/// Returned by [`Store::list_motion_histogram_for_camera`] and
/// surfaced to the UI as the per-hour Timeline grid bars.
///
/// Buckets are sparse — empty intervals are NOT included; the UI
/// fills zeros client-side. `bucket_start` is the inclusive lower
/// edge of the bucket, computed as `from + bucket_seconds * bucket`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MotionHistogramBucket {
    /// Zero-based bucket index counted from `from`. The UI uses
    /// this for grid layout without re-deriving timestamps.
    pub bucket: i64,
    /// Inclusive start time of this bucket
    /// (`from + bucket_seconds * bucket`).
    pub bucket_start: DateTime<Utc>,
    /// Number of `motion_events` rows whose `captured_at` falls in
    /// the bucket. Drives the bar height.
    pub event_count: i64,
    /// Number of distinct `clip_id` values referenced by those
    /// events. Drives the secondary clip-count badge on hover.
    pub clip_count: i64,
}

// ---------------------------------------------------------------------------
// Store impl block — one new method per repo operation.
// ---------------------------------------------------------------------------

impl Store {
    /// Insert a new clip row in the `recording` state. The new row is
    /// hot-only — the cold pointer columns are NULL and the
    /// schema-level CHECK is satisfied by `hot_handle IS NOT NULL`.
    /// `ended_at` / `duration_ms` / `size_bytes` / `sha256` are
    /// populated by [`Self::close_clip`] when the recorder finalises
    /// the file.
    pub async fn open_clip(&self, new: &NewClip) -> Result<ClipId, StoreError> {
        Self::insert_clip_on(&mut *self.pool.acquire().await?, new).await
    }

    /// Register recorder ownership before another connection can observe the row.
    pub async fn open_owned_clip(
        &self,
        new: &NewClip,
    ) -> Result<(ClipId, tokio::sync::OwnedRwLockReadGuard<()>), StoreError> {
        let mut tx = self.begin_tx().await?;
        let id = Self::insert_clip_on(&mut tx, new).await?;
        let ownership = self.clip_operation_lock(id).read_owned().await;
        self.register_owned_clip_path(id, new.hot_path.clone());
        tx.commit().await?;
        Ok((id, ownership))
    }

    async fn insert_clip_on(
        conn: &mut sqlx::SqliteConnection,
        new: &NewClip,
    ) -> Result<ClipId, StoreError> {
        let row = sqlx::query(
            "INSERT INTO motion_clips
                 (camera_id, started_at, codec, container, hot_handle, hot_path,
                  frame_width, frame_height)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)
             RETURNING id",
        )
        .bind(new.camera_id)
        .bind(new.started_at.to_rfc3339())
        .bind(&new.codec)
        .bind(&new.container)
        .bind(&new.hot_handle)
        .bind(&new.hot_path)
        .bind(new.frame_width as i64)
        .bind(new.frame_height as i64)
        .fetch_one(conn)
        .await?;
        Ok(row.get::<i64, _>(0))
    }

    /// [`Self::close_clip`] for a clip recorded with gaps or a damaged
    /// layout, flagging it degraded and applying `damage.quarantine` in
    /// the same transaction: the close makes the row eligible for cold
    /// upload, so it must never land without them (SPEC-088). Dropped
    /// samples on a drop-oldest broadcast ring are missing IDRs, i.e. the
    /// file stops being decodable somewhere after the pre-roll window.
    /// Kept off [`ClipClose`] deliberately: this is the exceptional
    /// path, and every healthy close should stay a single UPDATE.
    pub async fn close_damaged_clip(
        &self,
        clip_id: ClipId,
        close: &ClipClose,
        damage: &ClipDamage,
    ) -> Result<(), StoreError> {
        let mut tx = self.begin_tx().await?;
        sqlx::query(
            "UPDATE motion_clips
                SET dropped_samples = ?, degraded = 1
              WHERE id = ?",
        )
        .bind(damage.dropped_samples)
        .bind(clip_id)
        .execute(&mut *tx)
        .await?;
        if let Some(reason) = &damage.quarantine {
            sqlx::query(
                "UPDATE motion_clips
                    SET cold_quarantined = 1,
                        cold_last_attempt_at = ?,
                        cold_last_error = ?
                  WHERE id = ?",
            )
            .bind(Utc::now().to_rfc3339())
            .bind(reason)
            .bind(clip_id)
            .execute(&mut *tx)
            .await?;
        }
        self.close_clip_on(&mut tx, clip_id, close, Utc::now())
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Stamp the close metadata on an in-progress clip. Optionally
    /// updates `hot_path` too — set when the recorder renamed the
    /// file from its in-flight name to the final
    /// `{start_ms}_{dur_ms}.mp4` shape per M2.1 spec. `sha256`, when
    /// `Some`, stamps the streaming hash the recorder computed over
    /// the final clip bytes; the cold replicator gates upload on
    /// this being non-NULL.
    pub async fn close_clip(&self, clip_id: ClipId, close: &ClipClose) -> Result<(), StoreError> {
        self.close_clip_at(clip_id, close, Utc::now()).await
    }

    /// [`Self::close_clip`] with the finalization wall time explicit.
    /// SPEC-090 buckets ordinary generation at `finalized_at` (when the
    /// clip became an upload candidate), not at `close.ended_at` (the
    /// capture time of its last frame).
    pub async fn close_clip_at(
        &self,
        clip_id: ClipId,
        close: &ClipClose,
        finalized_at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        self.close_clip_on(&mut tx, clip_id, close, finalized_at)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Close stamp plus SPEC-090 generation accounting, inside the caller's transaction.
    async fn close_clip_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        clip_id: ClipId,
        close: &ClipClose,
        finalized_at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        // The four bind parameters are always the same prefix
        // (ended_at, duration_ms, size_bytes, clip_id) regardless of
        // which optional columns we patch — keep the dynamic
        // SET-list short and bind in order.
        let res = match (&close.hot_path, &close.sha256) {
            (Some(hot_path), Some(sha)) => {
                sqlx::query(
                    "UPDATE motion_clips
                        SET ended_at = ?, duration_ms = ?, size_bytes = ?,
                            hot_path = ?, sha256 = ?
                      WHERE id = ?",
                )
                .bind(close.ended_at.to_rfc3339())
                .bind(close.duration_ms)
                .bind(close.size_bytes)
                .bind(hot_path)
                .bind(sha)
                .bind(clip_id)
                .execute(&mut *conn)
                .await?
            }
            (Some(hot_path), None) => {
                sqlx::query(
                    "UPDATE motion_clips
                        SET ended_at = ?, duration_ms = ?, size_bytes = ?, hot_path = ?
                      WHERE id = ?",
                )
                .bind(close.ended_at.to_rfc3339())
                .bind(close.duration_ms)
                .bind(close.size_bytes)
                .bind(hot_path)
                .bind(clip_id)
                .execute(&mut *conn)
                .await?
            }
            (None, Some(sha)) => {
                sqlx::query(
                    "UPDATE motion_clips
                        SET ended_at = ?, duration_ms = ?, size_bytes = ?, sha256 = ?
                      WHERE id = ?",
                )
                .bind(close.ended_at.to_rfc3339())
                .bind(close.duration_ms)
                .bind(close.size_bytes)
                .bind(sha)
                .bind(clip_id)
                .execute(&mut *conn)
                .await?
            }
            (None, None) => {
                sqlx::query(
                    "UPDATE motion_clips
                        SET ended_at = ?, duration_ms = ?, size_bytes = ?
                      WHERE id = ?",
                )
                .bind(close.ended_at.to_rfc3339())
                .bind(close.duration_ms)
                .bind(close.size_bytes)
                .bind(clip_id)
                .execute(&mut *conn)
                .await?
            }
        };
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("motion_clip id={clip_id}")));
        }
        // SPEC-090 — count generation once, at the first finalization;
        // SPEC-202 — and its bytes as held when the selection holds it then.
        let counted = sqlx::query(&format!(
            "UPDATE motion_clips SET acct_generated = 1, acct_held = NOT {SELECTED_GATE}
              WHERE id = ? AND acct_generated = 0
              RETURNING camera_id, size_bytes, duration_ms, acct_held"
        ))
        .bind(clip_id)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some(r) = counted {
            let mut generated = DeliveryCounters::generated(r.get(1), r.get(2));
            if r.get::<bool, _>(3) {
                generated.held_bytes = generated.generated_bytes;
            }
            add_to_bucket(
                self,
                conn,
                r.get(0),
                RecordingSource::Ordinary,
                finalized_at,
                &generated,
            )
            .await?;
        }
        Ok(())
    }

    pub async fn get_clip(&self, clip_id: ClipId) -> Result<Option<ClipRow>, StoreError> {
        let row = sqlx::query(CLIP_SELECT_COLUMNS_WHERE_ID)
            .bind(clip_id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(clip_row_from_row).transpose()
    }

    /// Bounded startup-leftover scan, independent of uploaded footage availability.
    pub async fn abandoned_clip_candidates(
        &self,
        before: DateTime<Utc>,
        after_id: ClipId,
        limit: u32,
    ) -> Result<Vec<ClipRow>, StoreError> {
        let rows = sqlx::query(&format!(
            "{CLIP_SELECT_COLUMNS_BASE}
            WHERE id > ?1 AND id <= ?2 AND ended_at IS NULL AND started_at < ?3
              AND cold_handle IS NULL ORDER BY id LIMIT ?4"
        ))
        .bind(after_id)
        .bind(self.startup_clip_high_water)
        .bind(before.to_rfc3339())
        .bind(i64::from(limit.min(100)))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(clip_row_from_row).collect()
    }

    /// Claim and revalidate a crash leftover for bounded deletion. Keep the
    /// returned guard through media/stills removal; intentional camera deletion and
    /// recorder discard retain their separate semantics.
    pub async fn delete_abandoned_clip(
        &self,
        selected: &ClipRow,
        before: DateTime<Utc>,
    ) -> Result<Option<tokio::sync::OwnedRwLockWriteGuard<()>>, StoreError> {
        if selected.id > self.startup_clip_high_water {
            return Ok(None);
        }
        let Ok(guard) = self.clip_operation_lock(selected.id).try_write_owned() else {
            return Ok(None);
        };
        let floor = self.eviction_floor().await;
        let mut tx = self.begin_tx().await?;
        let eligible: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM active_motion_clips
            WHERE id = ?1 AND id <= ?2 AND ended_at IS NULL AND started_at < ?3
              AND cold_handle IS NULL AND hot_handle IS ?4 AND hot_path IS ?5)",
        )
        .bind(selected.id)
        .bind(self.startup_clip_high_water)
        .bind(before.to_rfc3339())
        .bind(&selected.hot_handle)
        .bind(&selected.hot_path)
        .fetch_one(&mut *tx)
        .await?;
        if !eligible {
            return Ok(None);
        }
        self.claim_clip_deletion_tx(
            &mut tx,
            selected.id,
            crate::ClipDeletionReason::Abandoned,
            floor,
        )
        .await?;
        tx.commit().await?;
        Ok(Some(guard))
    }

    /// Oldest (by `started_at`) finished or in-progress clip for a
    /// camera. M2.1 used this for round-robin oldest-first
    /// eviction. M2.2 splits the call into
    /// [`Self::find_soft_evict_candidate`] (cold-replicated, drop
    /// hot only) and [`Self::find_hard_evict_candidate`]
    /// (no-cold-yet, full cascade-delete) — but this method is kept
    /// for the legacy retention sweeper which doesn't care about
    /// the soft/hard distinction (it deletes everything past the
    /// retention horizon regardless of cold state).
    pub async fn oldest_clip_for_camera(
        &self,
        camera_id: CameraId,
    ) -> Result<Option<ClipRow>, StoreError> {
        let row = sqlx::query(&format!(
            "{CLIP_SELECT_COLUMNS_BASE}
              WHERE camera_id = ?
              ORDER BY started_at ASC
              LIMIT 1"
        ))
        .bind(camera_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(clip_row_from_row).transpose()
    }

    /// Distinct camera ids that currently own at least one clip. The
    /// eviction sampler iterates this set in `id` order so the round
    /// is deterministic across processes.
    pub async fn cameras_with_clips(&self) -> Result<Vec<CameraId>, StoreError> {
        let rows = sqlx::query(
            "SELECT DISTINCT camera_id FROM active_motion_clips AS motion_clips ORDER BY camera_id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|r| r.get::<i64, _>(0)).collect())
    }

    /// Per-camera clip occupancy snapshot. One row per camera that
    /// currently owns at least one clip. Drives the
    /// `per_camera[]` array of `GET /api/v1/storage/local`.
    pub async fn per_camera_clip_stats(&self) -> Result<Vec<PerCameraClipStats>, StoreError> {
        let rows = sqlx::query(
            "SELECT camera_id,
                    COUNT(*)                AS clip_count,
                    COALESCE(SUM(size_bytes), 0) AS bytes,
                    MIN(started_at)         AS oldest_started_at
               FROM active_motion_clips AS motion_clips
              GROUP BY camera_id
              ORDER BY camera_id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|r| {
                let oldest_raw: String = r.get("oldest_started_at");
                let oldest_started_at = DateTime::parse_from_rfc3339(&oldest_raw)
                    .map(|dt| dt.with_timezone(&Utc))
                    .unwrap_or_else(|_| Utc::now());
                Ok(PerCameraClipStats {
                    camera_id: r.get::<i64, _>("camera_id"),
                    clip_count: r.get::<i64, _>("clip_count"),
                    bytes: r.get::<i64, _>("bytes"),
                    oldest_started_at,
                })
            })
            .collect()
    }

    /// Every `motion_clips.hot_path` currently in the DB, for any hot
    /// backend. Used by the orphan-file scanner to compute "files on
    /// disk under `clips_dir` that have no matching row" by set
    /// difference. Soft-evicted clips (no hot pointer) are excluded —
    /// they have no file to spare.
    ///
    /// Deliberately NOT filtered to `hot_handle = 'local'`. That filter
    /// read as "the scanner only owns the local `clips_dir`
    /// filesystem", but a USB vault mounts *inside* `clips_dir`
    /// (`UsbResolver::lookup` returns a path relative to it, stamped
    /// `usb-<label>`), so its files are inside the swept tree while its
    /// rows were outside the known set — and the scanner deleted them.
    /// `hot_path` is relative to the base `clips_dir` for every backend,
    /// because `clip_rel_path` strips against the base rather than the
    /// effective directory, so one join resolves them all.
    pub async fn known_clip_paths(&self) -> Result<Vec<String>, StoreError> {
        let rows = sqlx::query(
            "SELECT hot_path FROM motion_clips
              WHERE hot_path IS NOT NULL AND (camera_id NOT IN deleted_cameras OR id IN pending_clip_deletions)",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|r| r.get::<String, _>(0)).collect())
    }

    /// Single-DELETE eviction. With the `ON DELETE CASCADE` FKs from
    /// `0002_motion_clips.sql` (motion_events) and
    /// `0003_events_clip_cascade.sql` (events.clip_id, flipped from
    /// SET NULL to CASCADE), this also removes every linked
    /// `motion_events` row AND every alert `events` row that
    /// referenced the clip — leaving no half-deleted half-state the
    /// M2.1 schema invariant exists to prevent.
    /// File unlink is the caller's responsibility (see
    /// `docs/M2_STORAGE.md` crash-safety section).
    ///
    /// **M2.2 invariant**: callers MUST NOT invoke this on a
    /// cold-replicated clip — that would orphan the cold copy. Use
    /// [`Self::clear_hot_pointer`] (soft-eviction) instead. The
    /// storage-safety eviction loop enforces the rule by picking a
    /// soft candidate before falling back to a hard one
    /// (cf. [`Self::find_soft_evict_candidate`] /
    /// [`Self::find_hard_evict_candidate`]).
    ///
    /// SPEC-090 — every evictor deletes through here, so a clip deleted
    /// while still in the upload queue (finalized, undelivered, not before
    /// the enrollment floor) is counted as evicted before upload in the
    /// same transaction, and that loss is recorded in
    /// `motion_clip_evictions` so a PUT that already read the clip can
    /// take it back (see [`Self::mark_cold_uploaded`]).
    pub async fn cascade_delete_clip_metadata(
        &self,
        clip_id: ClipId,
    ) -> Result<DeletedClip, StoreError> {
        let floor = self.eviction_floor().await;
        let now = Utc::now();
        // Read-then-write, so the write lock is taken up front (BUG-334).
        let mut tx = self.begin_tx().await?;
        let deleted = self
            .delete_clip_metadata_tx(&mut tx, clip_id, floor, now)
            .await?;
        tx.commit().await?;
        Ok(deleted)
    }

    async fn delete_clip_metadata_tx(
        &self,
        tx: &mut crate::SqliteTx<'_>,
        clip_id: ClipId,
        floor: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<DeletedClip, StoreError> {
        let deleted = self
            .account_clip_deletion_tx(tx, clip_id, floor, now)
            .await?;
        sqlx::query("DELETE FROM motion_clips WHERE id = ?")
            .bind(clip_id)
            .execute(&mut **tx)
            .await?;
        Ok(deleted)
    }

    pub(crate) async fn account_clip_deletion_tx(
        &self,
        tx: &mut crate::SqliteTx<'_>,
        clip_id: ClipId,
        floor: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<DeletedClip, StoreError> {
        // SPEC-202 — the gate is read before the DELETE: `events.clip_id`
        // cascades and `RETURNING` sees the row after it, so a gate read
        // there never sees the clip's own alert and calls a matched clip held.
        let row = sqlx::query(&format!(
            "SELECT camera_id, size_bytes, ({} AND {}) AS queued, {SELECTED_GATE} AS selected
               FROM active_motion_clips AS motion_clips WHERE id = ?1",
            MOTION_GATES.queue, MOTION_GATES.after_floor
        ))
        .bind(clip_id)
        .bind(floor)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| StoreError::NotFound(format!("motion_clip id={clip_id}")))?;
        let (queued, selected) = (row.get::<bool, _>(2), row.get::<bool, _>(3));
        if queued && selected {
            let evicted = DeliveryCounters::evicted(row.get(1));
            add_to_bucket(
                self,
                tx,
                row.get(0),
                RecordingSource::Ordinary,
                now,
                &evicted,
            )
            .await?;
            sqlx::query(
                "INSERT INTO motion_clip_evictions (clip_id, camera_id, size_bytes, evicted_at)
                 VALUES (?, ?, ?, ?)",
            )
            .bind(clip_id)
            .bind(row.get::<CameraId, _>(0))
            .bind(row.get::<i64, _>(1))
            .bind(now.to_rfc3339_opts(SecondsFormat::Millis, true))
            .execute(&mut **tx)
            .await?;
        }
        Ok(DeletedClip {
            camera_id: row.get(0),
            size_bytes: row.get(1),
            held: queued && !selected,
        })
    }

    /// Pressure-specific deletion. Unlike retention, upload completion must win.
    pub async fn pressure_delete_clip(
        &self,
        selected: &ClipRow,
        finished_before: DateTime<Utc>,
        hot_handles: &[String],
    ) -> Result<PressureDelete, StoreError> {
        let Ok(guard) = self.clip_operation_lock(selected.id).try_write_owned() else {
            return Ok(PressureDelete::Owned);
        };
        let floor = self.eviction_floor().await;
        let mut tx = self.begin_tx().await?;
        let eligible: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM active_motion_clips
              WHERE id = ?1 AND cold_handle IS NULL AND ended_at <= ?2
                AND hot_handle = ?3 AND hot_path = ?4
                AND hot_handle IN (SELECT value FROM json_each(?5)) AND cold_quarantined = ?6)",
        )
        .bind(selected.id)
        .bind(finished_before.to_rfc3339())
        .bind(&selected.hot_handle)
        .bind(&selected.hot_path)
        .bind(serde_json::to_string(hot_handles)?)
        .bind(selected.cold_quarantined)
        .fetch_one(&mut *tx)
        .await?;
        if !eligible {
            return Ok(PressureDelete::Changed);
        }
        let soft_available: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM active_motion_clips
              WHERE hot_handle IS NOT NULL AND cold_handle IS NOT NULL
                AND hot_handle IN (SELECT value FROM json_each(?1)))",
        )
        .bind(serde_json::to_string(hot_handles)?)
        .fetch_one(&mut *tx)
        .await?;
        if soft_available {
            return Ok(PressureDelete::SoftAvailable);
        }
        let pending: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM motion_clips WHERE id IN pending_clip_deletions
              AND hot_handle IN (SELECT value FROM json_each(?1)))",
        )
        .bind(serde_json::to_string(hot_handles)?)
        .fetch_one(&mut *tx)
        .await?;
        if pending {
            return Ok(PressureDelete::Pending);
        }
        let reason = if selected.cold_quarantined {
            crate::ClipDeletionReason::Quarantine
        } else {
            crate::ClipDeletionReason::Pressure
        };
        let deleted = self
            .claim_clip_deletion_tx(&mut tx, selected.id, reason, floor)
            .await?;
        tx.commit().await?;
        Ok(PressureDelete::Deleted { deleted, guard })
    }

    /// Clip rows older than the supplied cutoff, oldest-first. Used by
    /// the daily retention sweeper.
    pub async fn clips_older_than(
        &self,
        cutoff: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<ClipRow>, StoreError> {
        let rows = sqlx::query(&format!(
            "{CLIP_SELECT_COLUMNS_BASE}
              WHERE started_at < ?
              ORDER BY started_at ASC
              LIMIT ?"
        ))
        .bind(cutoff.to_rfc3339())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(clip_row_from_row).collect()
    }

    /// Insert a single motion-event row. The recorder owns the
    /// per-camera batching policy; this method writes one row per call
    /// so callers can pick their own transaction granularity.
    pub async fn insert_motion_event(
        &self,
        ev: &NewMotionEvent,
    ) -> Result<MotionEventId, StoreError> {
        let row = sqlx::query(
            "INSERT INTO motion_events
                 (camera_id, clip_id, track_id, kind, captured_at,
                  bbox_x1, bbox_y1, bbox_x2, bbox_y2,
                  label, confidence, attributes_json)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             RETURNING id",
        )
        .bind(ev.camera_id)
        .bind(ev.clip_id)
        .bind(ev.track_id as i64)
        .bind(ev.kind.as_str())
        .bind(ev.captured_at.to_rfc3339())
        .bind(ev.bbox.x1 as f64)
        .bind(ev.bbox.y1 as f64)
        .bind(ev.bbox.x2 as f64)
        .bind(ev.bbox.y2 as f64)
        .bind(&ev.label)
        .bind(ev.confidence as f64)
        .bind(&ev.attributes_json)
        .fetch_one(&self.pool)
        .await?;
        Ok(row.get::<i64, _>(0))
    }

    /// Per-camera timeline lookup. Powers the M2.1 API endpoint
    /// `GET /api/v1/cameras/:id/motion?from=&to=`.
    pub async fn list_motion_events_for_camera(
        &self,
        camera_id: CameraId,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<MotionEventRow>, StoreError> {
        let rows = sqlx::query(
            "SELECT id, camera_id, clip_id, track_id, kind, captured_at,
                    bbox_x1, bbox_y1, bbox_x2, bbox_y2,
                    label, confidence, attributes_json
               FROM active_motion_events
              WHERE camera_id = ? AND captured_at BETWEEN ? AND ?
              ORDER BY captured_at ASC
              LIMIT ?",
        )
        .bind(camera_id)
        .bind(from.to_rfc3339())
        .bind(to.to_rfc3339())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(motion_event_row_from_row).collect()
    }

    /// Triggering track ids for a given clip — i.e. the
    /// `events.track_id` values of every alert row that was
    /// stamped against this `clip_id` by the supervisor's
    /// `link_event_to_clip` call.
    ///
    /// Powers the "show only the alerting object" filter on the
    /// per-clip overlay: the UI keeps the full event lifecycle
    /// (born/updated/died) on every track but skips drawing
    /// anything whose `track_id` isn't in this set. Empty result
    /// means the clip exists with no linked alerts (motion-only
    /// recording, or all alert rows have NULL track_id) — the UI
    /// then draws no overlay.
    ///
    /// Rows with `track_id IS NULL` are filtered out; result is
    /// de-duplicated since a single track can trigger multiple
    /// alerts (different rules) on the same clip.
    pub async fn list_event_track_ids_for_clip(
        &self,
        clip_id: ClipId,
    ) -> Result<Vec<i64>, StoreError> {
        let rows = sqlx::query(
            "SELECT DISTINCT track_id
               FROM active_events
              WHERE clip_id = ?1 AND track_id IS NOT NULL
                AND EXISTS (SELECT 1 FROM active_motion_clips WHERE id = ?1)",
        )
        .bind(clip_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| r.get::<i64, _>("track_id"))
            .collect())
    }

    /// Single-clip lookup. Powers the per-clip overlay endpoint
    /// `GET /api/v1/clips/:id/tracks` — the UI player draws bboxes
    /// on a canvas synced to `<video>.currentTime`, and each event
    /// row carries the bbox + label + lifecycle kind needed to do
    /// that drawing without re-querying. Rows are ordered by
    /// `captured_at ASC` so the UI can walk forward in time as the
    /// video plays without re-sorting.
    pub async fn list_motion_events_for_clip(
        &self,
        clip_id: ClipId,
    ) -> Result<Vec<MotionEventRow>, StoreError> {
        let rows = sqlx::query(
            "SELECT id, camera_id, clip_id, track_id, kind, captured_at,
                    bbox_x1, bbox_y1, bbox_x2, bbox_y2,
                    label, confidence, attributes_json
               FROM active_motion_events
              WHERE clip_id = ?
              ORDER BY captured_at ASC",
        )
        .bind(clip_id)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(motion_event_row_from_row).collect()
    }

    /// Cross-camera timeline lookup. Powers the rule-preview endpoint
    /// (`POST /v1/admin/rules/preview`) — operators need to see "what
    /// past detections would my new rule have matched", regardless of
    /// camera. The per-camera variant above can't satisfy that without
    /// O(N) round-trips; this one fans out a single SQL query against
    /// an optional `IN (…)` filter.
    ///
    /// `camera_ids = None` ⇒ all cameras. Order is most-recent-first
    /// (DESC) so the preview UI shows what the operator is most likely
    /// to recognise; the per-camera variant uses ASC because it's
    /// scrolling through a fixed window. Limit is a hard cap, not a
    /// pagination cursor — the UI shows "stopped at N; widen the
    /// window to see more" rather than implementing pagination here.
    pub async fn list_motion_events_across_cameras(
        &self,
        camera_ids: Option<&[CameraId]>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<MotionEventRow>, StoreError> {
        // sqlx doesn't bind a slice to `IN (?)`, so we either build
        // the placeholders inline or fall back to "no filter" when
        // the caller passes None. Building inline is safe here
        // because every value is a `CameraId` (i64) — never user
        // text — and we cap the list at 1000 to keep the SQL string
        // well under the default sqlite parser limit.
        let mut sql = String::from(
            "SELECT id, camera_id, clip_id, track_id, kind, captured_at,
                    bbox_x1, bbox_y1, bbox_x2, bbox_y2,
                    label, confidence, attributes_json
               FROM active_motion_events
              WHERE captured_at BETWEEN ? AND ?",
        );
        if let Some(ids) = camera_ids {
            if !ids.is_empty() {
                let truncated = if ids.len() > 1000 { &ids[..1000] } else { ids };
                sql.push_str(" AND camera_id IN (");
                for (i, id) in truncated.iter().enumerate() {
                    if i > 0 {
                        sql.push(',');
                    }
                    // i64 literal — no quoting / escaping needed.
                    sql.push_str(&id.to_string());
                }
                sql.push(')');
            }
        }
        sql.push_str(" ORDER BY captured_at DESC LIMIT ?");

        let rows = sqlx::query(&sql)
            .bind(from.to_rfc3339())
            .bind(to.to_rfc3339())
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(motion_event_row_from_row).collect()
    }

    /// Bucketed motion-event counts for the per-camera Timeline UI
    /// (M2.1 Stage B B7). Powers
    /// `GET /api/v1/cameras/:id/motion/histogram`.
    ///
    /// Returns sparse buckets — only intervals containing events are
    /// included. The bucket index is computed against `from` so the
    /// UI can position bars deterministically without re-parsing
    /// timestamps. `bucket_seconds` must be > 0 (caller validates).
    pub async fn list_motion_histogram_for_camera(
        &self,
        camera_id: CameraId,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        bucket_seconds: i64,
    ) -> Result<Vec<MotionHistogramBucket>, StoreError> {
        debug_assert!(bucket_seconds > 0);
        let from_unix = from.timestamp();
        let rows = sqlx::query(
            "SELECT
                 CAST((strftime('%s', captured_at) - ?) / ? AS INTEGER) AS bucket,
                 COUNT(*) AS event_count,
                 COUNT(DISTINCT clip_id) AS clip_count
               FROM active_motion_events
              WHERE camera_id = ? AND captured_at BETWEEN ? AND ?
              GROUP BY bucket
              ORDER BY bucket ASC",
        )
        .bind(from_unix)
        .bind(bucket_seconds)
        .bind(camera_id)
        .bind(from.to_rfc3339())
        .bind(to.to_rfc3339())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let bucket: i64 = row.get("bucket");
                let event_count: i64 = row.get("event_count");
                let clip_count: i64 = row.get("clip_count");
                let bucket_start = from + chrono::Duration::seconds(bucket * bucket_seconds);
                Ok(MotionHistogramBucket {
                    bucket,
                    bucket_start,
                    event_count,
                    clip_count,
                })
            })
            .collect()
    }

    /// Stamp `events.clip_id` for an alert. Called by the supervisor in
    /// the same per-frame transaction as `record_event` once the
    /// recorder hands back the open clip handle for the camera.
    pub async fn link_event_to_clip(
        &self,
        event_id: &str,
        clip_id: ClipId,
    ) -> Result<(), StoreError> {
        let res = sqlx::query(
            "UPDATE events SET clip_id = ?1 WHERE event_id = ?2
              AND camera_id = (SELECT camera_id FROM active_motion_clips WHERE id = ?1)",
        )
        .bind(clip_id)
        .bind(event_id)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("event_id={event_id}")));
        }
        Ok(())
    }

    /// Read back the clip_id stamped on an event row. Returns
    /// `Ok(None)` if the row exists but has no clip cross-reference,
    /// and `Err(NotFound)` if the row itself is missing. Used by the
    /// alert detail UI to deep-link into the surrounding clip and by
    /// the supervisor's end-to-end test to verify the link wired up.
    pub async fn get_event_clip_id(&self, event_id: &str) -> Result<Option<ClipId>, StoreError> {
        let row = sqlx::query(
            "SELECT c.id FROM active_events e
               LEFT JOIN active_motion_clips c ON c.id = e.clip_id
              WHERE e.event_id = ?",
        )
        .bind(event_id)
        .fetch_optional(&self.pool)
        .await?;
        match row {
            None => Err(StoreError::NotFound(format!("event_id={event_id}"))),
            Some(r) => Ok(r.try_get::<Option<i64>, _>(0).ok().flatten()),
        }
    }

    // -----------------------------------------------------------------
    // M2.2 cold-mirror helpers.
    // -----------------------------------------------------------------

    /// Closed clips that are NOT yet replicated to cold and have a
    /// non-NULL `sha256` (the replicator gates upload on the hash).
    /// Highest `priority` first, then oldest-first within the same
    /// priority so backlogs drain in stream order. Phase 2 Step 2.1c
    /// added the priority lane so the cloud-side Expedite RPC can
    /// jump a single clip to the head of the queue without
    /// disrupting the rest of the backfill. The
    /// `idx_motion_clips_pending_cold` partial index makes the WHERE
    /// clause an O(log n) scan over just the pending subset; the
    /// `ORDER BY` is satisfied by an in-memory sort over that small
    /// result set (at `LIMIT 32` per tick, trivially fast).
    ///
    /// Migration 0023 added the backoff/quarantine gate: a clip that
    /// keeps failing is delayed by `cold_next_attempt_at` (skipped
    /// until that time elapses) and proven-bad media (oversize or a
    /// damaged layout) is `cold_quarantined` (skipped forever). Both keep one pathological clip from head-of-line-
    /// blocking the rest of the queue.
    ///
    /// `floor` is the Phase 2 · Step 2.9 enrollment eligibility floor
    /// (`attach_replay_after` ?? `enrolled_at`): when `Some`, clips
    /// whose `started_at` predates it are excluded here at *selection*
    /// time, not filtered out after the `LIMIT`. Filtering post-`LIMIT`
    /// let a large pre-enrollment backlog permanently occupy the
    /// oldest-first batch window and head-of-line-block every eligible
    /// post-enrollment clip — so a freshly-enrolled core replicated
    /// nothing. Pushing the predicate into SQL keeps pre-enrollment
    /// clips local-only (intended) while letting eligible clips flow.
    /// `None` (LAN/USB-only, pre-enrollment) applies no floor.
    pub async fn clips_pending_cold_upload(
        &self,
        limit: i64,
        floor: Option<chrono::DateTime<Utc>>,
    ) -> Result<Vec<ClipRow>, StoreError> {
        self.clips_pending_cold_upload_at(limit, floor, Utc::now())
            .await
    }

    /// [`Self::clips_pending_cold_upload`] with an explicit backoff clock.
    /// The WHERE is built from the same gates as the SPEC-090 queue
    /// partitions ([`Self::upload_queue_partitions`]), so their `ready`
    /// partition is exactly this selection at the same `now` and `floor`.
    pub async fn clips_pending_cold_upload_at(
        &self,
        limit: i64,
        floor: Option<chrono::DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<Vec<ClipRow>, StoreError> {
        // A NULL floor disables the floor gate; otherwise compare
        // against the RFC3339 rendering that matches how `started_at`
        // is stored, so string ordering equals chronological ordering.
        let rows = sqlx::query(&uploader_query())
            .bind(now.to_rfc3339())
            .bind(floor.map(|f| f.to_rfc3339()))
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(clip_row_from_row).collect()
    }

    /// Position (1-indexed) of `clip_id` in the cold-upload pending
    /// queue if it is still pending, or `None` if it has already
    /// been replicated, was never closed, or does not exist.
    /// Used by the Phase 2 Step 2.1c Expedite RPC handler to return
    /// the post-expedite queue depth to the cloud caller. The query
    /// shape mirrors [`Self::clips_pending_cold_upload`] one-for-one
    /// (same WHERE + ORDER BY) so the position is computed against
    /// the same view the replicator will see on its next tick.
    pub async fn pending_cold_upload_position(
        &self,
        clip_id: ClipId,
    ) -> Result<Option<u32>, StoreError> {
        let rows = sqlx::query(&format!(
            "SELECT id FROM active_motion_clips AS motion_clips
              WHERE cold_handle IS NULL
                AND ended_at IS NOT NULL
                AND sha256 IS NOT NULL
                AND hot_handle IS NOT NULL
                AND hot_path IS NOT NULL
                AND cold_quarantined = 0
                AND {SELECTED_GATE}
              ORDER BY priority DESC, ended_at ASC"
        ))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .position(|r| r.get::<i64, _>(0) == clip_id)
            .map(|i| (i + 1) as u32))
    }

    /// Phase 2 Step 2.1c — bump the cold-replicator priority on a
    /// single clip. Idempotent: the partial UPDATE only writes when
    /// the row exists AND the new `priority` is strictly greater
    /// than the current one, so repeated expedites from the cloud
    /// don't generate spurious writes. Returns `Ok(false)` if the
    /// clip id does not exist OR the current priority is already
    /// at least `new_priority` (caller can treat both as no-op).
    pub async fn bump_clip_priority(
        &self,
        clip_id: ClipId,
        new_priority: i64,
    ) -> Result<bool, StoreError> {
        let res = sqlx::query(
            "UPDATE motion_clips
                SET priority = ?
              WHERE id = ?
                AND priority < ?",
        )
        .bind(new_priority)
        .bind(clip_id)
        .bind(new_priority)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    /// Phase 8.3 — expedite the most relevant clip for a camera when a
    /// candidate (verification) alert fires, so the cloud behaviour-
    /// verifier gets its evidence with minimal latency. Picks the
    /// newest clip on `camera_id` that is still pending cold upload
    /// (closed, hashed, not yet replicated, not quarantined) and bumps
    /// it to `new_priority` via the same idempotent rule as
    /// [`Self::bump_clip_priority`]. Returns the bumped clip id when a
    /// row was promoted, or `None` when no eligible clip exists or it
    /// already had >= `new_priority`. The selection mirrors
    /// `clips_pending_cold_upload` so it lines up with what the
    /// replicator drains next.
    pub async fn bump_latest_pending_clip_for_camera(
        &self,
        camera_id: CameraId,
        new_priority: i64,
    ) -> Result<Option<ClipId>, StoreError> {
        let Some(row) = sqlx::query(&format!(
            "SELECT id FROM active_motion_clips AS motion_clips
              WHERE camera_id = ?
                AND cold_handle IS NULL
                AND ended_at IS NOT NULL
                AND sha256 IS NOT NULL
                AND hot_handle IS NOT NULL
                AND hot_path IS NOT NULL
                AND cold_quarantined = 0
                AND {SELECTED_GATE}
              ORDER BY ended_at DESC
              LIMIT 1"
        ))
        .bind(camera_id)
        .fetch_optional(&self.pool)
        .await?
        else {
            return Ok(None);
        };
        let clip_id = row.get::<i64, _>(0);
        if self.bump_clip_priority(clip_id, new_priority).await? {
            Ok(Some(clip_id))
        } else {
            Ok(None)
        }
    }

    /// Aggregate cold-mirror counters for the storage admin UI. See
    /// [`ColdReplicaStats`] for field semantics. Single SUM/COUNT
    /// pass with conditional-aggregate filters so it stays O(n) over
    /// the table (no per-bucket subqueries).
    pub async fn cold_replica_stats(
        &self,
        floor: Option<DateTime<Utc>>,
    ) -> Result<ColdReplicaStats, StoreError> {
        // `pending_count` and `held_*` are the same unselected-or-selected
        // split; SPEC-249: only `held_*` take the floor, as the held report does.
        let row = sqlx::query(&format!(
            "WITH c AS (
                SELECT *,
                       (cold_handle IS NULL
                        AND ended_at IS NOT NULL
                        AND sha256 IS NOT NULL
                        AND hot_handle IS NOT NULL
                        AND hot_path IS NOT NULL
                        AND cold_quarantined = 0) AS queued,
                       ({HELD_WHERE}) AS held_queued,
                       {SELECTED_GATE} AS selected
                  FROM active_motion_clips AS motion_clips
             )
             SELECT
                COUNT(*) FILTER (WHERE queued AND selected)            AS pending_count,
                COUNT(*) FILTER (WHERE held_queued AND NOT selected)   AS held_count,
                COALESCE(
                    SUM(size_bytes) FILTER (WHERE held_queued AND NOT selected),
                    0
                )                                                      AS held_bytes,
                COUNT(*) FILTER (WHERE cold_handle IS NOT NULL)   AS replicated_count,
                COUNT(*) FILTER (
                    WHERE cold_handle IS NOT NULL
                      AND hot_path IS NULL
                )                                                 AS cold_only_count,
                COALESCE(
                    SUM(size_bytes) FILTER (WHERE cold_handle IS NOT NULL),
                    0
                )                                                 AS lifetime_uploaded_bytes
              FROM c"
        ))
        .bind(floor.map(|f| f.to_rfc3339()))
        .fetch_one(&self.pool)
        .await?;
        Ok(ColdReplicaStats {
            pending_count: row.get::<i64, _>("pending_count"),
            replicated_count: row.get::<i64, _>("replicated_count"),
            cold_only_count: row.get::<i64, _>("cold_only_count"),
            lifetime_uploaded_bytes: row.get::<i64, _>("lifetime_uploaded_bytes"),
            held_count: row.get::<i64, _>("held_count"),
            held_bytes: row.get::<i64, _>("held_bytes"),
        })
    }

    /// Stamp the cold pointer on a clip after the replicator finishes
    /// uploading. The three column updates land in a single UPDATE so
    /// the schema-level CHECK
    /// `cold_handle IS NULL OR (cold_path IS NOT NULL AND cold_uploaded_at IS NOT NULL)`
    /// can never see an intermediate inconsistent state.
    ///
    /// Idempotent for re-runs against the same `(clip_id, mark)` —
    /// last write wins. SPEC-090 — delivery is counted once, at the
    /// first mark, in the same transaction; a re-mark or an overwritten
    /// receipt changes the pointer only.
    pub async fn mark_cold_replicated(
        &self,
        clip_id: ClipId,
        mark: &ClipColdMark,
    ) -> Result<(), StoreError> {
        self.mark_cold_uploaded(clip_id, mark, None).await
    }

    /// [`Self::mark_cold_replicated`] after a transfer of `payload_bytes`:
    /// SPEC-090 counts those bytes as delivered, so a clip whose stored
    /// size is unknown is not delivered as 0. `None` counts the stored size.
    /// A clip the evictor deleted and counted lost while this transfer was
    /// in flight is counted delivered once and its loss taken back.
    pub async fn mark_cold_uploaded(
        &self,
        clip_id: ClipId,
        mark: &ClipColdMark,
        payload_bytes: Option<i64>,
    ) -> Result<(), StoreError> {
        let _gate = self.delivery.snapshot_gate.read().await;
        let mut tx = self.pool.begin().await?;
        let res = sqlx::query(
            "UPDATE motion_clips
                SET cold_handle = ?, cold_path = ?, cold_uploaded_at = ?
              WHERE id = ?",
        )
        .bind(&mark.cold_handle)
        .bind(&mark.cold_path)
        .bind(mark.cold_uploaded_at.to_rfc3339())
        .bind(clip_id)
        .execute(&mut *tx)
        .await?;
        let counted = if res.rows_affected() > 0 {
            sqlx::query(
                "UPDATE motion_clips SET acct_delivered = 1
                  WHERE id = ? AND acct_delivered = 0
                  RETURNING camera_id, size_bytes, acct_held",
            )
            .bind(clip_id)
            .fetch_optional(&mut *tx)
            .await?
            .map(|r| (r.get(0), r.get(1), r.get::<bool, _>(2)))
        } else {
            let lost = sqlx::query(
                "DELETE FROM motion_clip_evictions WHERE clip_id = ?
                 RETURNING camera_id, size_bytes, evicted_at",
            )
            .bind(clip_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| StoreError::NotFound(format!("motion_clip id={clip_id}")))?;
            take_back_loss(
                &mut tx,
                lost.get(0),
                RecordingSource::Ordinary,
                &lost.get::<String, _>(2),
                lost.get(1),
            )
            .await?;
            Some((lost.get(0), lost.get(1), false))
        };
        if let Some((camera_id, size_bytes, held)) = counted {
            let mut delivered = DeliveryCounters::delivered(payload_bytes.unwrap_or(size_bytes));
            if held {
                // shortcut: released bytes are counted at delivery, not when the clip became selected; a fetched backlog that spans a window reads as not catching up while it drains
                delivered.held_released_bytes = size_bytes.max(0);
            }
            add_to_bucket(
                self,
                &mut tx,
                camera_id,
                RecordingSource::Ordinary,
                mark.cold_uploaded_at,
                &delivered,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// #759 — record the blob URL a clip was uploaded to and the
    /// `meta.id` of the `clip_replicated` about to announce it. Stamped
    /// BEFORE the send so the ack can never arrive ahead of the id it
    /// answers. Once the clip is cold-uploaded it stays in
    /// [`Self::clips_pending_cloud_announce`] until
    /// [`Self::record_clip_announce_ack`] stamps the cloud's ack. Also
    /// records the enrolled `core_id`, which owns the announce: a later
    /// enrollment never re-sends it.
    ///
    /// Does NOT advance `cloud_announce_attempts` / `cloud_announce_next_at`
    /// (the first stamp of a blob URL resets them) — a send that then fails must not burn an attempt or push the
    /// backoff out. Call [`Self::record_clip_announce_sent`] once
    /// `send_announce` returns `Ok`.
    pub async fn stamp_clip_announce(
        &self,
        clip_id: ClipId,
        blob_url: &str,
        announce_id: &str,
    ) -> Result<(), StoreError> {
        // SPEC-203 — the first blob URL reopens an announce a `clip_held` ack
        // closed, so `clip_replicated` is sent and retried afresh. SET reads
        // the old `cloud_blob_url`, so any later re-stamp clears nothing.
        let res = sqlx::query(
            "UPDATE motion_clips
                SET cloud_announced_at = IIF(cloud_blob_url IS NULL, NULL, cloud_announced_at),
                    cloud_announce_error = IIF(cloud_blob_url IS NULL, NULL, cloud_announce_error),
                    cloud_announce_attempts = IIF(cloud_blob_url IS NULL, 0, cloud_announce_attempts),
                    cloud_announce_next_at = IIF(cloud_blob_url IS NULL, NULL, cloud_announce_next_at),
                    cloud_blob_url = ?1, cloud_announce_id = ?2,
                    cloud_announce_core_id = (SELECT core_id FROM cloud_enrollment WHERE id = 1)
              WHERE id = ?3",
        )
        .bind(blob_url)
        .bind(announce_id)
        .bind(clip_id)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("motion_clip id={clip_id}")));
        }
        Ok(())
    }

    /// #759 — record a successful `clip_replicated` send: counts the
    /// attempt in `cloud_announce_attempts` and holds the clip out of
    /// [`Self::clips_pending_cloud_announce`] until `next_at` (the
    /// caller's backoff). Call only after `send_announce` returns
    /// `Ok`; see [`Self::stamp_clip_announce`].
    pub async fn record_clip_announce_sent(
        &self,
        clip_id: ClipId,
        next_at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        let res = sqlx::query(
            "UPDATE motion_clips
                SET cloud_announce_attempts = cloud_announce_attempts + 1,
                    cloud_announce_next_at = ?
              WHERE id = ?",
        )
        .bind(next_at.to_rfc3339())
        .bind(clip_id)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("motion_clip id={clip_id}")));
        }
        Ok(())
    }

    /// #759 — cold-uploaded clips whose `clip_replicated` the cloud has
    /// not acked yet and whose backoff has elapsed at `now`, each paired
    /// with its blob URL and the number of sends so far. Only clips
    /// stamped under the current enrollment's `core_id` and started at
    /// or after `floor` (its upload floor; `None` disables) are
    /// returned — none when the box is not enrolled. Ordered by
    /// next attempt, earliest first, so a clip that is re-sent moves
    /// behind every clip still waiting and a never-acked clip cannot
    /// starve newer ones.
    pub async fn clips_pending_cloud_announce(
        &self,
        limit: i64,
        now: DateTime<Utc>,
        floor: Option<DateTime<Utc>>,
    ) -> Result<Vec<(ClipRow, String, i64)>, StoreError> {
        let select = CLIP_SELECT_COLUMNS_BASE.replacen(
            "FROM active_motion_clips AS motion_clips",
            ", cloud_blob_url, cloud_announce_attempts FROM active_motion_clips AS motion_clips",
            1,
        );
        let floor_str = floor.map(|f| f.to_rfc3339());
        let rows = sqlx::query(&format!(
            "{select}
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
                clip_row_from_row(row).map(|clip| (clip, url, attempts))
            })
            .collect()
    }

    /// SPEC-203 — held clips whose `clip_held` the cloud has not acked and
    /// whose backoff has elapsed at `now`, each with its stills URL
    /// (SPEC-211) and its sends so far. A clip stamped under another
    /// enrollment's core id is never returned.
    /// Ordered like [`Self::clips_pending_cloud_announce`].
    pub async fn held_clips_pending_cloud_announce(
        &self,
        limit: i64,
        now: DateTime<Utc>,
        floor: Option<DateTime<Utc>>,
    ) -> Result<Vec<(ClipRow, Option<String>, i64)>, StoreError> {
        let select = CLIP_SELECT_COLUMNS_BASE.replacen(
            "FROM active_motion_clips AS motion_clips",
            ", cloud_stills_url, cloud_announce_attempts FROM active_motion_clips AS motion_clips",
            1,
        );
        let rows = sqlx::query(&format!(
            "{select}
              WHERE {HELD_WHERE} AND NOT {SELECTED_GATE}
                AND cloud_blob_url IS NULL
                AND cloud_announced_at IS NULL
                AND (cloud_announce_next_at IS NULL OR cloud_announce_next_at <= ?2)
                AND (cloud_announce_core_id IS NULL
                     OR cloud_announce_core_id = (SELECT core_id FROM cloud_enrollment WHERE id = 1))
              ORDER BY cloud_announce_next_at ASC, started_at ASC
              LIMIT ?3"
        ))
        .bind(floor.map(|f| f.to_rfc3339()))
        .bind(now.to_rfc3339())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let stills = row.get::<Option<String>, _>("cloud_stills_url");
                let attempts = row.get::<i64, _>("cloud_announce_attempts");
                clip_row_from_row(row).map(|clip| (clip, stills, attempts))
            })
            .collect()
    }

    /// SPEC-211 — the unsigned blob URL of a held clip's uploaded stills.
    pub async fn set_clip_stills_url(&self, clip_id: ClipId, url: &str) -> Result<(), StoreError> {
        let res = sqlx::query("UPDATE motion_clips SET cloud_stills_url = ? WHERE id = ?")
            .bind(url)
            .bind(clip_id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("motion_clip id={clip_id}")));
        }
        Ok(())
    }

    /// SPEC-249 — held clips whose `clip_held` was acknowledged without a
    /// stills URL and that ended at or after `since`, newest first.
    pub async fn held_clips_announced_without_stills(
        &self,
        limit: i64,
        since: DateTime<Utc>,
        floor: Option<DateTime<Utc>>,
    ) -> Result<Vec<ClipRow>, StoreError> {
        let rows = sqlx::query(&format!(
            "{CLIP_SELECT_COLUMNS_BASE}
              WHERE {HELD_WHERE} AND NOT {SELECTED_GATE}
                AND cloud_blob_url IS NULL
                AND cloud_stills_url IS NULL
                AND cloud_announced_at IS NOT NULL
                AND cloud_announce_error IS NULL
                AND ended_at >= ?2
                AND (cloud_announce_core_id IS NULL
                     OR cloud_announce_core_id = (SELECT core_id FROM cloud_enrollment WHERE id = 1))
              ORDER BY ended_at DESC
              LIMIT ?3"
        ))
        .bind(floor.map(|f| f.to_rfc3339()))
        .bind(since.to_rfc3339())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(clip_row_from_row).collect()
    }

    /// SPEC-249 — store late stills and reopen the held clip's announce in
    /// one statement, so a stored URL is always announced again.
    pub async fn set_clip_stills_url_and_reopen_announce(
        &self,
        clip_id: ClipId,
        url: &str,
    ) -> Result<(), StoreError> {
        let res = sqlx::query(
            "UPDATE motion_clips
                SET cloud_stills_url = ?, cloud_announced_at = NULL,
                    cloud_announce_attempts = 0, cloud_announce_next_at = NULL
              WHERE id = ?",
        )
        .bind(url)
        .bind(clip_id)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("motion_clip id={clip_id}")));
        }
        Ok(())
    }

    /// SPEC-203 — record the `meta.id` of the `clip_held` about to announce
    /// a held clip, and the enrolled core that owns the announce. Like
    /// [`Self::stamp_clip_announce`], call before the send and
    /// [`Self::record_clip_announce_sent`] after it.
    pub async fn stamp_held_clip_announce(
        &self,
        clip_id: ClipId,
        announce_id: &str,
    ) -> Result<(), StoreError> {
        let res = sqlx::query(
            "UPDATE motion_clips
                SET cloud_announce_id = ?,
                    cloud_announce_core_id = (SELECT core_id FROM cloud_enrollment WHERE id = 1)
              WHERE id = ?",
        )
        .bind(announce_id)
        .bind(clip_id)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("motion_clip id={clip_id}")));
        }
        Ok(())
    }

    /// SPEC-203 — per camera in `cameras`, the oldest closed motion clip
    /// whose upload the cloud has not acknowledged (held, still uploading,
    /// or uploaded with `clip_replicated` unacked) and the held totals.
    /// Clips before `floor` are never sent to the cloud and are left out.
    pub async fn held_clips_state(
        &self,
        floor: Option<DateTime<Utc>>,
    ) -> Result<Vec<HeldCameraState>, StoreError> {
        let rows = sqlx::query(&format!(
            "SELECT c.id,
                    (SELECT MIN(m.started_at) FROM active_motion_clips m
                      WHERE m.camera_id = c.id
                        AND m.ended_at IS NOT NULL
                        AND (m.cloud_blob_url IS NULL OR m.cloud_announced_at IS NULL)
                        AND (?1 IS NULL OR m.started_at >= ?1)) AS oldest_local,
                    h.oldest_held,
                    COALESCE(h.held_count, 0) AS held_count,
                    COALESCE(h.held_bytes, 0) AS held_bytes
               FROM cameras c
               LEFT JOIN (SELECT camera_id, MIN(started_at) AS oldest_held,
                                 COUNT(*) AS held_count, SUM(size_bytes) AS held_bytes
                            FROM active_motion_clips AS motion_clips WHERE {HELD_WHERE} AND NOT {SELECTED_GATE}
                           GROUP BY camera_id) h ON h.camera_id = c.id
              WHERE c.deleted = 0
              ORDER BY c.id"
        ))
        .bind(floor.map(|f| f.to_rfc3339()))
        .fetch_all(&self.pool)
        .await?;
        let ts = |s: Option<String>| s.as_deref().map(parse_ts).transpose();
        rows.into_iter()
            .map(|r| {
                Ok(HeldCameraState {
                    camera_id: r.get(0),
                    oldest_local_started_at: ts(r.get(1))?,
                    oldest_held_started_at: ts(r.get(2))?,
                    held_count: r.get(3),
                    held_bytes: r.get(4),
                })
            })
            .collect()
    }

    /// #759 — apply a `clip_replicated_ack` to whichever motion or alert
    /// clip was last announced as `announce_id` (the ack's
    /// `in_reply_to`). Any ack ends the re-announce loop; `rejection` is
    /// the cloud's `permanent_failure` reason, recorded so a rejected
    /// clip is visible rather than silently dropped. Returns the rows
    /// matched — 0 for an ack superseded by a later re-send.
    pub async fn record_clip_announce_ack(
        &self,
        announce_id: &str,
        acked_at: DateTime<Utc>,
        rejection: Option<&str>,
    ) -> Result<u64, StoreError> {
        let mut matched = 0;
        for table in ["motion_clips", "alert_clips"] {
            matched += sqlx::query(&format!(
                "UPDATE {table}
                    SET cloud_announced_at = ?, cloud_announce_error = ?
                  WHERE cloud_announce_id = ? AND cloud_announced_at IS NULL"
            ))
            .bind(acked_at.to_rfc3339())
            .bind(rejection)
            .bind(announce_id)
            .execute(&self.pool)
            .await?
            .rows_affected();
        }
        Ok(matched)
    }

    /// Record a failed cold-upload attempt for backoff scheduling
    /// (migration 0023). Increments `cold_attempts` in SQL — which is
    /// authoritative even if the caller's `ClipRow` snapshot was
    /// slightly stale — and stamps the error, the attempt time and the
    /// caller-computed next-eligible time.
    ///
    /// The cold replicator owns the backoff *policy* (the schedule) and
    /// passes the derived `next_attempt_at`; the store just persists it
    /// atomically so a single UPDATE never leaves the row half-written.
    /// A failed upload never quarantines: that flag means proven bad
    /// media (BUG-395). SPEC-090 — the failure is counted in the same
    /// transaction.
    pub async fn record_cold_upload_failure(
        &self,
        clip_id: ClipId,
        now: DateTime<Utc>,
        error: &str,
        next_attempt_at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        let camera_id: CameraId = sqlx::query_scalar(
            "UPDATE motion_clips
                SET cold_attempts = cold_attempts + 1,
                    cold_last_attempt_at = ?,
                    cold_last_error = ?,
                    cold_next_attempt_at = ?
              WHERE id = ?
              RETURNING camera_id",
        )
        .bind(now.to_rfc3339())
        .bind(error)
        .bind(next_attempt_at.to_rfc3339())
        .bind(clip_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StoreError::NotFound(format!("motion_clip id={clip_id}")))?;
        let failed = DeliveryCounters {
            failure_count: 1,
            ..DeliveryCounters::default()
        };
        add_to_bucket(
            self,
            &mut tx,
            camera_id,
            RecordingSource::Ordinary,
            now,
            &failed,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Pre-emptively quarantine a clip from cold upload WITHOUT an
    /// attempt (migration 0023). Used by the replicator's size guard
    /// when a clip's on-disk bytes exceed the cold-upload ceiling, so
    /// a runaway (corrupt) clip is dropped from the pending queue on
    /// first sight instead of burning the attempt budget on doomed
    /// multi-hour PUTs that head-of-line-block every healthy clip
    /// behind it. Leaves `cold_attempts` untouched (it was never
    /// attempted) but stamps the reason for the admin UI.
    pub async fn quarantine_clip(
        &self,
        clip_id: ClipId,
        now: DateTime<Utc>,
        reason: &str,
    ) -> Result<(), StoreError> {
        let res = sqlx::query(
            "UPDATE motion_clips
                SET cold_quarantined = 1,
                    cold_last_attempt_at = ?,
                    cold_last_error = ?
              WHERE id = ?",
        )
        .bind(now.to_rfc3339())
        .bind(reason)
        .bind(clip_id)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("motion_clip id={clip_id}")));
        }
        Ok(())
    }

    /// Soft-evict candidate: oldest clip per camera that is hot AND
    /// already cold-replicated. Soft-eviction drops the hot copy
    /// while leaving the row + cold pointer intact, so playback
    /// keeps working from cold and the row never goes through the
    /// (cascade-delete-the-event-rows) path.
    ///
    /// Returns `Ok(None)` if the camera has no soft-evict candidate
    /// (every clip is either hot-only-no-cold or already
    /// soft-evicted). The caller falls back to
    /// [`Self::find_hard_evict_candidate`].
    pub async fn find_soft_evict_candidate(
        &self,
        camera_id: CameraId,
    ) -> Result<Option<ClipRow>, StoreError> {
        let row = sqlx::query(&format!(
            "{CLIP_SELECT_COLUMNS_BASE}
              WHERE camera_id = ?
                AND hot_handle IS NOT NULL
                AND cold_handle IS NOT NULL
              ORDER BY started_at ASC
              LIMIT 1"
        ))
        .bind(camera_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(clip_row_from_row).transpose()
    }

    /// Oldest finished, unreplicated clip eligible at the supplied grace cutoff.
    /// Open rows require recorder reconciliation, never an age-only assumption.
    pub async fn find_hard_evict_candidate(
        &self,
        camera_id: CameraId,
        finished_before: DateTime<Utc>,
    ) -> Result<Option<ClipRow>, StoreError> {
        let handles: Vec<String> = self
            .list_storage_backends()
            .await?
            .into_iter()
            .map(|b| b.handle)
            .collect();
        self.find_pressure_hard_candidate(camera_id, finished_before, &handles)
            .await
    }

    pub async fn find_pressure_hard_candidate(
        &self,
        camera_id: CameraId,
        finished_before: DateTime<Utc>,
        hot_handles: &[String],
    ) -> Result<Option<ClipRow>, StoreError> {
        Ok(self
            .pressure_hard_candidates(camera_id, finished_before, hot_handles, None, 1)
            .await?
            .pop())
    }

    /// Keyset pages let pressure skip owned/stale rows without starving a camera.
    pub async fn pressure_hard_candidates(
        &self,
        camera_id: CameraId,
        finished_before: DateTime<Utc>,
        hot_handles: &[String],
        after: Option<(DateTime<Utc>, ClipId)>,
        limit: i64,
    ) -> Result<Vec<ClipRow>, StoreError> {
        let rows = sqlx::query(&format!(
            "{CLIP_SELECT_COLUMNS_BASE}
              WHERE camera_id = ?1 AND cold_handle IS NULL
                AND ended_at <= ?2
                AND hot_handle IN (SELECT value FROM json_each(?3))
                AND (?4 IS NULL OR (started_at, id) > (?4, ?5))
              ORDER BY started_at ASC, id ASC LIMIT ?6"
        ))
        .bind(camera_id)
        .bind(finished_before.to_rfc3339())
        .bind(serde_json::to_string(hot_handles)?)
        .bind(after.map(|(at, _)| at.to_rfc3339()))
        .bind(after.map(|(_, id)| id))
        .bind(limit.clamp(1, 128))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(clip_row_from_row).collect()
    }

    /// Filter physical scope and completion grace before biggest-first ranking.
    pub async fn pressure_quarantined_candidates(
        &self,
        finished_before: DateTime<Utc>,
        hot_handles: &[String],
        after: Option<(i64, ClipId)>,
        limit: i64,
    ) -> Result<Vec<ClipRow>, StoreError> {
        let rows = sqlx::query(&format!(
            "{CLIP_SELECT_COLUMNS_BASE}
              WHERE cold_quarantined = 1 AND cold_handle IS NULL
                AND ended_at <= ?1
                AND hot_handle IN (SELECT value FROM json_each(?2))
                AND (?3 IS NULL OR size_bytes < ?3 OR (size_bytes = ?3 AND id > ?4))
              ORDER BY size_bytes DESC, id ASC LIMIT ?5"
        ))
        .bind(finished_before.to_rfc3339())
        .bind(serde_json::to_string(hot_handles)?)
        .bind(after.map(|(size, _)| size))
        .bind(after.map(|(_, id)| id))
        .bind(limit.clamp(1, 128))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(clip_row_from_row).collect()
    }

    /// A bounded page of redundant copies, globally oldest first. The caller
    /// supplies only backends on the filesystem whose pressure is being relieved.
    pub async fn pressure_soft_candidates(
        &self,
        hot_handles: &[String],
        after: Option<(DateTime<Utc>, ClipId)>,
        limit: i64,
    ) -> Result<Vec<ClipRow>, StoreError> {
        let rows = sqlx::query(&format!(
            "{CLIP_SELECT_COLUMNS_BASE}
              WHERE hot_handle IS NOT NULL AND cold_handle IS NOT NULL
                AND hot_handle IN (SELECT value FROM json_each(?1))
                AND (?2 IS NULL OR (started_at, id) > (?2, ?3))
              ORDER BY started_at ASC, id ASC LIMIT ?4"
        ))
        .bind(serde_json::to_string(hot_handles)?)
        .bind(after.map(|(at, _)| at.to_rfc3339()))
        .bind(after.map(|(_, id)| id))
        .bind(limit.clamp(1, 128))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(clip_row_from_row).collect()
    }

    /// The largest quarantined clip still occupying hot storage.
    /// Quarantined clips (`cold_quarantined = 1`) are proven-bad media
    /// (oversize byte-explosions, damaged layouts) the cold replicator
    /// refuses to upload; an upload that merely keeps failing is never
    /// quarantined (BUG-395). They are pure dead weight, often ~2 GiB
    /// each. Under disk pressure the storage-safety ladder reclaims these FIRST, biggest-first,
    /// because they free the most space for zero loss of usable
    /// footage. Global (not per-camera): the ladder wants the single
    /// biggest win regardless of which camera produced it.
    ///
    /// A quarantined clip has `cold_handle IS NULL` (never replicated)
    /// so the caller reclaims it through the hard-evict cascade-delete
    /// path. Returns `Ok(None)` when nothing is quarantined on hot.
    pub async fn find_largest_quarantined_hot_clip(&self) -> Result<Option<ClipRow>, StoreError> {
        let row = sqlx::query(&format!(
            "{CLIP_SELECT_COLUMNS_BASE}
              WHERE cold_quarantined = 1
                AND hot_handle IS NOT NULL
              ORDER BY size_bytes DESC
              LIMIT 1"
        ))
        .fetch_optional(&self.pool)
        .await?;
        row.map(clip_row_from_row).transpose()
    }

    /// Soft-evict the hot pointer. Clears `hot_handle` + `hot_path`
    /// **only when a cold copy exists** — the WHERE-guard prevents
    /// the schema CHECK
    /// `hot_handle IS NOT NULL OR cold_handle IS NOT NULL` from
    /// firing at write time AND prevents racy double-evicts that
    /// could orphan a clip with no surviving pointer.
    ///
    /// Returns the number of rows actually updated. `Ok(0)` means
    /// the guard rejected the update (clip is hot-only or already
    /// soft-evicted) — callers should treat this as a soft "no-op,
    /// pick another candidate", NOT as an error.
    pub async fn clear_hot_pointer(&self, clip_id: ClipId) -> Result<u64, StoreError> {
        let res = sqlx::query(
            "UPDATE motion_clips
                SET hot_handle = NULL, hot_path = NULL
              WHERE id = ? AND cold_handle IS NOT NULL",
        )
        .bind(clip_id)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    /// Re-establish the hot pointer on a previously soft-evicted
    /// clip. Used by the future cold-to-hot warm-back path (Phase 4
    /// playback flow + operator "rehydrate clip" action). The
    /// WHERE-guard requires `hot_handle IS NULL` so we never
    /// silently overwrite a hot pointer that was independently
    /// re-established by another path.
    ///
    /// Returns the number of rows updated. `Ok(0)` means the clip
    /// already had a hot pointer; the caller should re-fetch and
    /// reconcile.
    pub async fn repopulate_hot_pointer(
        &self,
        clip_id: ClipId,
        hot_handle: &str,
        hot_path: &str,
    ) -> Result<u64, StoreError> {
        let res = sqlx::query(
            "UPDATE motion_clips
                SET hot_handle = ?, hot_path = ?
              WHERE id = ? AND hot_handle IS NULL",
        )
        .bind(hot_handle)
        .bind(hot_path)
        .bind(clip_id)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    /// Read the singleton `storage_cold_replica` row. The migration
    /// pre-seeds this with `id=1, backend_handle=NULL` so the helper
    /// never returns `NotFound` on an open store.
    pub async fn read_cold_replica(&self) -> Result<ColdReplicaRow, StoreError> {
        read_cold_replica_on(&self.pool).await
    }

    /// SPEC-204 — [`Store::read_cold_replica`] inside a [`Store::begin_tx`]
    /// transaction, so the read and the write that follows are one step.
    pub async fn read_cold_replica_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    ) -> Result<ColdReplicaRow, StoreError> {
        read_cold_replica_on(&mut **tx).await
    }

    /// Update the active cold backend (or set to `None` to disable
    /// replication). The `ON DELETE RESTRICT` FK to
    /// `storage_backends` prevents pointing at a non-existent
    /// backend; an `Err(StoreError::Sqlx(_))` carrying SQLite's
    /// constraint message surfaces here for the API layer to map.
    ///
    /// SPEC-202 — `upload_selection` going `rule_matches -> all` stamps
    /// `upload_all_since = now`; any other change leaves it. SPEC-204 —
    /// `None` leaves the stored selection untouched in the same statement,
    /// so a caller that does not change it cannot undo a concurrent switch.
    pub async fn write_cold_replica(
        &self,
        backend_handle: Option<&str>,
        throttle_bps: i64,
        upload_selection: impl Into<Option<UploadSelection>>,
        now: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        self.write_cold_replica_tx(&mut tx, backend_handle, throttle_bps, upload_selection, now)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// M6 Phase 4 Step 4.1 — tx-aware update. See
    /// [`Store::upsert_camera_tx`] for the tx-merge rationale.
    pub async fn write_cold_replica_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        backend_handle: Option<&str>,
        throttle_bps: i64,
        upload_selection: impl Into<Option<UploadSelection>>,
        now: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        // `upload_all_since` is written as `started_at` is: the gate compares them as text.
        let res = sqlx::query(
            "UPDATE storage_cold_replica
                SET backend_handle = ?1, throttle_bps = ?2,
                    updated_at = ?3,
                    upload_all_since = CASE
                        WHEN upload_selection = 'rule_matches' AND ?4 = 'all' THEN ?3
                        ELSE upload_all_since END,
                    upload_selection = COALESCE(?4, upload_selection)
              WHERE id = 1",
        )
        .bind(backend_handle)
        .bind(throttle_bps)
        .bind(now.to_rfc3339())
        .bind(upload_selection.into().map(UploadSelection::as_str))
        .execute(&mut **tx)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(
                "storage_cold_replica singleton row missing".into(),
            ));
        }
        Ok(())
    }

    /// Every registered storage backend, in handle order. Drives the
    /// `GET /api/v1/storage` cold-section listing AND the runtime
    /// `Registry<Handle, Arc<dyn ColdBackend>>` boot-time hydration
    /// in nexus-engine.
    pub async fn list_storage_backends(&self) -> Result<Vec<StorageBackendRow>, StoreError> {
        let rows = sqlx::query(
            "SELECT handle, kind, config_json, created_at, updated_at
               FROM storage_backends
              ORDER BY handle",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(storage_backend_row_from_row).collect()
    }

    /// Insert-or-update a backend. The `kind` CHECK constraint in the
    /// schema rejects unknown kinds; SQLite's constraint message
    /// surfaces as `Err(StoreError::Sqlx(_))`. `config_json` is
    /// expected to be valid JSON; this layer doesn't parse it.
    pub async fn upsert_storage_backend(
        &self,
        handle: &str,
        kind: &str,
        config_json: &str,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        self.upsert_storage_backend_tx(&mut tx, handle, kind, config_json)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// M6 Phase 4 Step 4.1 — tx-aware upsert. See
    /// [`Store::upsert_camera_tx`] for the tx-merge rationale.
    pub async fn upsert_storage_backend_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        handle: &str,
        kind: &str,
        config_json: &str,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO storage_backends (handle, kind, config_json, updated_at)
                  VALUES (?, ?, ?, ?)
             ON CONFLICT(handle) DO UPDATE
                  SET kind = excluded.kind,
                      config_json = excluded.config_json,
                      updated_at = excluded.updated_at",
        )
        .bind(handle)
        .bind(kind)
        .bind(config_json)
        .bind(Utc::now().to_rfc3339())
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Delete a backend. Returns [`DeleteBackendError::InUse`] if any
    /// `motion_clips` row references it (the FK is `ON DELETE
    /// RESTRICT` so the DB would also reject the DELETE — we
    /// pre-check explicitly to give the API layer a typed error
    /// instead of an opaque SQLite constraint string),
    /// [`DeleteBackendError::ActiveCold`] if the singleton cold
    /// replica points at it, and [`DeleteBackendError::Local`] for
    /// the implicit `'local'` backend (engine-owned, never
    /// removable).
    pub async fn delete_storage_backend(&self, handle: &str) -> Result<(), DeleteBackendError> {
        let mut tx = self.pool.begin().await.map_err(StoreError::from)?;
        self.delete_storage_backend_tx(&mut tx, handle).await?;
        tx.commit().await.map_err(StoreError::from)?;
        Ok(())
    }

    /// M6 Phase 4 Step 4.1 — tx-aware delete. Runs the same
    /// pre-checks ([`DeleteBackendError::Local`] / `ActiveCold` /
    /// `InUse`) and the DELETE inside the caller's transaction.
    /// The pre-check reads are issued through the same
    /// transaction so they observe any prior writes the caller
    /// has already issued in the same tx; in practice nothing
    /// here is the caller wrote, but doing it consistently keeps
    /// the implementation honest and serialises cleanly under
    /// SQLite's `BEGIN IMMEDIATE` semantics.
    pub async fn delete_storage_backend_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        handle: &str,
    ) -> Result<(), DeleteBackendError> {
        if handle == "local" {
            return Err(DeleteBackendError::Local(handle.to_string()));
        }

        // Pre-check: is this the active cold replica? Read inside
        // the tx so a concurrent write to storage_cold_replica
        // can't slip past us.
        let cold_row = sqlx::query("SELECT backend_handle FROM storage_cold_replica WHERE id = 1")
            .fetch_optional(&mut **tx)
            .await
            .map_err(StoreError::from)?;
        if let Some(row) = cold_row {
            let active: Option<String> = row
                .try_get::<Option<String>, _>(0)
                .map_err(StoreError::from)?;
            if active.as_deref() == Some(handle) {
                return Err(DeleteBackendError::ActiveCold(handle.to_string()));
            }
        }

        // Pre-check: any clip rows referencing it?
        let in_use: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM motion_clips
              WHERE hot_handle = ? OR cold_handle = ?",
        )
        .bind(handle)
        .bind(handle)
        .fetch_one(&mut **tx)
        .await
        .map_err(StoreError::from)?;
        if in_use.0 > 0 {
            return Err(DeleteBackendError::InUse(handle.to_string()));
        }

        let res = sqlx::query("DELETE FROM storage_backends WHERE handle = ?")
            .bind(handle)
            .execute(&mut **tx)
            .await
            .map_err(StoreError::from)?;
        if res.rows_affected() == 0 {
            return Err(DeleteBackendError::Store(StoreError::NotFound(format!(
                "storage_backend handle={handle}"
            ))));
        }
        Ok(())
    }

    /// Read a key from `engine_runtime_settings` (M2.2 Phase 3
    /// runtime-settings table). Returns:
    ///
    /// * `Ok(Some(Some(value)))` — row exists, value is set.
    /// * `Ok(Some(None))` — row exists, value is `NULL` (explicit
    ///   "clear" by the operator). The caller must distinguish this
    ///   from "no row" because the latter falls back to `nexus.toml`
    ///   while the former does NOT.
    /// * `Ok(None)` — no row. Fall back to TOML / hard-coded default.
    pub async fn read_runtime_setting(
        &self,
        key: &str,
    ) -> Result<Option<Option<String>>, StoreError> {
        let row = sqlx::query("SELECT value FROM engine_runtime_settings WHERE key = ?")
            .bind(key)
            .fetch_optional(&self.pool)
            .await?;
        match row {
            None => Ok(None),
            Some(r) => Ok(Some(r.try_get::<Option<String>, _>(0)?)),
        }
    }

    /// Insert-or-update a key in `engine_runtime_settings`. Passing
    /// `value = None` stores SQL `NULL` — semantically "operator
    /// explicitly cleared the setting"; the lookup-priority chain
    /// then short-circuits before consulting TOML.
    pub async fn write_runtime_setting(
        &self,
        key: &str,
        value: Option<&str>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        self.write_runtime_setting_tx(&mut tx, key, value).await?;
        tx.commit().await?;
        Ok(())
    }

    /// M6 Phase 4 Step 4.1 — tx-aware upsert. See
    /// [`Store::upsert_camera_tx`] for the tx-merge rationale.
    pub async fn write_runtime_setting_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        key: &str,
        value: Option<&str>,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO engine_runtime_settings (key, value, updated_at)
                  VALUES (?, ?, ?)
             ON CONFLICT(key) DO UPDATE
                  SET value = excluded.value,
                      updated_at = excluded.updated_at",
        )
        .bind(key)
        .bind(value)
        .bind(Utc::now().to_rfc3339())
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Drop a `engine_runtime_settings` row entirely. Semantically
    /// distinct from [`Self::write_runtime_setting_tx`] called with
    /// `value = None` — the latter persists SQL `NULL` (which the
    /// caller can read back as `Some(None)` to mean "operator
    /// explicitly cleared"); this removes the row so the caller's
    /// `Ok(None)` arm fires and they fall back to the on-disk
    /// `nexus.toml` default. First consumer is the `ui_bind` admin
    /// surface in `nexus-engine::admin_runtime` whose three-state
    /// model (`Reset` / `Clear` / `Set`) needs to distinguish the two.
    pub async fn delete_runtime_setting_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        key: &str,
    ) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM engine_runtime_settings WHERE key = ?")
            .bind(key)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Row decoders
// ---------------------------------------------------------------------------

/// The 22 ClipRow columns in stable bind-index order. Centralised so
/// the row decoder below can index by position instead of carrying a
/// fragile column-name lookup. Every helper that returns
/// `Result<ClipRow, _>` must SELECT these in this exact order.
/// The cold replicator's selection: `?1` the backoff clock, `?2` the
/// enrollment floor, `?3` the limit.
pub(crate) fn uploader_query() -> String {
    format!(
        "{CLIP_SELECT_COLUMNS_BASE}
          WHERE {}
          ORDER BY priority DESC, ended_at ASC
          LIMIT ?3",
        MOTION_GATES.ready_where()
    )
}

/// SPEC-203 — the `held` partition of the motion upload queue: queued,
/// hashed, on local media, unquarantined, at or after the floor bound as
/// `?1`; callers add `AND NOT {SELECTED_GATE}`, unaliased.
const HELD_WHERE: &str = "cold_handle IS NULL AND ended_at IS NOT NULL
    AND sha256 IS NOT NULL AND hot_handle IS NOT NULL AND hot_path IS NOT NULL
    AND cold_quarantined = 0
    AND (?1 IS NULL OR started_at >= ?1)";

pub(crate) const CLIP_SELECT_COLUMNS_BASE: &str =
    "SELECT id, camera_id, started_at, ended_at, duration_ms,
            size_bytes, codec, container,
            hot_handle, hot_path, cold_handle, cold_path, cold_uploaded_at, sha256,
            priority, frame_width, frame_height,
            cold_attempts, cold_last_attempt_at, cold_next_attempt_at,
            cold_quarantined, cold_last_error
       FROM active_motion_clips AS motion_clips";

const CLIP_SELECT_COLUMNS_WHERE_ID: &str =
    "SELECT id, camera_id, started_at, ended_at, duration_ms,
            size_bytes, codec, container,
            hot_handle, hot_path, cold_handle, cold_path, cold_uploaded_at, sha256,
            priority, frame_width, frame_height,
            cold_attempts, cold_last_attempt_at, cold_next_attempt_at,
            cold_quarantined, cold_last_error
       FROM active_motion_clips AS motion_clips WHERE id = ?";

pub(crate) fn clip_row_from_row(row: sqlx::sqlite::SqliteRow) -> Result<ClipRow, StoreError> {
    let started_at = parse_ts(row.get::<String, _>(2).as_str())?;
    let ended_at = row
        .try_get::<Option<String>, _>(3)?
        .map(|s| parse_ts(&s))
        .transpose()?;
    let cold_uploaded_at = row
        .try_get::<Option<String>, _>(12)?
        .map(|s| parse_ts(&s))
        .transpose()?;
    let cold_last_attempt_at = row
        .try_get::<Option<String>, _>(18)?
        .map(|s| parse_ts(&s))
        .transpose()?;
    let cold_next_attempt_at = row
        .try_get::<Option<String>, _>(19)?
        .map(|s| parse_ts(&s))
        .transpose()?;
    Ok(ClipRow {
        id: row.get::<i64, _>(0),
        camera_id: row.get::<i64, _>(1),
        started_at,
        ended_at,
        duration_ms: row.get::<i64, _>(4),
        size_bytes: row.get::<i64, _>(5),
        codec: row.get::<String, _>(6),
        container: row.get::<String, _>(7),
        hot_handle: row.try_get::<Option<String>, _>(8)?,
        hot_path: row.try_get::<Option<String>, _>(9)?,
        cold_handle: row.try_get::<Option<String>, _>(10)?,
        cold_path: row.try_get::<Option<String>, _>(11)?,
        cold_uploaded_at,
        sha256: row.try_get::<Option<String>, _>(13)?,
        priority: row.get::<i64, _>(14),
        frame_width: row.get::<i64, _>(15) as u32,
        frame_height: row.get::<i64, _>(16) as u32,
        cold_attempts: row.get::<i64, _>(17),
        cold_last_attempt_at,
        cold_next_attempt_at,
        cold_quarantined: row.get::<i64, _>(20) != 0,
        cold_last_error: row.try_get::<Option<String>, _>(21)?,
    })
}

fn motion_event_row_from_row(row: sqlx::sqlite::SqliteRow) -> Result<MotionEventRow, StoreError> {
    let captured_at = parse_ts(row.get::<String, _>(5).as_str())?;
    let kind = MotionEventKind::parse(row.get::<String, _>(4).as_str())?;
    let bbox = BBox {
        x1: row.get::<f64, _>(6) as f32,
        y1: row.get::<f64, _>(7) as f32,
        x2: row.get::<f64, _>(8) as f32,
        y2: row.get::<f64, _>(9) as f32,
    };
    Ok(MotionEventRow {
        id: row.get::<i64, _>(0),
        camera_id: row.get::<i64, _>(1),
        clip_id: row.get::<i64, _>(2),
        track_id: row.get::<i64, _>(3) as u64,
        kind,
        captured_at,
        bbox,
        label: row.get::<String, _>(10),
        confidence: row.get::<f64, _>(11) as f32,
        attributes_json: row.get::<String, _>(12),
    })
}

pub(crate) fn parse_ts(s: &str) -> Result<DateTime<Utc>, StoreError> {
    // RFC3339 covers everything we explicitly write
    // (`Utc::now().to_rfc3339()`), but SQLite's `CURRENT_TIMESTAMP`
    // default emits `YYYY-MM-DD HH:MM:SS` (no `T`, no zone). The
    // `created_at` columns on `storage_backends` (and friends) use
    // that default, so we must accept both. Naive timestamps are
    // assumed UTC because that's what SQLite documents.
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S") {
        return Ok(DateTime::<Utc>::from_naive_utc_and_offset(naive, Utc));
    }
    Err(StoreError::NotFound(format!(
        "bad timestamp '{s}': not RFC3339 nor SQLite default"
    )))
}

async fn read_cold_replica_on<'e>(
    executor: impl sqlx::SqliteExecutor<'e>,
) -> Result<ColdReplicaRow, StoreError> {
    let row = sqlx::query(
        "SELECT backend_handle, throttle_bps, updated_at, upload_selection, upload_all_since
           FROM storage_cold_replica WHERE id = 1",
    )
    .fetch_optional(executor)
    .await?;
    let row = row
        .ok_or_else(|| StoreError::NotFound("storage_cold_replica singleton row missing".into()))?;
    let updated_at = parse_ts(row.get::<String, _>(2).as_str())?;
    Ok(ColdReplicaRow {
        backend_handle: row.try_get::<Option<String>, _>(0)?,
        throttle_bps: row.get::<i64, _>(1),
        updated_at,
        upload_selection: row.get::<String, _>(3).parse()?,
        upload_all_since: row
            .get::<Option<String>, _>(4)
            .map(|s| parse_ts(&s))
            .transpose()?,
    })
}

fn storage_backend_row_from_row(
    row: sqlx::sqlite::SqliteRow,
) -> Result<StorageBackendRow, StoreError> {
    let created_at = parse_ts(row.get::<String, _>(3).as_str())?;
    let updated_at = parse_ts(row.get::<String, _>(4).as_str())?;
    Ok(StorageBackendRow {
        handle: row.get::<String, _>(0),
        kind: row.get::<String, _>(1),
        config_json: row.get::<String, _>(2),
        created_at,
        updated_at,
    })
}
