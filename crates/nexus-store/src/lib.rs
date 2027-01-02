//! SQLite-backed store for cameras, rules, events, and audit.
//!
//! Schema migrations live in `migrations/NNNN_*.sql` and are applied at
//! `open()` time. Each file is registered in `schema_migrations` so that
//! non-idempotent statements (e.g. `ALTER TABLE … ADD COLUMN`) only run
//! once per database. DuckDB attach for read-side analytics is wired
//! through `Store::attach_duckdb` (M0 stub: returns `Unimplemented`).

#![forbid(unsafe_code)]

pub mod alert_clip;
pub mod audit;
pub mod clip_deletion;
pub mod cloud;
pub mod diag_snapshot;
pub mod entity;
pub mod fleet;
pub mod metrics;
pub mod motion;
pub mod outbox;
pub mod plate_spool;
pub mod plate_suppressions;
pub mod recording_activity;
pub mod recording_delivery;
pub mod sessions;
pub mod sinks;
pub mod speakers;
pub mod talkdown;
pub mod users;
pub mod visual_prompts;
pub use alert_clip::{AlertClipColdMark, AlertClipId, AlertClipRow, NewAlertClip};
pub use audit::{AuditActorKind, AuditEntry, AuditFilter, AuditOutcome, NewAuditEntry};
pub use clip_deletion::{ClipDeletionReason, ClipUnlinkOutcome, PendingClipDeletion};
pub use entity::{EntityLocalRecord, EntityLocalUpsert};
pub use fleet::{FleetManagedMarker, FleetMarkerWrite};
pub use motion::{
    ClipClose, ClipColdMark, ClipDamage, ClipId, ClipRow, ColdReplicaRow, ColdReplicaStats,
    DeleteBackendError, DeletedClip, HeldCameraState, MotionEventId, MotionEventKind,
    MotionEventRow, MotionHistogramBucket, NewClip, NewMotionEvent, PerCameraClipStats,
    StorageBackendRow, UploadSelection,
};
pub use outbox::{OutboxRow, OutboxSinkCounts, OutboxStatus, SuppressionReason};
pub use plate_suppressions::PlateSuppression;
pub use recording_activity::{RecordingActivityEpisode, RecordingActivityMinute};
pub use recording_delivery::{
    CameraDelivery, DeliveryCounters, DeliveryQueue, DeliveryWindow, InFlight, PartitionTotals,
    QueuePartition, RecordingDeliverySnapshot, RecordingSource, SourceCounters, TransferGuard,
    ALERT_COLD_RETRY_SECS,
};
pub use sessions::{NewRefreshToken, RefreshToken, RefreshTokenId, SessionsError};
pub use speakers::SpeakerOutput;
pub use talkdown::{
    ArmingState, AudioKind, AudioStatus, NewAudio, NewPlay, PlayFilter, TalkdownAudio,
    TalkdownCore, TalkdownPlay,
};
pub use users::{NewUser, User, UserId, UsersError};
pub use visual_prompts::{NewVisualPrompt, VisualPrompt, VisualPromptError, VisualPromptSummary};

/// Re-export the SQLite transaction type so downstream crates
/// (notably nexus-engine, which doesn't depend on `sqlx`
/// directly outside dev-deps) can name the parameter type for
/// the `*_tx` methods added in M6 Phase 4 Step 4.1.
pub type SqliteTx<'c> = sqlx::Transaction<'c, sqlx::Sqlite>;

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use nexus_config::{CameraConfig, Config, RuleConfig, StoreConfig};
use nexus_types::{
    AlertEvent, CameraId, DeliverySchedule, DeliverySettings, RuleDeliveryPolicy, RuleId,
};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};
use thiserror::Error;
use tracing::{info, warn};

const SEEDED_KEY: &str = "seeded_from_toml";

/// Migration files in apply order. Each entry is `(id, sql)`. Adding a
/// new file: bump the id, append it here, ship it; the runner records
/// it in `schema_migrations` after a successful apply so it never runs
/// twice on the same DB.
const MIGRATIONS: &[(&str, &str)] = &[
    (
        "0001_initial",
        include_str!("../migrations/0001_initial.sql"),
    ),
    (
        "0002_motion_clips",
        include_str!("../migrations/0002_motion_clips.sql"),
    ),
    (
        "0003_events_clip_cascade",
        include_str!("../migrations/0003_events_clip_cascade.sql"),
    ),
    (
        "0004_storage_backends",
        include_str!("../migrations/0004_storage_backends.sql"),
    ),
    (
        "0005_runtime_settings",
        include_str!("../migrations/0005_runtime_settings.sql"),
    ),
    (
        "0006_alert_sink_outbox",
        include_str!("../migrations/0006_alert_sink_outbox.sql"),
    ),
    (
        "0007_delivery_settings",
        include_str!("../migrations/0007_delivery_settings.sql"),
    ),
    (
        "0008_rules_delivery_policy",
        include_str!("../migrations/0008_rules_delivery_policy.sql"),
    ),
    (
        "0009_audit_log",
        include_str!("../migrations/0009_audit_log.sql"),
    ),
    (
        "0010_local_users",
        include_str!("../migrations/0010_local_users.sql"),
    ),
    (
        "0011_auth_refresh_tokens",
        include_str!("../migrations/0011_auth_refresh_tokens.sql"),
    ),
    (
        "0012_visual_prompts",
        include_str!("../migrations/0012_visual_prompts.sql"),
    ),
    (
        "0013_cloud_enrollment",
        include_str!("../migrations/0013_cloud_enrollment.sql"),
    ),
    (
        "0014_storage_backends_azure_blob",
        include_str!("../migrations/0014_storage_backends_azure_blob.sql"),
    ),
    (
        "0015_motion_clips_priority",
        include_str!("../migrations/0015_motion_clips_priority.sql"),
    ),
    (
        "0016_cloud_enrollment_attach_replay",
        include_str!("../migrations/0016_cloud_enrollment_attach_replay.sql"),
    ),
    (
        "0017_motion_clips_frame_size",
        include_str!("../migrations/0017_motion_clips_frame_size.sql"),
    ),
    (
        "0018_entity_local_state",
        include_str!("../migrations/0018_entity_local_state.sql"),
    ),
    (
        "0019_auth_refresh_idle",
        include_str!("../migrations/0019_auth_refresh_idle.sql"),
    ),
    (
        "0020_cloud_enrollment_server_cert",
        include_str!("../migrations/0020_cloud_enrollment_server_cert.sql"),
    ),
    (
        "0021_alert_sinks",
        include_str!("../migrations/0021_alert_sinks.sql"),
    ),
    (
        "0022_fleet_managed_markers",
        include_str!("../migrations/0022_fleet_managed_markers.sql"),
    ),
    (
        "0023_motion_clips_cold_backoff",
        include_str!("../migrations/0023_motion_clips_cold_backoff.sql"),
    ),
    (
        "0024_metrics_samples",
        include_str!("../migrations/0024_metrics_samples.sql"),
    ),
    (
        "0025_outbox_entitlement_suppression",
        include_str!("../migrations/0025_outbox_entitlement_suppression.sql"),
    ),
    (
        "0026_alert_clips",
        include_str!("../migrations/0026_alert_clips.sql"),
    ),
    (
        "0027_alert_clips_cold",
        include_str!("../migrations/0027_alert_clips_cold.sql"),
    ),
    (
        "0028_delivery_settings_alert_clip",
        include_str!("../migrations/0028_delivery_settings_alert_clip.sql"),
    ),
    (
        "0029_events_alerted",
        include_str!("../migrations/0029_events_alerted.sql"),
    ),
    (
        "0030_native_aspect_shape_remap",
        include_str!("../migrations/0030_native_aspect_shape_remap.sql"),
    ),
    (
        "0031_motion_clips_degraded",
        include_str!("../migrations/0031_motion_clips_degraded.sql"),
    ),
    (
        "0032_cloud_enrollment_ssh_ca",
        include_str!("../migrations/0032_cloud_enrollment_ssh_ca.sql"),
    ),
    (
        "0033_fleet_marker_apply_mode",
        include_str!("../migrations/0033_fleet_marker_apply_mode.sql"),
    ),
    (
        "0034_outbox_drain_index",
        include_str!("../migrations/0034_outbox_drain_index.sql"),
    ),
    (
        "0035_motion_events_captured_at_index",
        include_str!("../migrations/0035_motion_events_captured_at_index.sql"),
    ),
    (
        "0036_clip_cloud_announce",
        include_str!("../migrations/0036_clip_cloud_announce.sql"),
    ),
    (
        "0037_clip_announce_core",
        include_str!("../migrations/0037_clip_announce_core.sql"),
    ),
    (
        "0038_speakers",
        include_str!("../migrations/0038_speakers.sql"),
    ),
    (
        "0039_speaker_output",
        include_str!("../migrations/0039_speaker_output.sql"),
    ),
    (
        "0040_talkdown_library",
        include_str!("../migrations/0040_talkdown_library.sql"),
    ),
    (
        "0041_recording_delivery",
        include_str!("../migrations/0041_recording_delivery.sql"),
    ),
    (
        "0042_recording_activity_diagnostics",
        include_str!("../migrations/0042_recording_activity_diagnostics.sql"),
    ),
    (
        "0043_requeue_retry_exhausted_clips",
        include_str!("../migrations/0043_requeue_retry_exhausted_clips.sql"),
    ),
    (
        "0044_upload_selection",
        include_str!("../migrations/0044_upload_selection.sql"),
    ),
    (
        "0045_clip_stills",
        include_str!("../migrations/0045_clip_stills.sql"),
    ),
    (
        "0046_delivery_override",
        include_str!("../migrations/0046_delivery_override.sql"),
    ),
    (
        "0047_plate_spool",
        include_str!("../migrations/0047_plate_spool.sql"),
    ),
    (
        "0048_camera_cleanup",
        include_str!("../migrations/0048_camera_cleanup.sql"),
    ),
    (
        "0049_clip_reclaim_order",
        include_str!("../migrations/0049_clip_reclaim_order.sql"),
    ),
    (
        "0050_clip_deletion_journal",
        include_str!("../migrations/0050_clip_deletion_journal.sql"),
    ),
    (
        "0051_pending_clip_deletion",
        include_str!("../migrations/0051_pending_clip_deletion.sql"),
    ),
    (
        "0052_plate_suppressions",
        include_str!("../migrations/0052_plate_suppressions.sql"),
    ),
];

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("sqlx: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("serde_json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("unimplemented: {0}")]
    Unimplemented(&'static str),
    #[error("decode: {0}")]
    Decode(String),
}

// ---------------------------------------------------------------------------
// EventStore trait — keeps the rule engine decoupled from the concrete store.
// ---------------------------------------------------------------------------

#[async_trait]
pub trait EventStore: Send + Sync {
    async fn record_event(&self, event: &AlertEvent) -> Result<(), StoreError>;
    async fn list_recent_events(&self, limit: i64) -> Result<Vec<AlertEvent>, StoreError>;
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct Store {
    pool: SqlitePool,
    /// SPEC-090 accounting state that lives only in this process.
    delivery: Arc<recording_delivery::DeliveryState>,
    clip_operations: Arc<std::sync::Mutex<std::collections::HashMap<i64, ClipOperation>>>,
    /// IDs allocated after boot can never be crash leftovers in this process.
    startup_clip_high_water: ClipId,
}

struct ClipOperation {
    lock: std::sync::Weak<tokio::sync::RwLock<()>>,
    paths: std::collections::HashSet<String>,
}

/// SPEC-089 — a new opaque `recording_policy_revision`: 32 hex digits of a
/// UUIDv7 (time-ordered, random below), unique per call and carrying nothing
/// of the camera.
pub fn new_recording_policy_revision() -> String {
    uuid::Uuid::now_v7().simple().to_string()
}

impl Store {
    /// Shared ownership from recording/upload through completion. Destructive
    /// cleanup takes an exclusive guard and keeps it through file removal.
    pub fn clip_operation_lock(&self, id: i64) -> Arc<tokio::sync::RwLock<()>> {
        let mut locks = self
            .clip_operations
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        locks.retain(|_, operation| operation.lock.strong_count() > 0);
        if let Some(lock) = locks
            .get(&id)
            .and_then(|operation| operation.lock.upgrade())
        {
            return lock;
        }
        let lock = Arc::new(tokio::sync::RwLock::new(()));
        locks.insert(
            id,
            ClipOperation {
                lock: Arc::downgrade(&lock),
                paths: Default::default(),
            },
        );
        lock
    }

    /// Register an exact media path while holding this clip's read guard, before
    /// creating/renaming the file. Failed finalization keeps these paths protected.
    pub fn register_owned_clip_path(&self, id: ClipId, path: String) {
        if let Some(operation) = self
            .clip_operations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&id)
        {
            operation.paths.insert(path);
        }
    }

    /// An orphan scan must recheck ownership after its filesystem snapshot.
    pub fn clip_path_is_owned(&self, path: &str) -> bool {
        let mut operations = self
            .clip_operations
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        operations.retain(|_, operation| operation.lock.strong_count() > 0);
        operations.values().any(|operation| {
            operation.paths.contains(path)
                && operation
                    .lock
                    .upgrade()
                    .is_some_and(|lock| lock.try_write_owned().is_err())
        })
    }

    pub async fn open(cfg: &StoreConfig) -> Result<Self, StoreError> {
        // Strip leading `sqlite:` so SqliteConnectOptions::from_str-style parsing works.
        let url = cfg.url.trim_start_matches("sqlite:");
        let opts = SqliteConnectOptions::new()
            .filename(url.split('?').next().unwrap_or(url))
            .create_if_missing(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
            .foreign_keys(true);

        let pool = Self::build_pool(opts.clone()).await?;

        // A connection that was already open when a migration ran `CREATE
        // INDEX` keeps planning queries as if the index did not exist — it
        // never re-plans against the new schema. That silently defeats an
        // index on the exact boot that introduces it (verified: the
        // migrating process full-scans `alert_sink_outbox`, every later
        // boot uses `idx_alert_sink_outbox_drain`), and it only heals when
        // the connection is recycled up to an hour later by `max_lifetime`.
        // Rebuilding the pool guarantees every connection post-dates the
        // schema it will be planning against.
        let pool = if Self::apply_schema(&pool).await? {
            pool.close().await;
            Self::build_pool(opts).await?
        } else {
            pool
        };
        Self::assign_recording_policy_revisions(&mut *pool.acquire().await?).await?;

        let startup_clip_high_water =
            sqlx::query_scalar("SELECT COALESCE(MAX(id), 0) FROM motion_clips")
                .fetch_one(&pool)
                .await?;
        Ok(Self {
            pool,
            delivery: Arc::default(),
            clip_operations: Arc::default(),
            startup_clip_high_water,
        })
    }

    /// SPEC-089 — persist a `recording_policy_revision` for every camera row
    /// saved without one (by an older build, or the TOML seed), so reads
    /// report one token until the policy changes instead of inventing one
    /// per read. A row that is not a JSON object is left as it is: this build
    /// cannot read it anyway ([`Store::list_readable_cameras`]).
    async fn assign_recording_policy_revisions(
        conn: &mut sqlx::SqliteConnection,
    ) -> Result<(), StoreError> {
        let rows = sqlx::query("SELECT id, config_json FROM cameras WHERE deleted = 0")
            .fetch_all(&mut *conn)
            .await?;
        for row in rows {
            let id: CameraId = row.try_get(0)?;
            let missing = row
                .try_get::<&str, _>(1)
                .ok()
                .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
                .and_then(|camera| {
                    camera.as_object().map(|camera| {
                        camera
                            .get("recording_policy_revision")
                            .and_then(serde_json::Value::as_str)
                            .is_none_or(str::is_empty)
                    })
                });
            if missing == Some(true) {
                sqlx::query(
                    "UPDATE cameras SET config_json = \
                     json_set(config_json, '$.recording_policy_revision', ?) WHERE id = ?",
                )
                .bind(new_recording_policy_revision())
                .bind(id)
                .execute(&mut *conn)
                .await?;
            }
        }
        Ok(())
    }

    async fn build_pool(opts: SqliteConnectOptions) -> Result<SqlitePool, StoreError> {
        Ok(SqlitePoolOptions::new()
            .max_connections(8)
            // Fail fast when the pool is saturated so callers can log/drop
            // work instead of waiting forever and cascading backpressure.
            .acquire_timeout(std::time::Duration::from_secs(30))
            // Periodically recycle idle/old connections to reduce the chance
            // of long-lived stale handles during sustained load.
            .idle_timeout(std::time::Duration::from_secs(300))
            .max_lifetime(std::time::Duration::from_secs(3600))
            .connect_with(opts)
            .await?)
    }

    /// Returns `true` when at least one migration was applied, meaning the
    /// schema changed underneath any connection that is already open.
    async fn apply_schema(pool: &SqlitePool) -> Result<bool, StoreError> {
        // Bootstrap the migrations table itself. Idempotent.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS schema_migrations (
                 id          TEXT PRIMARY KEY,
                 applied_at  TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP)
             )",
        )
        .execute(pool)
        .await?;

        // Backfill: if 0001's tables already exist (DB created before the
        // migrations table was introduced), record 0001 as applied so we
        // never try to re-run its idempotent CREATEs *and* don't trip
        // 0002's `ALTER TABLE events ADD COLUMN clip_id` twice.
        if Self::table_exists(pool, "cameras").await?
            && !Self::migration_applied(pool, "0001_initial").await?
        {
            sqlx::query("INSERT INTO schema_migrations (id) VALUES (?)")
                .bind("0001_initial")
                .execute(pool)
                .await?;
        }

        let mut applied_any = false;
        for (id, sql) in MIGRATIONS {
            if Self::migration_applied(pool, id).await? {
                continue;
            }
            // Some migrations (e.g. 0035's index build) take minutes on
            // a large DB; say so up front so it isn't read as a hang.
            info!(migration = %id, "applying schema migration");
            // A migration may opt out of the wrapping transaction so it
            // can perform a parent-table rebuild safely. The official
            // SQLite recipe for that requires `PRAGMA foreign_keys=OFF`
            // OUTSIDE any transaction (the pragma is a no-op inside
            // one), and DROP TABLE under foreign_keys=ON does an
            // implicit `DELETE FROM` that fires every `ON DELETE
            // CASCADE` referencing the table — silently nuking child
            // rows on upgrade. To opt out, place the literal marker
            // `-- nexus:no-transaction` somewhere in the file. The
            // migration is still atomic on success because we record
            // it in `schema_migrations` only after every statement
            // succeeded; on partial failure the operator restarts the
            // engine and the migration retries from the top.
            let no_tx = sql.contains("-- nexus:no-transaction");
            // Legacy, self-managed scripts contain only plain statements.
            if no_tx {
                // Run all statements on the SAME connection so the
                // file's `PRAGMA foreign_keys=OFF` (must be issued
                // outside any transaction) actually applies to every
                // subsequent statement. The migration body is
                // responsible for its own BEGIN/COMMIT and the
                // matching `PRAGMA foreign_keys=ON`.
                let mut conn = pool.acquire().await?;
                for stmt in strip_sql_line_comments(sql).split(';') {
                    let s = stmt.trim();
                    if s.is_empty() {
                        continue;
                    }
                    sqlx::query(s).execute(&mut *conn).await?;
                }
                sqlx::query("INSERT INTO schema_migrations (id) VALUES (?)")
                    .bind(*id)
                    .execute(&mut *conn)
                    .await?;
            } else {
                let mut tx = pool.begin().await?;
                // Let SQLite parse the script. A trigger body contains
                // semicolons that are not statement boundaries (0048).
                sqlx::Executor::execute(&mut *tx, *sql).await?;
                sqlx::query("INSERT INTO schema_migrations (id) VALUES (?)")
                    .bind(*id)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
            }
            info!(migration = %id, "applied schema migration");
            applied_any = true;
        }
        Ok(applied_any)
    }

    async fn migration_applied(pool: &SqlitePool, id: &str) -> Result<bool, StoreError> {
        let row: Option<(i64,)> = sqlx::query_as("SELECT 1 FROM schema_migrations WHERE id = ?")
            .bind(id)
            .fetch_optional(pool)
            .await?;
        Ok(row.is_some())
    }

    async fn table_exists(pool: &SqlitePool, name: &str) -> Result<bool, StoreError> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
                .bind(name)
                .fetch_optional(pool)
                .await?;
        Ok(row.is_some())
    }

    /// Seed cameras + rules from the TOML config — exactly once. The flag
    /// lives in `engine_state.seeded_from_toml`.
    pub async fn seed_from_config_if_empty(&self, cfg: &Config) -> Result<(), StoreError> {
        let row: Option<(String,)> = sqlx::query_as("SELECT value FROM engine_state WHERE key = ?")
            .bind(SEEDED_KEY)
            .fetch_optional(&self.pool)
            .await?;

        if row.is_some() {
            return Ok(());
        }

        let mut tx = self.pool.begin().await?;
        for cam in &cfg.cameras {
            let json = serde_json::to_string(cam)?;
            sqlx::query(
                "INSERT OR REPLACE INTO cameras (id, name, url, enabled, config_json)
                 SELECT ?1, ?2, ?3, ?4, ?5 WHERE ?1 NOT IN deleted_cameras",
            )
            .bind(cam.id)
            .bind(&cam.name)
            .bind(cam.ingest.url.to_string())
            .bind(cam.ingest.enabled as i64)
            .bind(&json)
            .execute(&mut *tx)
            .await?;
        }
        Self::assign_recording_policy_revisions(&mut tx).await?;
        for rule in &cfg.rules.inline {
            let json = serde_json::to_string(rule)?;
            sqlx::query(
                "INSERT OR REPLACE INTO rules (id, name, enabled, config_json) VALUES (?, ?, ?, ?)",
            )
            .bind(&rule.id)
            .bind(&rule.name)
            .bind(rule.enabled as i64)
            .bind(&json)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query("INSERT OR REPLACE INTO engine_state (key, value) VALUES (?, ?)")
            .bind(SEEDED_KEY)
            .bind(Utc::now().to_rfc3339())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        info!(
            cameras = cfg.cameras.len(),
            rules = cfg.rules.inline.len(),
            "store seeded"
        );
        Ok(())
    }

    pub async fn list_cameras(&self) -> Result<Vec<CameraConfig>, StoreError> {
        let rows = sqlx::query("SELECT config_json FROM cameras WHERE deleted = 0 ORDER BY id")
            .fetch_all(&self.pool)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let s: String = r.try_get(0)?;
            out.push(serde_json::from_str(&s)?);
        }
        Ok(out)
    }

    /// [`Store::list_cameras`], decoded row by row: the cameras this build
    /// can read, and the ids of the rows it cannot (one a newer release wrote
    /// with a value this build has no variant for, say), each logged.
    /// `list_cameras` fails on such a row. Boot, the reconciler, the health
    /// roll-up and a camera change's audit pre-state read with this, so that
    /// the other cameras run; a caller that must not drop a camera keeps
    /// `list_cameras`, as the cloud roster does, since a camera absent from
    /// it is removed cloud-side.
    pub async fn list_readable_cameras(
        &self,
    ) -> Result<(Vec<CameraConfig>, Vec<CameraId>), StoreError> {
        let rows = sqlx::query("SELECT id, config_json FROM cameras WHERE deleted = 0 ORDER BY id")
            .fetch_all(&self.pool)
            .await?;
        let mut readable = Vec::with_capacity(rows.len());
        let mut unreadable = Vec::new();
        for r in rows {
            let id: CameraId = r.get(0);
            let cam = r
                .try_get::<&str, _>(1)
                .map_err(StoreError::from)
                .and_then(|json| serde_json::from_str(json).map_err(StoreError::from));
            match cam {
                Ok(cam) => readable.push(cam),
                Err(e) => {
                    warn!(camera_id = id, error = %e, "store: this build cannot read the camera's row");
                    unreadable.push(id);
                }
            }
        }
        Ok((readable, unreadable))
    }

    /// The camera's configured name, or `None` when no camera has this
    /// id. Reads the `name` column, which every camera write keeps equal
    /// to `config_json`'s `name`, so one alert's lookup does not decode
    /// the camera's whole config.
    pub async fn camera_name(&self, id: CameraId) -> Result<Option<String>, StoreError> {
        let name = sqlx::query_scalar("SELECT name FROM cameras WHERE deleted = 0 AND id = ?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(name)
    }

    pub async fn upsert_camera(&self, cam: &CameraConfig) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        self.upsert_camera_tx(&mut tx, cam).await?;
        tx.commit().await?;
        Ok(())
    }

    /// M6 Phase 4 Step 4.1 — tx-aware upsert. Runs the same
    /// INSERT-OR-UPDATE as [`Store::upsert_camera`] inside a
    /// caller-supplied transaction so the handler can pair the
    /// domain mutation with an `audit_log` insert and commit them
    /// atomically. A failed commit rolls back both halves.
    pub async fn upsert_camera_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        cam: &CameraConfig,
    ) -> Result<(), StoreError> {
        let json = serde_json::to_string(cam)?;
        let result = sqlx::query(
            "INSERT INTO cameras (id, name, url, enabled, config_json) VALUES (?, ?, ?, ?, ?)
             ON CONFLICT(id) DO UPDATE SET name = excluded.name, url = excluded.url,
               enabled = excluded.enabled, config_json = excluded.config_json,
               updated_at = CURRENT_TIMESTAMP WHERE cameras.deleted = 0",
        )
        .bind(cam.id)
        .bind(&cam.name)
        .bind(cam.ingest.url.to_string())
        .bind(cam.ingest.enabled as i64)
        .bind(&json)
        .execute(&mut **tx)
        .await?;
        if result.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("camera {}", cam.id)));
        }
        Ok(())
    }

    /// INSERT a new camera, letting SQLite's `INTEGER PRIMARY
    /// KEY` rowid alias assign the id. Mutates `cam.id` to the
    /// assigned rowid and writes the updated JSON so the
    /// `config_json` blob carries the same id the row carries.
    /// Used by `POST /cameras` (operator-initiated create) where
    /// the caller has no way to invent a stable i64 id up front.
    pub async fn create_camera_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        cam: &mut CameraConfig,
    ) -> Result<(), StoreError> {
        // SPEC-089 — server-owned: a create keeps no revision it was sent.
        cam.behavior.recording_policy_revision = new_recording_policy_revision();
        // Insert with NULL id to trigger rowid auto-assignment.
        // `config_json` is provisionally serialised with whatever
        // id the caller passed in (usually 0) — we rewrite it
        // immediately after we learn the assigned rowid so the
        // JSON copy stays consistent with the column.
        let placeholder_json = serde_json::to_string(cam)?;
        let res = sqlx::query(
            "INSERT INTO cameras (id, name, url, enabled, config_json) \
             VALUES (NULL, ?, ?, ?, ?)",
        )
        .bind(&cam.name)
        .bind(cam.ingest.url.to_string())
        .bind(cam.ingest.enabled as i64)
        .bind(&placeholder_json)
        .execute(&mut **tx)
        .await?;
        let new_id = res.last_insert_rowid();
        cam.id = new_id;
        let json = serde_json::to_string(cam)?;
        sqlx::query("UPDATE cameras SET config_json = ? WHERE id = ?")
            .bind(&json)
            .bind(new_id)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    pub async fn delete_camera(&self, id: CameraId) -> Result<(), StoreError> {
        // IMMEDIATE: the SPEC-090 loss count reads before the first write.
        let mut tx = self.begin_tx().await?;
        self.delete_camera_tx(&mut tx, id).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Logically remove a camera in the caller's audit transaction. A
    /// duplicate delete returns false and cannot count a loss twice.
    pub async fn delete_camera_tx(
        &self,
        tx: &mut SqliteTx<'_>,
        id: CameraId,
    ) -> Result<bool, StoreError> {
        let changed = sqlx::query(
            "UPDATE cameras SET deleted = 1, enabled = 0, name = '', url = '', config_json = '{}'
              WHERE id = ? AND deleted = 0",
        )
        .bind(id)
        .execute(&mut **tx)
        .await?;
        if changed.rows_affected() == 0 {
            return Ok(false);
        }
        // SPEC-090 reads the physical rows before cleanup can remove
        // selection evidence. Receipts survive both commit and restart.
        self.record_camera_loss(tx, id).await?;
        sqlx::query("DELETE FROM speaker_cameras WHERE camera_id = ?")
            .bind(id)
            .execute(&mut **tx)
            .await?;
        // With no history, preserve immediate re-creation of this id.
        Self::finish_camera_delete(tx, id).await?;
        Ok(true)
    }

    async fn finish_camera_delete(tx: &mut SqliteTx<'_>, id: CameraId) -> Result<(), StoreError> {
        // Each probe uses an existing camera-leading index. Never allow
        // the final FK cascade to do the work of a missing batch.
        sqlx::query(
            "DELETE FROM cameras WHERE id = ?1 AND deleted = 1
               AND NOT EXISTS (SELECT 1 FROM motion_events WHERE camera_id = ?1)
               AND NOT EXISTS (SELECT 1 FROM events WHERE camera_id = ?1)
               AND NOT EXISTS (SELECT 1 FROM motion_clips WHERE camera_id = ?1)
               AND NOT EXISTS (SELECT 1 FROM alert_clips WHERE camera_id = ?1)
               AND NOT EXISTS (SELECT 1 FROM camera_visual_prompts WHERE camera_id = ?1)",
        )
        .bind(id)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Run at most one cleanup batch, returning false when idle.
    pub async fn cleanup_camera_batch(&self) -> Result<bool, StoreError> {
        // Never upgrade a read snapshot or hold a writer while idle.
        let Some(id): Option<CameraId> =
            sqlx::query_scalar(
                "SELECT id FROM deleted_cameras c WHERE
                    NOT EXISTS (SELECT 1 FROM motion_clips WHERE camera_id = c.id AND id IN pending_clip_deletions)
                    OR EXISTS (SELECT 1 FROM motion_clips WHERE camera_id = c.id AND id NOT IN pending_clip_deletions)
                    OR EXISTS (SELECT 1 FROM motion_events WHERE camera_id = c.id)
                    OR EXISTS (SELECT 1 FROM events WHERE camera_id = c.id)
                    OR EXISTS (SELECT 1 FROM alert_clips WHERE camera_id = c.id)
                    OR EXISTS (SELECT 1 FROM camera_visual_prompts WHERE camera_id = c.id)
                    OR EXISTS (SELECT 1 FROM motion_events WHERE clip_id IN
                        (SELECT id FROM motion_clips WHERE camera_id = c.id AND id NOT IN pending_clip_deletions))
                 ORDER BY id LIMIT 1",
            )
                .fetch_optional(&self.pool)
                .await?
        else {
            return Ok(false);
        };
        let mut tx = self.begin_tx().await?;
        let pending: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM deleted_cameras WHERE id = ?)")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        if !pending {
            // Another worker finished and the id may already be live again.
            return Ok(false);
        }

        // The remaining rows ARE the cursor. Each query probes an indexed
        // prefix, and the first non-empty batch commits on its own. Neither
        // crash recovery nor a retry needs to replay completed work.
        for statement in [
            "DELETE FROM motion_events WHERE id IN (
                 SELECT id FROM motion_events WHERE camera_id = ?1 LIMIT ?2)",
            // Bound both sides: one event can have many deliveries and
            // millions of events can have none. Use the same page for both.
            "DELETE FROM alert_sink_outbox WHERE id IN (
                 SELECT id FROM alert_sink_outbox WHERE event_id IN (
                     SELECT event_id FROM events WHERE camera_id = ?1
                      ORDER BY captured_at, rowid LIMIT ?2) LIMIT ?2)",
            "DELETE FROM events WHERE rowid IN (
                 SELECT rowid FROM events WHERE camera_id = ?1
                  ORDER BY captured_at, rowid LIMIT ?2)",
            // The schema permits mismatched camera and clip ids. Drain
            // these children too before deleting a clip, detaching another
            // camera's alerts instead of cascading through its outbox.
            "DELETE FROM motion_events WHERE id IN (
                 SELECT id FROM motion_events WHERE clip_id IN (
                     SELECT id FROM motion_clips WHERE camera_id = ?1 AND id NOT IN pending_clip_deletions
                      ORDER BY started_at, id LIMIT ?2) LIMIT ?2)",
            "UPDATE events SET clip_id = NULL WHERE rowid IN (
                 SELECT rowid FROM events WHERE clip_id IN (
                     SELECT id FROM motion_clips WHERE camera_id = ?1 AND id NOT IN pending_clip_deletions
                      ORDER BY started_at, id LIMIT ?2) LIMIT ?2)",
            "DELETE FROM motion_clips WHERE id IN (
                 SELECT id FROM motion_clips WHERE camera_id = ?1 AND id NOT IN pending_clip_deletions
                  ORDER BY started_at, id LIMIT ?2)",
            "UPDATE events SET alert_clip_id = NULL WHERE rowid IN (
                 SELECT rowid FROM events WHERE alert_clip_id IN (
                     SELECT id FROM alert_clips WHERE camera_id = ?1
                      ORDER BY started_at, id LIMIT ?2) LIMIT ?2)",
            "DELETE FROM alert_clips WHERE id IN (
                 SELECT id FROM alert_clips WHERE camera_id = ?1
                  ORDER BY started_at, id LIMIT ?2)",
            "DELETE FROM camera_visual_prompts WHERE rowid IN (
                 SELECT rowid FROM camera_visual_prompts WHERE camera_id = ?1 LIMIT ?2)",
        ] {
            if sqlx::query(statement)
                .bind(id)
                .bind(512_i64)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                > 0
            {
                tx.commit().await?;
                return Ok(true);
            }
        }
        Self::finish_camera_delete(&mut tx, id).await?;
        let remains: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM cameras WHERE id = ?)")
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(!remains)
    }

    pub async fn list_rules(&self) -> Result<Vec<RuleConfig>, StoreError> {
        let rows = sqlx::query("SELECT config_json FROM rules ORDER BY id")
            .fetch_all(&self.pool)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let s: String = r.get(0);
            out.push(serde_json::from_str(&s)?);
        }
        Ok(out)
    }

    pub async fn upsert_rule(&self, rule: &RuleConfig) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        self.upsert_rule_tx(&mut tx, rule).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Allocate the next unused `rule-<N>` id within the same tx
    /// the caller will use for the INSERT. Scans for ids that
    /// match the canonical auto-id format (`rule-<positive int>`),
    /// returns `rule-{max+1}` (or `rule-1` if no auto-id rule
    /// exists yet). Custom string ids that don't match the
    /// pattern are ignored — they live alongside auto-ids without
    /// pushing the sequence forward.
    ///
    /// Running this inside the same tx that performs the INSERT
    /// closes the race window: SQLite's default serialised txs
    /// are mutually exclusive on writes, so two concurrent
    /// `POST /rules` calls can't both see the same max and pick
    /// the same id.
    pub async fn next_rule_id_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    ) -> Result<String, StoreError> {
        // GLOB filters to numeric suffixes; CAST + ORDER BY DESC
        // picks the largest numerically (not lexicographically,
        // which would put `rule-9` after `rule-10`).
        let row = sqlx::query(
            "SELECT id FROM rules WHERE id GLOB 'rule-[0-9]*' \
             ORDER BY CAST(SUBSTR(id, 6) AS INTEGER) DESC LIMIT 1",
        )
        .fetch_optional(&mut **tx)
        .await?;
        let max_live: u64 = row
            .map(|r| {
                let id: String = r.get(0);
                id.strip_prefix("rule-").unwrap_or("").parse().unwrap_or(0)
            })
            .unwrap_or(0);
        // High-water mark: a deleted rule's id must never be reused
        // (`events.rule_id` has no FK). First use seeds from live rules and events.
        let hwm: u64 = sqlx::query_scalar::<_, Option<String>>(
            "SELECT value FROM engine_runtime_settings WHERE key = 'rule_id_hwm'",
        )
        .fetch_optional(&mut **tx)
        .await?
        .flatten()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
        // History: old alert events keep the id of a rule that may be gone
        // (or was written with an explicit id, which never raises the mark).
        let max_event: u64 = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT MAX(CAST(SUBSTR(rule_id, 6) AS INTEGER)) FROM events \
             WHERE rule_id GLOB 'rule-[0-9]*'",
        )
        .fetch_one(&mut **tx)
        .await?
        .map_or(0, |n| n.max(0) as u64);
        // Audit: a rule deleted before it ever alerted leaves no event row.
        let max_audit: u64 = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT MAX(CAST(SUBSTR(resource_id, 6) AS INTEGER)) FROM audit_log \
             WHERE resource_kind = 'rule' AND resource_id GLOB 'rule-[0-9]*'",
        )
        .fetch_one(&mut **tx)
        .await?
        .map_or(0, |n| n.max(0) as u64);
        let next = hwm
            .max(max_live)
            .max(max_event)
            .max(max_audit)
            .saturating_add(1);
        self.write_runtime_setting_tx(tx, "rule_id_hwm", Some(&next.to_string()))
            .await?;
        Ok(format!("rule-{next}"))
    }

    /// M6 Phase 4 Step 4.1 — tx-aware upsert. See
    /// [`Store::upsert_camera_tx`] for the tx-merge rationale.
    pub async fn upsert_rule_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        rule: &RuleConfig,
    ) -> Result<(), StoreError> {
        let json = serde_json::to_string(rule)?;
        sqlx::query(
            "INSERT INTO rules (id, name, enabled, config_json) VALUES (?, ?, ?, ?)
             ON CONFLICT(id) DO UPDATE SET name = excluded.name,
               enabled = excluded.enabled, config_json = excluded.config_json,
               updated_at = CURRENT_TIMESTAMP",
        )
        .bind(&rule.id)
        .bind(&rule.name)
        .bind(rule.enabled as i64)
        .bind(&json)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    pub async fn delete_rule(&self, id: &RuleId) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        self.delete_rule_tx(&mut tx, id).await?;
        tx.commit().await?;
        Ok(())
    }

    /// M6 Phase 4 Step 4.1 — tx-aware delete. See
    /// [`Store::upsert_camera_tx`] for the tx-merge rationale.
    pub async fn delete_rule_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        id: &RuleId,
    ) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM rules WHERE id = ?")
            .bind(id)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// Legacy 4-arg audit-write retained as a shim while we
    /// migrate every M2/M5/M7 call site to the M6 audit API.
    /// Translates the old `(actor, action, resource, diff)`
    /// shape into a [`NewAuditEntry`] and inserts via
    /// [`Store::record_audit_event_standalone`] so the row
    /// satisfies the M6 schema's CHECK constraints. Once
    /// Phase 2 Step 2.5 ships (`require_role` extractor that
    /// puts the session on the request), every handler will
    /// build its own `NewAuditEntry` with real `actor_kind` +
    /// `actor_id` + `ip` + `user_agent`, and this shim goes
    /// away.
    ///
    /// Compatibility choices baked in:
    ///
    /// * `actor` is denormalised into `actor_label`. The string
    ///   `"api"` / `"ui"` / `"discovery"` that today's callers
    ///   pass in is not a real user; it identifies the engine
    ///   subsystem that initiated the write. We tag it as
    ///   [`AuditActorKind::System`] so the M6 dashboards don't
    ///   surface these rows as if a human did them.
    /// * `resource` is split on the first `/` so the existing
    ///   `"admin/delivery"` and `"camera/abc"` strings populate
    ///   `(resource_kind, resource_id)` cleanly. A bare
    ///   `"runtime"` becomes `(resource_kind = "runtime",
    ///   resource_id = None)`.
    /// * `diff` lands in `after_json` (the legacy callers only
    ///   call this on the success path, post-write).
    /// * `outcome` is always `Success` — the legacy callers
    ///   bail with `?` on the audit insert as a non-fatal step
    ///   that runs after the actual mutation already committed.
    pub async fn write_audit(
        &self,
        actor: &str,
        action: &str,
        resource: &str,
        diff: &serde_json::Value,
    ) -> Result<(), StoreError> {
        let (resource_kind, resource_id) = match resource.split_once('/') {
            Some((kind, id)) if !id.is_empty() => (Some(kind), Some(id)),
            _ => (Some(resource), None),
        };
        let diff_str = diff.to_string();
        let entry = crate::audit::NewAuditEntry {
            actor_kind: Some(crate::audit::AuditActorKind::System),
            actor_label: actor,
            action,
            resource_kind,
            resource_id,
            after_json: Some(diff_str.as_str()),
            outcome: crate::audit::AuditOutcome::Success,
            ..Default::default()
        };
        self.record_audit_event_standalone(&entry).await?;
        Ok(())
    }

    /// Stub — wired in M3. The intent is `ATTACH '...analytics.duckdb' AS analytics`
    /// for cross-engine queries from the events table.
    pub async fn attach_duckdb(&self, _cfg: &StoreConfig) -> Result<(), StoreError> {
        Err(StoreError::Unimplemented("duckdb attach (M3)"))
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// Phase 7.0a — produce a **secret-scrubbed** copy of the live
    /// SQLite state DB as a self-contained `.sqlite` byte buffer for the
    /// diagnostics bundle (operator `include_sqlite` opt-in).
    ///
    /// The returned bytes carry NO mTLS client key, camera credential,
    /// alert-sink secret, storage-backend token, local-user password
    /// hash, or refresh token — every secret-bearing table is dropped
    /// and every secret column is redacted by an allowlist that is
    /// fail-closed against future migrations. See
    /// [`crate::diag_snapshot`] for the exact policy.
    pub async fn export_scrubbed_snapshot(&self) -> Result<Vec<u8>, StoreError> {
        crate::diag_snapshot::export_scrubbed_snapshot(&self.pool).await
    }
}

#[async_trait]
impl EventStore for Store {
    async fn record_event(&self, event: &AlertEvent) -> Result<(), StoreError> {
        let payload = serde_json::to_string(event)?;
        sqlx::query(
            "INSERT INTO events (event_id, camera_id, rule_id, track_id, label,
                                 severity, frame_id, captured_at, trace_id, payload_json)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(event.event_id.to_string())
        .bind(event.camera_id)
        .bind(&event.rule_id)
        .bind(event.track_id.map(|t| t as i64))
        .bind(&event.label)
        .bind(severity_str(event.severity))
        .bind(event.frame_id as i64)
        .bind(event.captured_at.to_rfc3339())
        .bind(&event.trace_id)
        .bind(&payload)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_recent_events(&self, limit: i64) -> Result<Vec<AlertEvent>, StoreError> {
        let rows =
            sqlx::query("SELECT payload_json FROM active_events ORDER BY captured_at DESC LIMIT ?")
                .bind(limit)
                .fetch_all(&self.pool)
                .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let s: String = r.get(0);
            out.push(serde_json::from_str(&s)?);
        }
        Ok(out)
    }
}

fn severity_str(s: nexus_types::Severity) -> &'static str {
    match s {
        nexus_types::Severity::Low => "low",
        nexus_types::Severity::Medium => "medium",
        nexus_types::Severity::High => "high",
        nexus_types::Severity::Critical => "critical",
    }
}

// ---------------------------------------------------------------------------
// M7 alert delivery — outbox writes.
//
// `record_event_and_enqueue` is the crash-safe enqueue API: the
// `events` row and every `alert_sink_outbox` row land in the same
// `sqlx::Transaction`, so a power loss between the two cannot leave
// a half-enqueued alert. The dispatcher uses the rest of the
// helpers in this block (drain + mark_*) to advance rows through
// the state machine described in `src/outbox.rs`.
// ---------------------------------------------------------------------------

impl Store {
    /// Re-hydrate an `AlertEvent` by id. Returns `None` when the
    /// event row is missing (most likely because a clip eviction
    /// cascaded through `events.clip_id`). The dispatcher uses
    /// this to load the alert payload referenced by each
    /// `alert_sink_outbox.event_id` row.
    pub async fn get_event(&self, event_id: &str) -> Result<Option<AlertEvent>, StoreError> {
        let row = sqlx::query("SELECT payload_json FROM active_events WHERE event_id = ?")
            .bind(event_id)
            .fetch_optional(&self.pool)
            .await?;
        match row {
            None => Ok(None),
            Some(r) => {
                let s: String = r.get(0);
                Ok(Some(serde_json::from_str(&s)?))
            }
        }
    }

    /// Delete a clip the recorder failed (empty, or under the minimum
    /// duration) WITHOUT taking its alerts with it. Unlike
    /// [`Self::cascade_delete_clip_metadata`] — eviction of real
    /// footage — the alerts linked to a failed clip are still real
    /// alerts, so they are detached (`clip_id = NULL`) in the same
    /// transaction before the row goes; otherwise `events.clip_id`'s
    /// CASCADE (0003) would delete them and, through
    /// `alert_sink_outbox.event_id`, their undelivered outbox rows.
    /// The clip row itself is gone, so it is never cold-replicated or
    /// announced.
    pub async fn discard_clip_metadata(&self, clip_id: ClipId) -> Result<(), StoreError> {
        let mut tx = self.begin_tx().await?;
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM active_motion_clips WHERE id = ?)")
                .bind(clip_id)
                .fetch_one(&mut *tx)
                .await?;
        if !exists {
            return Err(StoreError::NotFound(format!("motion_clip id={clip_id}")));
        }
        self.prepare_clip_deletion_tx(&mut tx, clip_id, ClipDeletionReason::RecorderDiscard)
            .await?;
        sqlx::query("UPDATE events SET clip_id = NULL WHERE clip_id = ?")
            .bind(clip_id)
            .execute(&mut *tx)
            .await?;
        let res = sqlx::query("DELETE FROM motion_clips WHERE id = ?")
            .bind(clip_id)
            .execute(&mut *tx)
            .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("motion_clip id={clip_id}")));
        }
        tx.commit().await?;
        Ok(())
    }

    /// Given candidate event ids parsed from snapshot filenames on
    /// disk, return the subset that still have an `events` row. The
    /// storage-safety snapshot sweep deletes the complement — a
    /// `<event_id>.jpg` whose event was cascade-deleted (e.g. by a
    /// motion-clip eviction) is dead weight and safe to reclaim under
    /// disk pressure. Chunked to stay under SQLite's bound-variable
    /// limit.
    pub async fn existing_event_ids(
        &self,
        candidates: &[String],
    ) -> Result<std::collections::HashSet<String>, StoreError> {
        let mut out = std::collections::HashSet::new();
        for chunk in candidates.chunks(500) {
            if chunk.is_empty() {
                continue;
            }
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql =
                format!("SELECT event_id FROM active_events WHERE event_id IN ({placeholders})");
            let mut q = sqlx::query(&sql);
            for id in chunk {
                q = q.bind(id);
            }
            for row in q.fetch_all(&self.pool).await? {
                out.insert(row.get::<String, _>(0));
            }
        }
        Ok(out)
    }

    /// Force a WAL checkpoint in TRUNCATE mode so freed pages are
    /// handed back to the filesystem and the `-wal` sidecar returns to
    /// zero length. Best-effort: a busy checkpoint (a reader holding an
    /// older snapshot) is not an error — the next call retries. Unlike
    /// `VACUUM` it needs no scratch space, so it is safe to run when
    /// the disk is already tight. Called by the storage-safety ladder
    /// under disk pressure.
    pub async fn checkpoint_wal_truncate(&self) -> Result<(), StoreError> {
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Read the `alerted` classification of a recorded event
    /// (M-Event-Audit). `Some(true)` = promoted to an alert;
    /// `Some(false)` = audit-only (off-schedule / suppressed);
    /// `None` = no such event row. Backs the local admin API's
    /// events/alerts split.
    pub async fn event_alerted(&self, event_id: &str) -> Result<Option<bool>, StoreError> {
        let row = sqlx::query("SELECT alerted FROM active_events WHERE event_id = ?")
            .bind(event_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| {
            let a: i64 = r.get(0);
            a != 0
        }))
    }

    /// List recent events (newest first) paired with their
    /// M-Event-Audit `alerted` classification. `only_alerted`:
    /// `Some(true)` = the alert queue, `Some(false)` = audit-only
    /// (off-schedule matches), `None` = the full event audit. Backs the
    /// local admin API's Events / Alerts split.
    pub async fn list_recent_events_with_alerted(
        &self,
        limit: i64,
        only_alerted: Option<bool>,
    ) -> Result<Vec<(AlertEvent, bool)>, StoreError> {
        let rows = match only_alerted {
            Some(a) => {
                sqlx::query(
                    "SELECT payload_json, alerted FROM active_events
                      WHERE alerted = ? ORDER BY captured_at DESC LIMIT ?",
                )
                .bind(i64::from(a))
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query(
                    "SELECT payload_json, alerted FROM active_events
                      ORDER BY captured_at DESC LIMIT ?",
                )
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
        };
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let s: String = r.get(0);
            let alerted: i64 = r.get(1);
            out.push((serde_json::from_str(&s)?, alerted != 0));
        }
        Ok(out)
    }

    /// Insert an `AlertEvent` AND one `alert_sink_outbox` row per
    /// `sink_id`, treating the event as an alert (`alerted = true`).
    ///
    /// Thin wrapper over [`Self::record_event_and_enqueue_classified`]
    /// for callers that don't schedule-classify (tests + the dev
    /// test-injection endpoint). Real rule-fire recording in the
    /// supervisor calls the classified form with the M-Event-Audit
    /// delivery verdict.
    pub async fn record_event_and_enqueue(
        &self,
        event: &AlertEvent,
        sink_ids: &[&str],
    ) -> Result<(), StoreError> {
        self.record_event_and_enqueue_classified(event, sink_ids, true)
            .await
    }

    /// Insert an `AlertEvent` AND one `alert_sink_outbox` row per
    /// `sink_id` in a single transaction. If `sink_ids` is empty the
    /// behaviour is identical to `EventStore::record_event` (the
    /// event still lands; nothing is enqueued).
    ///
    /// `alerted` (M-Event-Audit) classifies the row: `true` when the
    /// match fell within the active delivery cascade
    /// (`CascadingPolicy::would_deliver`) and was promoted to an alert,
    /// `false` for an audit-only off-schedule match. It never gates the
    /// write — the `events` row lands either way.
    ///
    /// On any failure (including a `UNIQUE (event_id, sink_id)`
    /// violation from a duplicate enqueue) the entire transaction
    /// rolls back — neither the event nor any outbox row survives.
    pub async fn record_event_and_enqueue_classified(
        &self,
        event: &AlertEvent,
        sink_ids: &[&str],
        alerted: bool,
    ) -> Result<(), StoreError> {
        let payload = serde_json::to_string(event)?;
        let mut tx = self.pool.begin().await?;

        sqlx::query(
            "INSERT INTO events (event_id, camera_id, rule_id, track_id, label,
                                 severity, frame_id, captured_at, trace_id, payload_json, alerted)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(event.event_id.to_string())
        .bind(event.camera_id)
        .bind(&event.rule_id)
        .bind(event.track_id.map(|t| t as i64))
        .bind(&event.label)
        .bind(severity_str(event.severity))
        .bind(event.frame_id as i64)
        .bind(event.captured_at.to_rfc3339())
        .bind(&event.trace_id)
        .bind(&payload)
        .bind(i64::from(alerted))
        .execute(&mut *tx)
        .await?;

        let event_id_str = event.event_id.to_string();
        for sink_id in sink_ids {
            sqlx::query(
                "INSERT INTO alert_sink_outbox (event_id, sink_id, status)
                 VALUES (?, ?, 'pending')",
            )
            .bind(&event_id_str)
            .bind(*sink_id)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    /// Dispatcher drain query. Returns up to `limit` rows that are
    /// `pending` AND whose `next_attempt_at` is either NULL (fresh
    /// row, never tried) or `<= now`. Ordered by `id` ASC so the
    /// oldest enqueued row goes first.
    pub async fn outbox_pending(&self, limit: i64) -> Result<Vec<OutboxRow>, StoreError> {
        let now = Utc::now().to_rfc3339();
        // INDEXED BY pins the plan: without it the planner's choice between
        // the partial drain index and a rowid-order table scan varies by
        // SQLite build, and the scan reads every terminal row on every tick.
        let rows = sqlx::query(
            "SELECT id, event_id, sink_id, status, attempts, next_attempt_at,
                    last_error, suppression_reason, created_at, delivered_at
               FROM alert_sink_outbox INDEXED BY idx_alert_sink_outbox_drain
              WHERE status = 'pending'
                AND NOT EXISTS (SELECT 1 FROM events e WHERE e.event_id = alert_sink_outbox.event_id
                                AND (e.camera_id IN deleted_cameras OR e.clip_id IN pending_clip_deletions))
                AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
              ORDER BY id ASC
              LIMIT ?",
        )
        .bind(&now)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter().map(outbox_row_from_sql).collect()
    }

    /// Durable outbox depth: rows still awaiting delivery (`pending`,
    /// plus `failed` — the one non-terminal state besides `pending`,
    /// per the state machine in `outbox.rs`), not the count of rows
    /// ever enqueued. Mirrors the same `('pending', 'failed')` filter
    /// `Store::alert_clip_pending_deliveries` already uses to decide a
    /// clip has outstanding work.
    pub async fn outbox_queued_count(&self) -> Result<i64, StoreError> {
        let row =
            sqlx::query("SELECT COUNT(*) FROM active_outbox WHERE status IN ('pending', 'failed')")
                .fetch_one(&self.pool)
                .await?;
        Ok(row.get::<i64, _>(0))
    }

    /// Every outbox row for a given event — powers the per-event
    /// delivery badge view in the admin UI.
    pub async fn outbox_for_event(&self, event_id: &str) -> Result<Vec<OutboxRow>, StoreError> {
        let rows = sqlx::query(
            "SELECT id, event_id, sink_id, status, attempts, next_attempt_at,
                    last_error, suppression_reason, created_at, delivered_at
               FROM active_outbox
              WHERE event_id = ?
              ORDER BY id ASC",
        )
        .bind(event_id)
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter().map(outbox_row_from_sql).collect()
    }

    /// Aggregate outbox status counts per `sink_id` over the rows
    /// whose `created_at >= since`. Powers
    /// `GET /api/v1/admin/sinks/health`: the admin handler calls
    /// this twice (1h + 24h windows) and zips the result with the
    /// `SinkRegistry::ids()` set so the UI gets a card per
    /// configured sink — including configured-but-quiet ones that
    /// don't appear in the outbox at all.
    ///
    /// Sink IDs that exist in the outbox but no longer in the
    /// registry (e.g. the operator deleted the sink) are still
    /// returned so the UI can show their historical state and
    /// surface the orphan rows for cleanup.
    pub async fn outbox_counts_since(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<OutboxSinkCounts>, StoreError> {
        let rows = sqlx::query(
            "SELECT sink_id,
                    SUM(CASE WHEN status = 'sent'       THEN 1 ELSE 0 END) AS sent,
                    SUM(CASE WHEN status = 'failed'     THEN 1 ELSE 0 END) AS failed,
                    SUM(CASE WHEN status = 'dead'       THEN 1 ELSE 0 END) AS dead,
                    SUM(CASE WHEN status = 'suppressed' THEN 1 ELSE 0 END) AS suppressed,
                    SUM(CASE WHEN status = 'pending'    THEN 1 ELSE 0 END) AS pending
               FROM active_outbox
              WHERE created_at >= ?
              GROUP BY sink_id
              ORDER BY sink_id ASC",
        )
        .bind(since.to_rfc3339())
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| OutboxSinkCounts {
                sink_id: r.get("sink_id"),
                sent: r.try_get("sent").unwrap_or(0),
                failed: r.try_get("failed").unwrap_or(0),
                dead: r.try_get("dead").unwrap_or(0),
                suppressed: r.try_get("suppressed").unwrap_or(0),
                pending: r.try_get("pending").unwrap_or(0),
            })
            .collect())
    }

    /// Terminal success: `status='sent'`, stamp `delivered_at`,
    /// increment `attempts`.
    pub async fn outbox_mark_sent(&self, id: i64) -> Result<(), StoreError> {
        let now = Utc::now().to_rfc3339();
        sqlx::query(
            "UPDATE alert_sink_outbox
                SET status = 'sent',
                    attempts = attempts + 1,
                    delivered_at = ?,
                    last_error = NULL
              WHERE id = ?",
        )
        .bind(&now)
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Non-terminal failure: bump `attempts`, record `last_error`,
    /// schedule the next retry. Status flips back to `'pending'` so
    /// the next `outbox_pending` sweep that finds it past
    /// `next_attempt_at` picks it up.
    pub async fn outbox_mark_failed(
        &self,
        id: i64,
        last_error: &str,
        next_attempt_at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE alert_sink_outbox
                SET status = 'pending',
                    attempts = attempts + 1,
                    last_error = ?,
                    next_attempt_at = ?
              WHERE id = ?",
        )
        .bind(last_error)
        .bind(next_attempt_at.to_rfc3339())
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Non-terminal **wait**: reschedule the row without bumping
    /// `attempts`.
    ///
    /// Used when the dispatcher defers a row because a local artifact
    /// (clip link, alert-clip build, recorder flush) isn't ready yet.
    /// Like [`Self::outbox_mark_suppressed`], `attempts` is NOT bumped
    /// because no `deliver()` call happened — the retry budget exists
    /// to bound *delivery* failures, and waiting on our own pipeline
    /// must not consume it. The wait is bounded by the caller's
    /// wall-clock grace window, not by `MAX_ATTEMPTS`.
    pub async fn outbox_mark_waiting(
        &self,
        id: i64,
        last_error: &str,
        next_attempt_at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE alert_sink_outbox
                SET status = 'pending',
                    last_error = ?,
                    next_attempt_at = ?
              WHERE id = ?",
        )
        .bind(last_error)
        .bind(next_attempt_at.to_rfc3339())
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Terminal failure after exhausting retries.
    pub async fn outbox_mark_dead(&self, id: i64, last_error: &str) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE alert_sink_outbox
                SET status = 'dead',
                    attempts = attempts + 1,
                    last_error = ?,
                    next_attempt_at = NULL
              WHERE id = ?",
        )
        .bind(last_error)
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Terminal suppression — never attempted (or never re-attempted).
    /// `attempts` is NOT bumped because no `deliver()` call happened.
    pub async fn outbox_mark_suppressed(
        &self,
        id: i64,
        reason: SuppressionReason,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE alert_sink_outbox
                SET status = 'suppressed',
                    suppression_reason = ?,
                    next_attempt_at = NULL,
                    last_error = NULL
              WHERE id = ?",
        )
        .bind(reason.as_str())
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Retention sweeper: hard-delete **terminal** outbox rows older
    /// than `cutoff`, bounded by `limit`. Returns the number deleted.
    ///
    /// The outbox is an append-only delivery ledger and nothing ever
    /// trimmed it, so on a busy site it grows without bound — a
    /// 29-camera box accumulated ~82 k rows in eleven days. The rows
    /// are small, but the table backs the dispatcher's hot
    /// `outbox_pending` sweep every second, so unbounded growth is a
    /// slow, silent tax on every tick.
    ///
    /// Only `sent` / `suppressed` / `dead` rows are eligible:
    /// `pending` rows are live work and must never be swept out from
    /// under the dispatcher, however old they look.
    ///
    /// Both sides of the age test go through `datetime()` because
    /// `created_at` is written by the column's `DEFAULT
    /// (CURRENT_TIMESTAMP)`, which yields SQLite's space-separated
    /// `YYYY-MM-DD HH:MM:SS`, while every other timestamp we bind is
    /// RFC3339. A raw string compare between the two formats agrees on
    /// the date but diverges on the boundary day (`' ' < 'T'`), which
    /// would delete same-day rows that are actually inside the
    /// horizon. Normalising costs the index on this once-a-day,
    /// batch-bounded DELETE — worth it for a correct cutoff.
    pub async fn prune_outbox_terminal_older_than(
        &self,
        cutoff: DateTime<Utc>,
        limit: i64,
    ) -> Result<u64, StoreError> {
        let res = sqlx::query(
            "DELETE FROM alert_sink_outbox
              WHERE id IN (
                    SELECT id FROM alert_sink_outbox
                     WHERE status IN ('sent', 'suppressed', 'dead')
                       AND datetime(created_at) < datetime(?)
                     LIMIT ?
              )",
        )
        .bind(cutoff.to_rfc3339())
        .bind(limit)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    // ---- M7 Step 5: delivery_settings + per-rule policy ----

    /// Read the singleton `delivery_settings` row.
    ///
    /// The migration seeds row id=1 at install time so this always
    /// returns `Ok(DeliverySettings)` — callers never have to
    /// handle a "missing row" case. The schedule blob is parsed
    /// eagerly: a malformed `schedule_json` is reported as a
    /// `Decode` error so the engine refuses to boot rather than
    /// silently dropping the schedule and over-delivering.
    pub async fn delivery_settings_get(&self) -> Result<DeliverySettings, StoreError> {
        let row = sqlx::query(
            "SELECT enabled, schedule_json, timezone, attach_alert_clip, override_json, updated_at
               FROM delivery_settings WHERE id = 1",
        )
        .fetch_one(&self.pool)
        .await?;
        let enabled: i64 = row.get("enabled");
        let schedule_json: Option<String> = row.try_get("schedule_json")?;
        let timezone: String = row.get("timezone");
        let attach_alert_clip: i64 = row.get("attach_alert_clip");
        let override_json: Option<String> = row.try_get("override_json")?;
        let updated_at_str: String = row.get("updated_at");
        let schedule = match schedule_json {
            Some(s) if !s.is_empty() => Some(serde_json::from_str::<DeliverySchedule>(&s)?),
            _ => None,
        };
        Ok(DeliverySettings {
            enabled: enabled != 0,
            schedule,
            timezone,
            attach_alert_clip: attach_alert_clip != 0,
            delivery_override: override_json
                .map(|s| serde_json::from_str(&s))
                .transpose()?,
            updated_at: parse_sqlite_timestamp(&updated_at_str)?,
        })
    }

    /// Upsert the singleton `delivery_settings` row. The caller is
    /// expected to publish `delivery.settings.changed` on the bus
    /// after a successful write so the dispatcher's cached
    /// `ArcSwap<DeliverySettings>` picks up the change without a
    /// restart.
    ///
    /// Validation: the schedule shape (7 × 48) is checked here;
    /// the timezone string is NOT parsed at the store boundary —
    /// the policy layer resolves it via `chrono-tz` and falls back
    /// to UTC with a warn! on an unknown name (so a typo can't
    /// brick delivery globally).
    pub async fn delivery_settings_put(
        &self,
        settings: &DeliverySettings,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        self.delivery_settings_put_tx(&mut tx, settings).await?;
        tx.commit().await?;
        Ok(())
    }

    /// M6 Phase 4 Step 4.1 — tx-aware put. See
    /// [`Store::upsert_camera_tx`] for the tx-merge rationale.
    pub async fn delivery_settings_put_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        settings: &DeliverySettings,
    ) -> Result<(), StoreError> {
        if let Some(s) = &settings.schedule {
            s.validate()
                .map_err(|e| StoreError::Decode(e.to_string()))?;
        }
        let schedule_json = match &settings.schedule {
            Some(s) => Some(serde_json::to_string(s)?),
            None => None,
        };
        sqlx::query(
            "UPDATE delivery_settings
                SET enabled = ?,
                    schedule_json = ?,
                    timezone = ?,
                    attach_alert_clip = ?,
                    override_json = ?,
                    updated_at = ?
              WHERE id = 1",
        )
        .bind(settings.enabled as i64)
        .bind(schedule_json)
        .bind(&settings.timezone)
        .bind(settings.attach_alert_clip as i64)
        .bind(
            settings
                .delivery_override
                .map(|o| serde_json::to_string(&o))
                .transpose()?,
        )
        .bind(Utc::now().to_rfc3339())
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Read the per-rule delivery policy override. Returns
    /// `Ok(None)` when the rule inherits the global settings
    /// (NULL `delivery_policy_json`), or when the rule id itself
    /// doesn't exist. The dispatcher treats both cases as
    /// "inherit global" so the missing-rule case is benign — an
    /// outbox row whose rule has since been deleted resolves
    /// against the global settings on its way to `dead`.
    pub async fn rule_delivery_policy_get(
        &self,
        rule_id: &RuleId,
    ) -> Result<Option<RuleDeliveryPolicy>, StoreError> {
        let row = sqlx::query("SELECT delivery_policy_json FROM rules WHERE id = ?")
            .bind(rule_id)
            .fetch_optional(&self.pool)
            .await?;
        let Some(row) = row else { return Ok(None) };
        let blob: Option<String> = row.try_get("delivery_policy_json")?;
        match blob {
            Some(s) if !s.is_empty() => Ok(Some(serde_json::from_str::<RuleDeliveryPolicy>(&s)?)),
            _ => Ok(None),
        }
    }

    /// Load every rule's policy override at once. Used by the
    /// dispatcher's cache hydration at boot and on each
    /// `rule.delivery_policy.changed` bus signal. Rules with a
    /// NULL `delivery_policy_json` are omitted from the map
    /// (inheriting global is the implicit default).
    pub async fn rule_delivery_policies_all(
        &self,
    ) -> Result<std::collections::HashMap<RuleId, RuleDeliveryPolicy>, StoreError> {
        let rows = sqlx::query("SELECT id, delivery_policy_json FROM rules")
            .fetch_all(&self.pool)
            .await?;
        let mut out = std::collections::HashMap::with_capacity(rows.len());
        for r in rows {
            let id: String = r.get("id");
            let blob: Option<String> = r.try_get("delivery_policy_json")?;
            if let Some(s) = blob {
                if !s.is_empty() {
                    let p: RuleDeliveryPolicy = serde_json::from_str(&s)?;
                    out.insert(id, p);
                }
            }
        }
        Ok(out)
    }

    /// Set or clear the per-rule policy. Passing `None` clears the
    /// override (the rule reverts to inheriting global). Caller is
    /// expected to publish `rule.delivery_policy.changed` on the
    /// bus after a successful write.
    ///
    /// Returns `NotFound` if the rule id doesn't exist — the API
    /// surfaces this as 404, never as a silent no-op.
    pub async fn rule_delivery_policy_put(
        &self,
        rule_id: &RuleId,
        policy: Option<&RuleDeliveryPolicy>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        self.rule_delivery_policy_put_tx(&mut tx, rule_id, policy)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// M6 Phase 4 Step 4.1 — tx-aware put. See
    /// [`Store::upsert_camera_tx`] for the tx-merge rationale.
    pub async fn rule_delivery_policy_put_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        rule_id: &RuleId,
        policy: Option<&RuleDeliveryPolicy>,
    ) -> Result<(), StoreError> {
        if let Some(p) = policy {
            if let Some(s) = &p.schedule {
                s.validate()
                    .map_err(|e| StoreError::Decode(e.to_string()))?;
            }
        }
        let blob = match policy {
            Some(p) => Some(serde_json::to_string(p)?),
            None => None,
        };
        let res = sqlx::query(
            "UPDATE rules
                SET delivery_policy_json = ?,
                    updated_at = CURRENT_TIMESTAMP
              WHERE id = ?",
        )
        .bind(blob)
        .bind(rule_id)
        .execute(&mut **tx)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StoreError::NotFound(format!("rule {rule_id:?}")));
        }
        Ok(())
    }

    /// M6 Phase 4 Step 4.1 — open a new transaction on the
    /// underlying pool. Admin handlers use this to bracket a
    /// domain mutation + audit-log insert in one tx so a crash
    /// between the two cannot leave them out of sync.
    pub async fn begin_tx(&self) -> Result<sqlx::Transaction<'_, sqlx::Sqlite>, StoreError> {
        // IMMEDIATE takes the write lock up front: a deferred tx that read
        // before a concurrent commit cannot upgrade (SQLITE_BUSY_SNAPSHOT, 517,
        // never retried by the busy timeout). BUG-334.
        Ok(self.pool.begin_with("BEGIN IMMEDIATE").await?)
    }

    /// M6 Phase 4 Step 4.1 — commit a transaction opened via
    /// [`Store::begin_tx`]. Lifted out as an associated
    /// function so downstream crates (notably `nexus-engine`,
    /// which does not depend on `sqlx` outside dev-deps) can
    /// finalise a tx without having to name `sqlx::Error`.
    pub async fn commit_tx(tx: sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<(), StoreError> {
        tx.commit().await?;
        Ok(())
    }
}

/// Hydrate an `alert_sink_outbox` row out of the generic SQL row.
/// Centralised so every helper above shares the same column-decode
/// logic — and so adding a column only requires one edit here.
fn outbox_row_from_sql(r: sqlx::sqlite::SqliteRow) -> Result<OutboxRow, StoreError> {
    let status_str: String = r.get("status");
    let status = OutboxStatus::try_from(status_str.as_str()).map_err(StoreError::Decode)?;

    let suppression_reason = match r.try_get::<Option<String>, _>("suppression_reason")? {
        Some(s) => Some(SuppressionReason::try_from(s.as_str()).map_err(StoreError::Decode)?),
        None => None,
    };

    let next_attempt_at =
        parse_optional_rfc3339(r.try_get::<Option<String>, _>("next_attempt_at")?)?;
    let delivered_at = parse_optional_rfc3339(r.try_get::<Option<String>, _>("delivered_at")?)?;
    let created_at_str: String = r.get("created_at");
    let created_at = parse_sqlite_timestamp(&created_at_str)?;

    Ok(OutboxRow {
        id: r.get::<i64, _>("id"),
        event_id: r.get("event_id"),
        sink_id: r.get("sink_id"),
        status,
        attempts: r.get::<i64, _>("attempts"),
        next_attempt_at,
        last_error: r.try_get::<Option<String>, _>("last_error")?,
        suppression_reason,
        created_at,
        delivered_at,
    })
}

fn parse_optional_rfc3339(s: Option<String>) -> Result<Option<DateTime<Utc>>, StoreError> {
    match s {
        Some(s) => Ok(Some(parse_sqlite_timestamp(&s)?)),
        None => Ok(None),
    }
}

/// Accept either RFC-3339 (our explicit binds) or the
/// `CURRENT_TIMESTAMP` shape SQLite emits for the `created_at`
/// default: `YYYY-MM-DD HH:MM:SS`.
fn parse_sqlite_timestamp(s: &str) -> Result<DateTime<Utc>, StoreError> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
        .map(|n| DateTime::<Utc>::from_naive_utc_and_offset(n, Utc))
        .map_err(|e| StoreError::Decode(format!("bad timestamp {s:?}: {e}")))
}

// ---------------------------------------------------------------------------
// (AuditEntry now lives in audit.rs and is re-exported above; see
//  audit::AuditEntry, audit::NewAuditEntry, etc.)
// ---------------------------------------------------------------------------

// Re-export the Arc-friendly handle type.
pub type StoreHandle = Arc<Store>;

/// Strip SQL `--` line comments from a string. Used by the migration
/// runner so that comments containing `;` don't fragment when we split
/// the file on `;`. We only strip line comments outside of single-quoted
/// string literals; block comments (`/* ... */`) and double-quoted
/// identifiers are left intact (we don't use either in our migrations).
fn strip_sql_line_comments(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut in_string = false;
    while let Some(c) = chars.next() {
        if in_string {
            out.push(c);
            if c == '\'' {
                // Handle SQL escaped quotes ('').
                if let Some(quote) = chars.next_if_eq(&'\'') {
                    out.push(quote);
                } else {
                    in_string = false;
                }
            }
            continue;
        }
        if c == '\'' {
            in_string = true;
            out.push(c);
            continue;
        }
        if c == '-' && chars.peek() == Some(&'-') {
            // Skip the second '-' and everything up to (and including) the newline.
            chars.next();
            for next in chars.by_ref() {
                if next == '\n' {
                    out.push('\n');
                    break;
                }
            }
            continue;
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::strip_sql_line_comments;

    /// Every `migrations/*.sql` file MUST appear in [`super::MIGRATIONS`].
    ///
    /// A file that is committed but never registered is invisible at
    /// runtime: `include_str!` is never called on it, the columns or
    /// constraints it declares never exist on a live database, and the
    /// code that writes them fails against real SQLite while every test
    /// that only exercises the Rust side still passes. Two shipped that
    /// way — `0025_outbox_entitlement_suppression` (so writing the
    /// `entitlement_suspended` suppression reason hit the older CHECK
    /// constraint) and `0031_motion_clips_degraded` (so
    /// `mark_clip_degraded` wrote to columns that did not exist, and the
    /// recorder swallowed the error as a warning).
    #[test]
    fn every_migration_file_is_registered() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
        let mut on_disk: Vec<String> = std::fs::read_dir(&dir)
            .expect("read migrations dir")
            .map(|e| e.expect("dir entry").path())
            .filter(|p| p.extension().is_some_and(|x| x == "sql"))
            .map(|p| p.file_stem().expect("stem").to_string_lossy().into_owned())
            .collect();
        on_disk.sort();

        let registered: Vec<String> = super::MIGRATIONS
            .iter()
            .map(|(id, _)| (*id).to_string())
            .collect();

        let missing: Vec<&String> = on_disk.iter().filter(|f| !registered.contains(f)).collect();
        assert!(
            missing.is_empty(),
            "migration files committed but NOT registered in MIGRATIONS: {missing:?} \
             — they will never run, so the schema they declare will not exist"
        );

        let mut sorted = registered.clone();
        sorted.sort();
        assert_eq!(
            sorted, on_disk,
            "MIGRATIONS must list exactly the .sql files on disk (no phantom ids)"
        );
        assert_eq!(
            registered, sorted,
            "MIGRATIONS must be in ascending id order — that is the apply order"
        );
    }

    /// BUG-334: a writer that commits between a transaction's first read and
    /// its first write must not make the transaction fail (SQLITE_BUSY_SNAPSHOT,
    /// extended code 517, which the busy timeout never retries).
    #[tokio::test]
    #[allow(clippy::unwrap_used, clippy::expect_used)]
    async fn a_background_write_between_a_tx_read_and_write_does_not_fail_the_tx() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let cfg = nexus_config::StoreConfig {
            url: format!("sqlite:{}?mode=rwc", dir.path().join("nexus.db").display()),
            seed_from_config: false,
            duckdb_attach: false,
            duckdb_path: std::path::PathBuf::from("/tmp/unused.duckdb"),
        };
        let store = super::Store::open(&cfg).await.expect("open");

        let mut tx = store.begin_tx().await.unwrap();
        sqlx::query("SELECT COUNT(*) FROM engine_runtime_settings")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let background = tokio::spawn({
            let store = store.clone();
            async move { store.write_runtime_setting("background", Some("1")).await }
        });
        // Long enough for a writer that is not held off to commit first.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        store
            .write_runtime_setting_tx(&mut tx, "in_tx", Some("1"))
            .await
            .expect("the tx's first write after its read");
        super::Store::commit_tx(tx).await.unwrap();
        background.await.unwrap().expect("the background write");
    }

    #[test]
    fn strips_full_line_comment() {
        let input = "-- a comment\nSELECT 1;";
        assert_eq!(strip_sql_line_comments(input), "\nSELECT 1;");
    }

    #[test]
    fn strips_inline_comment() {
        let input = "SELECT 1; -- trailing\nSELECT 2;";
        assert_eq!(strip_sql_line_comments(input), "SELECT 1; \nSELECT 2;");
    }

    #[test]
    fn preserves_double_dash_inside_string() {
        let input = "INSERT INTO t VALUES ('-- not a comment');";
        assert_eq!(
            strip_sql_line_comments(input),
            "INSERT INTO t VALUES ('-- not a comment');"
        );
    }

    #[test]
    fn handles_semicolon_inside_comment() {
        // The actual M2 migration regression: comment text with a `;`
        // must be removed before split-on-semicolon runs.
        let input = "-- one; two; three.\nCREATE TABLE t (x INT);";
        let out = strip_sql_line_comments(input);
        assert!(!out.contains(';') || out.matches(';').count() == 1);
        assert!(out.trim_end().ends_with(");"));
    }

    #[test]
    fn handles_escaped_quote_inside_string() {
        let input = "INSERT INTO t VALUES ('it''s -- fine');";
        assert_eq!(
            strip_sql_line_comments(input),
            "INSERT INTO t VALUES ('it''s -- fine');"
        );
    }
}
