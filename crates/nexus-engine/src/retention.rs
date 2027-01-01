//! Retention sweeper + orphan-file scan — M2.1 Stage A (PR 6).
//!
//! Two background jobs that share one tokio task:
//!
//! 1. **Retention sweeper.** Starts daily and drains bounded batches of
//!    finalized `motion_clips` rows whose `started_at` is older than
//!    `motion_clips_retention_days`, then unlinks the file on disk.
//!    This is the polite, configurable counterpart to the watermark
//!    eviction loop in `storage_safety.rs` — retention runs slowly
//!    in steady state; eviction is the "drop everything, save the
//!    device" panic floor.
//!
//! 2. **Orphan-file scan.** Same cadence. Walks every file under
//!    `clips_dir` and compares to the clip tables' known paths.
//!    * Files on disk with no DB row -> deleted (file leaked because
//!      a previous process crashed mid-recorder.open before the
//!      `motion_clips` insert committed, or mid-eviction after the
//!      DELETE but before the unlink).
//!    * DB rows with no file -> logged at warn but NOT deleted, so
//!      operators can investigate (a dropped LUN, manual rm, etc). A
//!      `ready` alert clip with no file is the exception: its row is
//!      flipped to `evicted` so alarms stop resolving a clip that
//!      cannot be attached.
//!
//!    The known set spans `motion_clips` (including the USB vault) and
//!    `alert_clips` (`clips_dir/alert/...`, `building` and `ready`);
//!    files younger than [`ORPHAN_MIN_AGE`] — e.g. an alert builder's
//!    in-flight `.partial.mp4` — are never treated as orphans.
//!
//! Both jobs honour `tokio::select!` against the engine's shutdown
//! signal so a Ctrl-C between sweep ticks doesn't have to wait the
//! full `interval`.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use chrono::{DateTime, Utc};
use nexus_store::{ClipUnlinkOutcome, Store};
use sqlx::Row;
use tokio::time::{interval, sleep, Instant};
use tracing::{debug, info, warn};

/// Cap for one sweep tick. Keeps a single retention round bounded so
/// a long-stopped engine restarting against months of clips can't
/// monopolise the runtime — the next tick picks up if more is owed.
pub const RETENTION_BATCH_SIZE: i64 = 500;
const CLIP_BATCH_SIZE: i64 = 100;
const CLIP_BATCH_BUDGET: Duration = Duration::from_secs(1);
const CATCH_UP_DELAY: Duration = Duration::from_secs(1);
const ABANDONED_MIN_AGE: chrono::Duration = chrono::Duration::minutes(10);

#[derive(Debug, Clone)]
pub struct RetentionConfig {
    pub clips_dir: PathBuf,
    pub retention_days: u32,
    /// How long terminal `alert_sink_outbox` rows are kept. `0`
    /// disables outbox trimming entirely (retain the full ledger).
    pub outbox_retention_days: u32,
    /// How often to sweep. In production this is 24h; tests pass
    /// shorter intervals.
    pub interval: Duration,
}

/// Run the retention sweeper + orphan-file scan until cancelled.
/// Returns when the shutdown future resolves.
pub async fn run_retention(
    cfg: RetentionConfig,
    store: Arc<Store>,
    shutdown: impl std::future::Future<Output = ()>,
) {
    info!(
        clips_dir = %cfg.clips_dir.display(),
        retention_days = cfg.retention_days,
        interval_secs = cfg.interval.as_secs(),
        "retention sweeper starting"
    );

    tokio::pin!(shutdown);
    let mut tick = interval(cfg.interval);
    // First tick fires immediately so a freshly-booted engine
    // catches up on overdue retention without a 24h wait.
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut pending_tick = interval(CATCH_UP_DELAY);
    pending_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut pending_after = 0;
    let mut prefer_daily = false;

    loop {
        let Some(pending_due) = next_retention_tick(
            &mut tick,
            &mut pending_tick,
            &mut prefer_daily,
            shutdown.as_mut(),
        )
        .await
        else {
            info!("retention sweeper shutting down");
            return;
        };
        if pending_due {
            if let Err(e) = sweep_pending_deletions(
                &store,
                &cfg.clips_dir,
                &mut pending_after,
                shutdown.as_mut(),
            )
            .await
            {
                warn!(error = %e, "pending clip deletion batch failed");
            }
            continue;
        }

        let cutoff = Utc::now() - chrono::Duration::days(cfg.retention_days as i64);
        let cycle_started = Instant::now();
        // The filesystem walk belongs to the daily cycle, not each catch-up page.
        let first = match sweep_once_with_shutdown(
            &store,
            &cfg.clips_dir,
            cutoff,
            ORPHAN_MIN_AGE,
            shutdown.as_mut(),
        )
        .await
        {
            Ok(result) => result,
            Err(e) => {
                warn!(error = %e, "retention first batch or orphan scan failed");
                continue;
            }
        };
        if first.cancelled {
            return;
        }
        info!(
            abandoned = first.abandoned,
            orphans = first.orphans,
            missing = first.missing,
            "orphan scan finished"
        );

        match tokio::select! {
            biased;
            _ = &mut shutdown => return,
            result = sweep_outbox_once(&store, cfg.outbox_retention_days) => result,
        } {
            Ok(0) => debug!("outbox retention idle"),
            Ok(deleted) => info!(deleted, "outbox retention sweep complete"),
            Err(e) => warn!(error = %e, "outbox retention sweep failed"),
        }

        let mut total_deleted = first.evicted;
        let mut total_processed = first.processed;
        let mut total_deferred = first.deferred;
        let mut total_errors = first.errors.len();
        for error in &first.errors {
            warn!(error, "retention clip deferred");
        }
        let mut cursor = first.cursor;
        let mut has_more = first.has_more;
        loop {
            while has_more {
                tokio::select! {
                    biased;
                    _ = &mut shutdown => return,
                    _ = sleep(CATCH_UP_DELAY) => {},
                }
                if let Err(e) = sweep_pending_deletions(
                    &store,
                    &cfg.clips_dir,
                    &mut pending_after,
                    shutdown.as_mut(),
                )
                .await
                {
                    warn!(error = %e, "pending clip deletion batch failed");
                }
                let batch = sweep_retention_batch_with_shutdown(
                    &store,
                    &cfg.clips_dir,
                    cutoff,
                    cursor,
                    shutdown.as_mut(),
                )
                .await;
                match batch {
                    Ok(batch) => {
                        if batch.cancelled {
                            return;
                        }
                        total_deleted += batch.deleted;
                        total_processed += batch.processed;
                        total_deferred += batch.deferred;
                        total_errors += batch.errors.len();
                        for error in &batch.errors {
                            warn!(error, "retention clip deferred");
                        }
                        debug!(
                            processed = batch.processed,
                            deleted = batch.deleted,
                            deferred = batch.deferred,
                            errors = batch.errors.len(),
                            elapsed_ms = batch.elapsed.as_millis(),
                            has_more = batch.has_more,
                            "retention batch complete"
                        );
                        cursor = batch.cursor;
                        has_more = batch.has_more;
                    }
                    Err(e) => {
                        total_errors += 1;
                        warn!(error = %e, "retention batch failed");
                        break;
                    }
                }
            }
            let oldest = match tokio::select! {
                biased;
                _ = &mut shutdown => return,
                result = oldest_expired_finished(&store, cutoff) => result,
            } {
                Ok(value) => Some(value),
                Err(e) => {
                    total_errors += 1;
                    warn!(error = %e, "retention backlog probe failed");
                    None
                }
            };
            info!(
                processed = total_processed,
                deleted = total_deleted,
                deferred = total_deferred,
                errors = total_errors,
                remaining_backlog = ?oldest.as_ref().map(|value| value.is_some()),
                oldest_eligible = oldest.as_ref().and_then(|value| value.as_deref()).unwrap_or(if oldest.is_some() { "none" } else { "unknown" }),
                elapsed_ms = cycle_started.elapsed().as_millis(),
                "retention cycle complete"
            );
            // A concurrent insert or just-finalized row may be behind the cursor.
            // Failed, owned or changed rows wait for the next scheduled cycle.
            if !matches!(oldest, Some(Some(_))) || total_errors > 0 || total_deferred > 0 {
                break;
            }
            cursor = None;
            has_more = true;
        }
    }
}

/// Alternate preference after each job so an overdue tick cannot monopolize
/// the task. Shutdown always wins, including when both jobs are ready.
async fn next_retention_tick<F: std::future::Future<Output = ()>>(
    daily: &mut tokio::time::Interval,
    pending: &mut tokio::time::Interval,
    prefer_daily: &mut bool,
    mut shutdown: std::pin::Pin<&mut F>,
) -> Option<bool> {
    let selected = if *prefer_daily {
        tokio::select! {
            biased;
            _ = shutdown.as_mut() => None,
            _ = daily.tick() => Some(false),
            _ = pending.tick() => Some(true),
        }
    } else {
        tokio::select! {
            biased;
            _ = shutdown.as_mut() => None,
            _ = pending.tick() => Some(true),
            _ = daily.tick() => Some(false),
        }
    };
    if let Some(pending_due) = selected {
        *prefer_daily = pending_due;
    }
    selected
}

#[derive(Debug, Clone)]
pub struct RetentionCursor {
    pub started_at: String,
    pub id: i64,
}

#[derive(Debug, Default)]
pub struct RetentionBatchResult {
    pub processed: usize,
    pub deleted: usize,
    /// Ownership or a stale source prevented a claim; retry next scheduled cycle.
    pub deferred: usize,
    pub cursor: Option<RetentionCursor>,
    pub has_more: bool,
    pub errors: Vec<String>,
    pub elapsed: Duration,
    pub cancelled: bool,
}

/// One keyset page. A failed clip advances the cursor but keeps its row for a
/// later cycle; otherwise it would starve every later clip in the backlog.
#[allow(dead_code)]
pub async fn sweep_retention_batch(
    store: &Arc<Store>,
    clips_dir: &Path,
    cutoff: DateTime<Utc>,
    cursor: Option<RetentionCursor>,
) -> anyhow::Result<RetentionBatchResult> {
    let never = std::future::pending();
    tokio::pin!(never);
    sweep_retention_batch_with_shutdown(store, clips_dir, cutoff, cursor, never.as_mut()).await
}

async fn sweep_retention_batch_with_shutdown<F: std::future::Future<Output = ()>>(
    store: &Arc<Store>,
    clips_dir: &Path,
    cutoff: DateTime<Utc>,
    cursor: Option<RetentionCursor>,
    mut shutdown: std::pin::Pin<&mut F>,
) -> anyhow::Result<RetentionBatchResult> {
    let started = Instant::now();
    let cutoff_text = cutoff.to_rfc3339();
    let rows = if let Some(ref cursor) = cursor {
        sqlx::query(
            "SELECT started_at, id FROM active_motion_clips
             WHERE ended_at IS NOT NULL AND started_at < ?
               AND (started_at > ? OR (started_at = ? AND id > ?))
             ORDER BY started_at, id LIMIT ?",
        )
        .bind(&cutoff_text)
        .bind(&cursor.started_at)
        .bind(&cursor.started_at)
        .bind(cursor.id)
        .bind(CLIP_BATCH_SIZE + 1)
        .fetch_all(store.pool())
        .await?
    } else {
        sqlx::query(
            "SELECT started_at, id FROM active_motion_clips
             WHERE ended_at IS NOT NULL AND started_at < ?
             ORDER BY started_at, id LIMIT ?",
        )
        .bind(&cutoff_text)
        .bind(CLIP_BATCH_SIZE + 1)
        .fetch_all(store.pool())
        .await?
    };
    let mut out = RetentionBatchResult {
        has_more: rows.len() > CLIP_BATCH_SIZE as usize,
        ..Default::default()
    };
    for row in rows.into_iter().take(CLIP_BATCH_SIZE as usize) {
        tokio::select! {
            biased;
            _ = shutdown.as_mut() => {
                out.cancelled = true;
                break;
            },
            _ = std::future::ready(()) => {},
        }
        if started.elapsed() >= CLIP_BATCH_BUDGET && out.processed > 0 {
            out.has_more = true;
            break;
        }
        let id: i64 = row.get("id");
        out.cursor = Some(RetentionCursor {
            started_at: row.get("started_at"),
            id,
        });
        out.processed += 1;
        let Some(clip) = store.get_clip(id).await? else {
            continue;
        };
        if clip.ended_at.is_none() || clip.started_at >= cutoff {
            continue;
        }
        match store.claim_retention_clip(&clip, cutoff).await {
            Ok(Some(guard)) => match continue_clip_deletion(store, clips_dir, id, &guard).await {
                Ok(step) => {
                    out.deleted += usize::from(step.deleted);
                    if step.failed {
                        out.errors.push(format!("clip {id} unlink deferred"));
                    }
                }
                Err(e) => out.errors.push(format!("clip {id} pending deletion: {e}")),
            },
            Ok(None) => out.deferred += 1,
            Err(e) => out.errors.push(format!("clip {id} claim: {e}")),
        }
        tokio::task::yield_now().await;
    }
    out.elapsed = started.elapsed();
    Ok(out)
}

async fn oldest_expired_finished(
    store: &Arc<Store>,
    cutoff: DateTime<Utc>,
) -> anyhow::Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT started_at FROM active_motion_clips
         WHERE ended_at IS NOT NULL AND started_at < ?
         ORDER BY started_at, id LIMIT 1",
    )
    .bind(cutoff.to_rfc3339())
    .fetch_optional(store.pool())
    .await?)
}

/// Trim terminal `alert_sink_outbox` rows past the horizon.
///
/// Split out from [`sweep_once`] because it touches a different table
/// with different safety rules: clip retention unlinks files and
/// cascades metadata, whereas this is a pure row delete that must
/// never touch `pending` work.
///
/// `retention_days == 0` disables trimming — the same "retain forever"
/// escape hatch the audit sweeper offers, for operators who treat the
/// delivery ledger as a compliance artifact.
pub async fn sweep_outbox_once(store: &Arc<Store>, retention_days: u32) -> anyhow::Result<u64> {
    if retention_days == 0 {
        return Ok(0);
    }
    let cutoff = Utc::now() - chrono::Duration::days(retention_days as i64);
    let mut total = 0u64;
    // Loop in bounded batches so a first sweep against a long-neglected
    // table doesn't issue one enormous DELETE and stall the writer lock
    // that the dispatcher needs every second.
    loop {
        let deleted = store
            .prune_outbox_terminal_older_than(cutoff, RETENTION_BATCH_SIZE)
            .await?;
        total += deleted;
        if deleted < RETENTION_BATCH_SIZE as u64 {
            return Ok(total);
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct SweepResult {
    /// Startup-proven unfinished clips reclaimed independently of retention.
    pub abandoned: usize,
    /// Number of `motion_clips` rows + files deleted by retention.
    pub evicted: usize,
    /// Number of orphan files on disk deleted (had no DB row).
    pub orphans: usize,
    /// Number of DB rows whose file was missing on disk (NOT
    /// deleted; logged so operators can investigate).
    pub missing: usize,
    pub processed: usize,
    pub deferred: usize,
    pub cursor: Option<RetentionCursor>,
    pub has_more: bool,
    pub errors: Vec<String>,
    pub cancelled: bool,
}

/// One retention batch plus an orphan scan, for tests and ad-hoc callers.
#[allow(dead_code)]
pub async fn sweep_once(
    store: &Arc<Store>,
    clips_dir: &Path,
    cutoff: DateTime<Utc>,
    orphan_min_age: Duration,
) -> anyhow::Result<SweepResult> {
    let never = std::future::pending();
    tokio::pin!(never);
    sweep_once_with_shutdown(store, clips_dir, cutoff, orphan_min_age, never.as_mut()).await
}

async fn sweep_once_with_shutdown<F: std::future::Future<Output = ()>>(
    store: &Arc<Store>,
    clips_dir: &Path,
    cutoff: DateTime<Utc>,
    orphan_min_age: Duration,
    mut shutdown: std::pin::Pin<&mut F>,
) -> anyhow::Result<SweepResult> {
    let abandoned = sweep_abandoned_with_shutdown(store, clips_dir, shutdown.as_mut()).await?;
    if abandoned.cancelled {
        return Ok(abandoned);
    }
    let batch =
        sweep_retention_batch_with_shutdown(store, clips_dir, cutoff, None, shutdown.as_mut())
            .await?;
    let mut out = SweepResult {
        abandoned: abandoned.abandoned,
        evicted: batch.deleted,
        processed: batch.processed,
        deferred: batch.deferred,
        cursor: batch.cursor,
        has_more: batch.has_more,
        errors: batch.errors,
        cancelled: batch.cancelled,
        ..Default::default()
    };
    out.errors.extend(abandoned.errors);
    if out.cancelled {
        return Ok(out);
    }
    let orphans = tokio::select! {
        biased;
        _ = shutdown.as_mut() => {
            out.cancelled = true;
            return Ok(out);
        },
        result = sweep_orphans_once(store, clips_dir, orphan_min_age) => result,
    };
    match orphans {
        Ok(orphans) => {
            out.orphans = orphans.orphans;
            out.missing = orphans.missing;
        }
        Err(e) => out.errors.push(format!("orphan scan: {e}")),
    }
    Ok(out)
}

/// Fixed startup boundary plus a keyset cursor: protected/failed rows cannot
/// hide later crash leftovers. Each page yields and checks shutdown.
async fn sweep_abandoned_with_shutdown<F: std::future::Future<Output = ()>>(
    store: &Arc<Store>,
    clips_dir: &Path,
    mut shutdown: std::pin::Pin<&mut F>,
) -> anyhow::Result<SweepResult> {
    let mut out = SweepResult::default();
    let before = Utc::now() - ABANDONED_MIN_AGE;
    let mut after_id = 0;
    loop {
        tokio::select! {
            biased;
            _ = shutdown.as_mut() => { out.cancelled = true; return Ok(out); }
            _ = std::future::ready(()) => {}
        }
        let rows = store
            .abandoned_clip_candidates(before, after_id, CLIP_BATCH_SIZE as u32)
            .await?;
        if rows.is_empty() {
            break;
        }
        let last_id = rows.last().map(|row| row.id).unwrap_or(after_id);
        let full_page = rows.len() == CLIP_BATCH_SIZE as usize;
        let started = Instant::now();
        for row in rows {
            tokio::select! {
                biased;
                _ = shutdown.as_mut() => { out.cancelled = true; return Ok(out); }
                _ = std::future::ready(()) => {}
            }
            if started.elapsed() >= CLIP_BATCH_BUDGET {
                break;
            }
            after_id = row.id;
            let claim = match store.delete_abandoned_clip(&row, before).await {
                Ok(Some(claim)) => claim,
                Ok(None) => continue,
                Err(e) => {
                    out.errors
                        .push(format!("abandoned clip {} claim: {e}", row.id));
                    continue;
                }
            };
            match continue_clip_deletion(store, clips_dir, row.id, &claim).await {
                Ok(step) => {
                    out.abandoned += usize::from(step.deleted);
                    if step.failed {
                        out.errors
                            .push(format!("abandoned clip {} unlink deferred", row.id));
                    }
                }
                Err(e) => out
                    .errors
                    .push(format!("abandoned clip {} pending deletion: {e}", row.id)),
            }
            tokio::task::yield_now().await;
        }
        if after_id == last_id && !full_page {
            break;
        }
        tokio::select! {
            biased;
            _ = shutdown.as_mut() => { out.cancelled = true; return Ok(out); }
            _ = sleep(CATCH_UP_DELAY) => {}
        }
    }
    Ok(out)
}

#[derive(Debug, Default)]
pub(crate) struct ClipDeletionProgress {
    pub child_rows: u64,
    pub deleted: bool,
    pub freed_bytes: u64,
    pub failed: bool,
}

/// One committed child batch, or unlink plus guarded finalization when empty.
/// The caller keeps this exclusive guard through every filesystem outcome.
pub(crate) async fn continue_clip_deletion(
    store: &Store,
    clips_dir: &Path,
    id: i64,
    _guard: &tokio::sync::OwnedRwLockWriteGuard<()>,
) -> anyhow::Result<ClipDeletionProgress> {
    let Some(pending) = store.pending_clip_deletion(id).await? else {
        return Ok(ClipDeletionProgress::default());
    };
    let child_rows = store.drain_clip_deletion_batch(id).await?;
    if child_rows > 0 {
        tokio::task::yield_now().await;
        return Ok(ClipDeletionProgress {
            child_rows,
            ..Default::default()
        });
    }
    let media_path = pending.clip.hot_path.as_deref();
    let stills_path = media_path.map(|p| nexus_pipeline::stills::stills_path(Path::new(p)));
    let (media, media_bytes) =
        unlink_pending_artifact(clips_dir, media_path.map(Path::new), &pending.media_unlink).await;
    let (stills, stills_bytes) =
        unlink_pending_artifact(clips_dir, stills_path.as_deref(), &pending.stills_unlink).await;
    store.record_clip_unlink_outcome(id, media, stills).await?;
    let failed =
        media == Some(ClipUnlinkOutcome::Failed) || stills == Some(ClipUnlinkOutcome::Failed);
    let deleted = store.finish_clip_deletion(id).await?;
    let freed_bytes = media_bytes + stills_bytes;
    info!(
        clip_id = id,
        camera_id = pending.clip.camera_id,
        reason = pending.reason,
        deleted,
        freed_bytes,
        failed,
        "clip deletion continuation"
    );
    Ok(ClipDeletionProgress {
        child_rows: 0,
        deleted,
        freed_bytes,
        failed,
    })
}

/// Validate each artifact independently, including symlinked ancestors. Hot
/// paths for local and USB storage are already relative to the common root.
fn deletion_artifact_path(clips_dir: &Path, rel: &Path) -> anyhow::Result<PathBuf> {
    anyhow::ensure!(
        !rel.as_os_str().is_empty()
            && rel
                .components()
                .all(|c| matches!(c, std::path::Component::Normal(_))),
        "unsafe clip artifact path"
    );
    let root = std::fs::canonicalize(clips_dir)?;
    let path = root.join(rel);
    let mut ancestor = path.as_path();
    loop {
        match std::fs::canonicalize(ancestor) {
            Ok(real) => {
                anyhow::ensure!(real.starts_with(&root), "clip artifact escapes root");
                return Ok(path);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                ancestor = ancestor.parent().ok_or(e)?;
            }
            Err(e) => return Err(e.into()),
        }
    }
}

async fn unlink_pending_artifact(
    clips_dir: &Path,
    rel: Option<&Path>,
    previous: &str,
) -> (Option<ClipUnlinkOutcome>, u64) {
    if matches!(previous, "removed" | "not_found") {
        return (None, 0);
    }
    let Some(rel) = rel else {
        return (Some(ClipUnlinkOutcome::NotFound), 0);
    };
    let path = match deletion_artifact_path(clips_dir, rel) {
        Ok(path) => path,
        Err(e) => {
            warn!(error = %e, "clip artifact path rejected");
            return (Some(ClipUnlinkOutcome::Failed), 0);
        }
    };
    let bytes = std::fs::symlink_metadata(&path)
        .map(|m| m.len())
        .unwrap_or(0);
    let (outcome, freed) = match tokio::fs::remove_file(&path).await {
        Ok(()) => (ClipUnlinkOutcome::Removed, bytes),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (ClipUnlinkOutcome::NotFound, 0),
        Err(e) => {
            warn!(path = %path.display(), error = %e, "clip artifact unlink failed");
            (ClipUnlinkOutcome::Failed, 0)
        }
    };
    (Some(outcome), freed)
}

/// Independent, bounded queue progress survives recovered pressure and empty
/// active views. A rotating keyset skips failures and ownership without starvation.
async fn sweep_pending_deletions<F: std::future::Future<Output = ()>>(
    store: &Arc<Store>,
    clips_dir: &Path,
    after_id: &mut i64,
    mut shutdown: std::pin::Pin<&mut F>,
) -> anyhow::Result<()> {
    let started = Instant::now();
    let ids = store
        .pending_clip_deletion_ids(*after_id, CLIP_BATCH_SIZE as u32)
        .await?;
    let full = ids.len() == CLIP_BATCH_SIZE as usize;
    for id in ids {
        tokio::select! {
            biased;
            _ = shutdown.as_mut() => return Ok(()),
            _ = std::future::ready(()) => {}
        }
        if started.elapsed() >= CLIP_BATCH_BUDGET {
            return Ok(());
        }
        *after_id = id;
        let Ok(guard) = store.clip_operation_lock(id).try_write_owned() else {
            continue;
        };
        if let Err(e) = continue_clip_deletion(store, clips_dir, id, &guard).await {
            warn!(clip_id = id, error = %e, "pending clip deletion deferred");
        }
        tokio::task::yield_now().await;
    }
    if !full {
        *after_id = 0;
    }
    store.prune_clip_deletions(Utc::now(), 512).await?;
    Ok(())
}

pub(crate) async fn sweep_orphans_once(
    store: &Arc<Store>,
    clips_dir: &Path,
    orphan_min_age: Duration,
) -> anyhow::Result<SweepResult> {
    let mut out = SweepResult::default();
    // The known set must cover EVERY table that puts a file under
    // `clips_dir`, because the walk below owns the whole tree. It used
    // to be motion clips on the `local` backend only, which silently
    // made alert clips and the USB vault deletable (BUG-211).
    let mut known: HashSet<PathBuf> = store
        .known_clip_paths()
        .await?
        .into_iter()
        .map(|p| clips_dir.join(p))
        .collect();
    // "Spared from deletion" and "expected to exist" are different
    // sets. A `building` alert clip is spared — the file appears at the
    // final path the moment the builder renames, before the row flips
    // to `ready` — but it is not yet expected, so it must not be
    // reported missing while the encoder is still working.
    let mut expected: HashSet<PathBuf> = known.clone();
    // SPEC-211 — a motion clip's stills are spared with it, never expected.
    let stills: Vec<PathBuf> = known
        .iter()
        .map(|p| nexus_pipeline::stills::stills_path(p))
        .collect();
    known.extend(stills);
    // `ready` alert clips by path, so a fileless one can be evicted below.
    let mut ready_alert: HashMap<PathBuf, i64> = HashMap::new();
    for (id, rel, state) in store.known_alert_clip_paths().await? {
        let abs = clips_dir.join(rel);
        if state == "ready" {
            expected.insert(abs.clone());
            ready_alert.insert(abs.clone(), id);
        }
        known.insert(abs);
    }
    let on_disk = walk_clip_files(clips_dir).await?;
    // Files younger than this are never orphans.
    //
    // The case that needs it is the ALERT clip: `insert_alert_clip`
    // registers the FINAL path while the builder writes
    // `<name>.partial.mp4` and renames on completion, so the partial is
    // in no known set by construction and the sweep would unlink it
    // mid-write. Motion clips are NOT in this state — both recorders
    // insert their row with the in-flight path (`clip_rel_path` over
    // `inflight_clip_path`), so a motion partial was always known; its
    // only unknown window is the few ms between the rename and
    // `close_clip`'s UPDATE, when the unknown file is the finished one.
    //
    // The floor covers both, and is the backstop for the class: any
    // future writer under `clips_dir` gets this window to register its
    // row before the scanner may claim the file.
    let young_cutoff = SystemTime::now() - orphan_min_age;
    for path in &on_disk {
        if !known.contains(path) {
            if is_younger_than(path, young_cutoff).await {
                debug!(
                    path = %path.display(),
                    "orphan-file scan skipped a file younger than the grace window"
                );
                continue;
            }
            // A close can rename after the known-path snapshot, then retain its
            // guard for hours on a failed row stamp. Recheck the exact path.
            let rel = nexus_pipeline::recorder::clip_rel_path(clips_dir, path);
            let media_rel = rel.strip_suffix(".stills").unwrap_or(&rel);
            if store.clip_path_is_owned(media_rel) {
                continue;
            }
            // Ownership may have just ended after a successful close. Its newly
            // committed path must also survive this scan's older snapshot.
            let referenced: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM motion_clips WHERE hot_path = ?1
                 UNION ALL SELECT 1 FROM active_alert_clips WHERE path = ?2 AND state IN ('building', 'ready'))",
            ).bind(media_rel).bind(&rel).fetch_one(store.pool()).await?;
            if referenced {
                continue;
            }
            match tokio::fs::remove_file(path).await {
                Ok(()) => {
                    info!(path = %path.display(), "orphan-file scan removed unreferenced file");
                    out.orphans += 1;
                }
                Err(e) => warn!(path = %path.display(), error = %e, "orphan-file unlink failed"),
            }
        }
    }
    let on_disk_set: HashSet<PathBuf> = on_disk.into_iter().collect();
    // A missing file is worth one warn line; a missing *medium* is not
    // worth one per clip. The USB vault mounts inside `clips_dir` and is
    // hot-pluggable by design, so a detached stick makes every one of
    // its rows absent at once — on a 20k-clip vault that is 20k lines a
    // sweep, drowning the signal this counter exists to carry. Skip a
    // row whose containing directory is gone (the medium went away) and
    // keep warning when the directory is there but the file is not
    // (the file was removed). Directory existence is memoised because
    // clips cluster by camera and day.
    let mut dir_exists: HashMap<PathBuf, bool> = HashMap::new();
    for path in &expected {
        if on_disk_set.contains(path) {
            continue;
        }
        let parent = path.parent().unwrap_or(clips_dir).to_path_buf();
        let present = match dir_exists.get(&parent) {
            Some(v) => *v,
            None => {
                let v = tokio::fs::metadata(&parent)
                    .await
                    .map(|m| m.is_dir())
                    .unwrap_or(false);
                dir_exists.insert(parent.clone(), v);
                v
            }
        };
        if !present {
            debug!(
                path = %path.display(),
                "clip row's directory is absent (detached medium?); not counted as missing"
            );
            continue;
        }
        out.missing += 1;
        // A `ready` alert clip with no file would be resolved by the
        // dispatcher on every linked alarm and shipped clip-less behind a
        // row that still claims a clip (#343). `evicted` is the state that
        // says "this alert HAD a clip"; motion rows stay for review.
        if let Some(&id) = ready_alert.get(path) {
            warn!(
                alert_clip_id = id,
                path = %path.display(),
                "ready alert clip file does not exist on disk; marking row evicted"
            );
            store.mark_alert_clip_evicted(id).await?;
            continue;
        }
        warn!(
            path = %path.display(),
            "DB references clip file that does not exist on disk; row LEFT in place for operator review"
        );
    }

    Ok(out)
}

/// Grace window before an unreferenced file may be treated as an
/// orphan. Sized well above the longest clip finalisation (the alert
/// builder's own ceiling is minutes, not hours) and well below the 24 h
/// sweep interval, so a genuine orphan is still reclaimed on the next
/// pass rather than lingering.
pub(crate) const ORPHAN_MIN_AGE: Duration = Duration::from_secs(60 * 60);

/// `true` when `path`'s mtime is newer than `cutoff`. An unreadable
/// mtime returns `true` — fail safe, because the cost of sparing a real
/// orphan for one more sweep is a stale file, and the cost of deleting
/// a live one is lost footage.
async fn is_younger_than(path: &Path, cutoff: SystemTime) -> bool {
    match tokio::fs::metadata(path).await.and_then(|m| m.modified()) {
        Ok(mtime) => mtime > cutoff,
        Err(_) => true,
    }
}

/// SPEC-211 — best-effort unlink of the preview stills beside a deleted
/// clip; a clip without stills is the common case.
pub(crate) async fn remove_stills(clip: &Path) {
    let stills = nexus_pipeline::stills::stills_path(clip);
    match tokio::fs::remove_file(&stills).await {
        Ok(()) => debug!(path = %stills.display(), "clip stills removed"),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            warn!(path = %stills.display(), error = %e, "clip stills unlink failed; orphan scan will reap")
        }
    }
}

/// Recursively collect every regular-file path under `root`.
/// Tolerates a missing root (returns empty).
async fn walk_clip_files(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    if !root.exists() {
        return Ok(out);
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let mut rd = match tokio::fs::read_dir(&dir).await {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        while let Some(entry) = rd.next_entry().await? {
            let p = entry.path();
            let ft = entry.file_type().await?;
            if ft.is_dir() {
                stack.push(p);
            } else if ft.is_file() {
                out.push(p);
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use nexus_config::{CameraConfig, StoreConfig};
    use nexus_store::NewClip;
    use std::path::PathBuf;
    use url::Url;

    pub(crate) async fn fixture() -> (Arc<Store>, tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("tmpdir");
        let db_path = dir.path().join("nexus.db");
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!("sqlite:{}?mode=rwc", db_path.display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
            })
            .await
            .unwrap(),
        );
        store
            .upsert_camera(&CameraConfig {
                id: 1,
                name: "front".into(),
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
            })
            .await
            .unwrap();
        let clips_dir = dir.path().join("clips");
        tokio::fs::create_dir_all(&clips_dir).await.unwrap();
        (store, dir, clips_dir)
    }

    /// Helper: create a `motion_clips` row + the matching on-disk
    /// file under `clips_dir`. Returns the clip_id and the absolute
    /// path written.
    async fn seed_clip(
        store: &Arc<Store>,
        clips_dir: &Path,
        camera_id: i64,
        started: DateTime<Utc>,
        rel_name: &str,
    ) -> (i64, PathBuf) {
        let abs = clips_dir.join(rel_name);
        if let Some(parent) = abs.parent() {
            tokio::fs::create_dir_all(parent).await.unwrap();
        }
        tokio::fs::write(&abs, b"stub-payload").await.unwrap();
        let clip_id = store
            .open_clip(&NewClip {
                camera_id,
                started_at: started,
                hot_path: rel_name.into(),
                codec: "stub".into(),
                container: "mp4".into(),
                hot_handle: "local".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        (clip_id, abs)
    }

    async fn finish_clip(store: &Arc<Store>, id: i64, started: DateTime<Utc>) {
        store
            .close_clip(
                id,
                &nexus_store::ClipClose {
                    ended_at: started + chrono::Duration::seconds(30),
                    duration_ms: 30_000,
                    size_bytes: 12,
                    hot_path: None,
                    sha256: None,
                },
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn ownership_orphan_sweep_spares_renamed_pending_finalization_and_stills() {
        use nexus_pipeline::recorder::{ClipFinal, ClipRecorder, OpenClip, StubClipRecorder};
        let (store, _dir, clips_dir) = fixture().await;
        let rec = StubClipRecorder::new(store.clone(), &clips_dir);
        let started_at = Utc::now() - chrono::Duration::hours(4);
        let clip = rec
            .open(OpenClip {
                camera_id: 1,
                started_at,
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();
        sqlx::query("CREATE TRIGGER reject_close BEFORE UPDATE ON motion_clips BEGIN SELECT RAISE(ABORT, 'failed close'); END")
            .execute(store.pool()).await.unwrap();
        assert!(rec
            .close(
                clip,
                ClipFinal {
                    ended_at: started_at + chrono::Duration::seconds(5)
                }
            )
            .await
            .is_err());
        let final_path = nexus_pipeline::recorder::final_clip_path(&clips_dir, 1, started_at, 5000);
        let stills = seed_stills(&final_path).await;
        for path in [&final_path, &stills] {
            std::fs::File::open(path)
                .unwrap()
                .set_modified(SystemTime::now() - ORPHAN_MIN_AGE * 2)
                .unwrap();
        }
        let sweep = sweep_orphans_once(&store, &clips_dir, ORPHAN_MIN_AGE)
            .await
            .unwrap();
        assert_eq!(
            sweep.orphans, 0,
            "failed finalization's exact final media/stills were treated as orphans"
        );
        assert!(final_path.exists() && stills.exists());
        drop(rec);
        let sweep = sweep_orphans_once(&store, &clips_dir, ORPHAN_MIN_AGE)
            .await
            .unwrap();
        assert_eq!(
            sweep.orphans, 2,
            "released truly unreferenced files should be reclaimed"
        );
        assert!(!final_path.exists() && !stills.exists());
    }

    async fn reopen_store(dir: &Path) -> Arc<Store> {
        Arc::new(
            Store::open(&StoreConfig {
                url: format!("sqlite:{}", dir.join("nexus.db").display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: dir.join("unused.duckdb"),
            })
            .await
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn ownership_restart_reclaims_abandoned_clip_despite_uploaded_backlog() {
        let (store, dir, clips_dir) = fixture().await;
        let now = Utc::now();
        let (abandoned, path) = seed_clip(
            &store,
            &clips_dir,
            1,
            now - chrono::Duration::hours(1),
            "cam1/abandoned.partial.mp4",
        )
        .await;
        let stills = seed_stills(&path).await;
        let (young, young_path) =
            seed_clip(&store, &clips_dir, 1, now, "cam1/young.partial.mp4").await;
        sqlx::query("INSERT INTO storage_backends (handle, kind, config_json) VALUES ('archive', 'lan', '{}')").execute(store.pool()).await.unwrap();
        sqlx::query("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 600) INSERT INTO motion_clips (camera_id, started_at, ended_at, hot_handle, hot_path, cold_handle, cold_path, cold_uploaded_at) SELECT 1, ?1, ?1, 'local', 'cam1/uploaded-' || x || '.mp4', 'archive', 'cold/' || x, ?1 FROM n")
            .bind(now.to_rfc3339()).execute(store.pool()).await.unwrap();
        store.pool().close().await;
        drop(store);
        let store = reopen_store(dir.path()).await;
        let (current, current_path) = seed_clip(
            &store,
            &clips_dir,
            1,
            now - chrono::Duration::hours(2),
            "cam1/current.partial.mp4",
        )
        .await;
        sweep_once(
            &store,
            &clips_dir,
            now - chrono::Duration::days(30),
            ORPHAN_MIN_AGE,
        )
        .await
        .unwrap();
        assert!(
            store.get_clip(abandoned).await.unwrap().is_none(),
            "startup-proven abandoned clip was left behind uploaded backlog"
        );
        assert!(!path.exists() && !stills.exists());
        assert!(store.get_clip(young).await.unwrap().is_some() && young_path.exists());
        assert!(
            store.get_clip(current).await.unwrap().is_some() && current_path.exists(),
            "current-process open row aged into abandonment"
        );
        let journal = sqlx::query("SELECT reason, media_unlink, stills_unlink, deleted_at FROM motion_clip_deletions WHERE clip_id = ?")
            .bind(abandoned).fetch_one(store.pool()).await.unwrap();
        assert_eq!(journal.get::<String, _>("reason"), "abandoned");
        assert_eq!(journal.get::<String, _>("media_unlink"), "removed");
        assert_eq!(journal.get::<String, _>("stills_unlink"), "removed");
        assert!(journal.get::<Option<String>, _>("deleted_at").is_some());
    }

    /// Helper: insert an `events` row plus one `alert_sink_outbox` row
    /// in a given status, backdated by `age_days`. Raw SQL because the
    /// outbox is normally only written through the alert path, and
    /// this test cares purely about the retention predicate.
    async fn seed_outbox(
        store: &Arc<Store>,
        event_id: &str,
        status: &str,
        age_days: i64,
    ) -> anyhow::Result<()> {
        let ts = (Utc::now() - chrono::Duration::days(age_days))
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        sqlx::query(
            "INSERT INTO events (event_id, camera_id, rule_id, label, severity,
                                 frame_id, captured_at, trace_id, payload_json)
             VALUES (?, 1, 'rule.x', 'person', 'info', 0, ?, 'trace', '{}')",
        )
        .bind(event_id)
        .bind(&ts)
        .execute(store.pool())
        .await?;
        let reason = if status == "suppressed" {
            Some("global_disabled")
        } else {
            None
        };
        sqlx::query(
            "INSERT INTO alert_sink_outbox
                (event_id, sink_id, status, suppression_reason, created_at)
             VALUES (?, 'webhook:x', ?, ?, ?)",
        )
        .bind(event_id)
        .bind(status)
        .bind(reason)
        .bind(&ts)
        .execute(store.pool())
        .await?;
        Ok(())
    }

    async fn outbox_ids(store: &Arc<Store>) -> Vec<String> {
        sqlx::query_scalar::<_, String>("SELECT event_id FROM alert_sink_outbox ORDER BY event_id")
            .fetch_all(store.pool())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn outbox_retention_trims_only_old_terminal_rows() {
        let (store, _dir, _clips_dir) = fixture().await;

        seed_outbox(&store, "old-sent", "sent", 60).await.unwrap();
        seed_outbox(&store, "old-suppressed", "suppressed", 60)
            .await
            .unwrap();
        seed_outbox(&store, "old-dead", "dead", 60).await.unwrap();
        // Live work, however stale it looks — must survive.
        seed_outbox(&store, "old-pending", "pending", 60)
            .await
            .unwrap();
        // Inside the horizon.
        seed_outbox(&store, "new-sent", "sent", 1).await.unwrap();

        let deleted = sweep_outbox_once(&store, 30).await.unwrap();

        assert_eq!(deleted, 3, "the three old terminal rows");
        assert_eq!(
            outbox_ids(&store).await,
            vec!["new-sent".to_string(), "old-pending".to_string()],
            "pending work and in-horizon rows must survive"
        );
    }

    #[tokio::test]
    async fn outbox_retention_disabled_by_zero() {
        let (store, _dir, _clips_dir) = fixture().await;
        seed_outbox(&store, "ancient", "sent", 5_000).await.unwrap();

        let deleted = sweep_outbox_once(&store, 0).await.unwrap();

        assert_eq!(deleted, 0);
        assert_eq!(outbox_ids(&store).await, vec!["ancient".to_string()]);
    }

    #[tokio::test]
    async fn retention_evicts_only_clips_older_than_cutoff() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();
        let (old_id, old_path) = seed_clip(
            &store,
            &clips_dir,
            1,
            now - chrono::Duration::days(60),
            "cam1/old.mp4",
        )
        .await;
        finish_clip(&store, old_id, now - chrono::Duration::days(60)).await;
        let (recent_id, recent_path) = seed_clip(
            &store,
            &clips_dir,
            1,
            now - chrono::Duration::days(1),
            "cam1/recent.mp4",
        )
        .await;
        finish_clip(&store, recent_id, now - chrono::Duration::days(1)).await;

        let cutoff = now - chrono::Duration::days(30);
        let res = sweep_once(&store, &clips_dir, cutoff, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(res.evicted, 1);
        assert_eq!(res.orphans, 0);
        assert_eq!(res.missing, 0);

        // Old gone, recent still here.
        assert!(!old_path.exists(), "old file should have been unlinked");
        assert!(recent_path.exists(), "recent file should remain");
        assert!(store.get_clip(old_id).await.unwrap().is_none());
        assert!(store.get_clip(recent_id).await.unwrap().is_some());
    }

    /// SPEC-090 — retention deleting a finalized, undelivered clip is an
    /// explicit eviction-before-upload loss; deleting a still-open one is
    /// not (it was never generated).
    #[tokio::test]
    async fn recording_delivery_retention_counts_eviction_before_upload() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();
        let started = now - chrono::Duration::days(60);
        let (closed, _) = seed_clip(&store, &clips_dir, 1, started, "cam1/a.mp4").await;
        store
            .close_clip(
                closed,
                &nexus_store::ClipClose {
                    ended_at: started + chrono::Duration::seconds(30),
                    duration_ms: 30_000,
                    size_bytes: 12,
                    hot_path: None,
                    sha256: Some("a".repeat(64)),
                },
            )
            .await
            .unwrap();
        let (open_id, open_path) = seed_clip(&store, &clips_dir, 1, started, "cam1/open.mp4").await;

        let res = sweep_once(
            &store,
            &clips_dir,
            now - chrono::Duration::days(30),
            Duration::ZERO,
        )
        .await
        .unwrap();
        assert_eq!(res.evicted, 1);
        assert!(open_path.exists());
        assert!(store.get_clip(open_id).await.unwrap().is_some());
        let snap = store
            .recording_delivery_stats(|| Utc::now() + chrono::Duration::minutes(2), None)
            .await
            .unwrap();
        let lost = snap.windows[0].core.ordinary;
        assert_eq!(
            (
                lost.evicted_before_upload_bytes,
                lost.evicted_before_upload_count
            ),
            (12, 1)
        );
    }

    /// The grace window must not become a way to never collect
    /// anything: a young orphan is spared, and the SAME file is
    /// collected once its mtime ages past the window.
    #[tokio::test]
    async fn a_young_orphan_is_spared_then_collected_once_it_ages() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();
        let cutoff = now - chrono::Duration::days(30);

        let orphan = clips_dir.join("cam1").join("fresh-orphan.mp4");
        tokio::fs::create_dir_all(orphan.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&orphan, b"just-written").await.unwrap();

        let spared = sweep_once(&store, &clips_dir, cutoff, ORPHAN_MIN_AGE)
            .await
            .unwrap();
        assert_eq!(
            spared.orphans, 0,
            "a just-written file is not yet an orphan"
        );
        assert!(orphan.exists());

        // Age the file itself rather than shrinking the window, so this
        // exercises `is_younger_than` returning false under a real window.
        let old = SystemTime::now() - (ORPHAN_MIN_AGE * 2);
        std::fs::File::options()
            .write(true)
            .open(&orphan)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(old))
            .unwrap();

        let collected = sweep_once(&store, &clips_dir, cutoff, ORPHAN_MIN_AGE)
            .await
            .unwrap();
        assert_eq!(collected.orphans, 1, "it must be reclaimed once it ages");
        assert!(!orphan.exists());
    }

    /// A `failed` alert clip's final path never existed, and nothing
    /// ever deletes the row -- so counting it as known would report it
    /// missing on every sweep, forever.
    #[tokio::test]
    async fn a_failed_alert_clip_is_not_reported_missing() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();

        let rel = format!(
            "alert/2/{}/{}.mp4",
            now.format("%Y-%m-%d"),
            now.timestamp_millis()
        );
        let id = store
            .insert_alert_clip(&nexus_store::NewAlertClip {
                camera_id: 1,
                started_at: now,
                path: rel.clone(),
            })
            .await
            .unwrap();
        store.mark_alert_clip_failed(id).await.unwrap();

        let cutoff = now - chrono::Duration::days(30);
        let res = sweep_once(&store, &clips_dir, cutoff, Duration::ZERO)
            .await
            .unwrap();

        assert_eq!(
            res.missing, 0,
            "a failed alert clip has no file by construction and must not be \
             warned about on every sweep"
        );

        // Assert the query's own contract too. The sweep result above is
        // also satisfied by the ready/expected split, so without this the
        // test would pass even if `failed` rows leaked back into the
        // spared set.
        let spared = store.known_alert_clip_paths().await.unwrap();
        assert!(
            !spared.iter().any(|(_, p, _)| p == &rel),
            "a failed alert clip must not be in the spared set: {spared:?}"
        );
    }

    /// A detached USB vault makes every one of its rows absent at once.
    /// That is one event, not one per clip.
    #[tokio::test]
    async fn a_detached_vault_does_not_warn_once_per_clip() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();

        sqlx::query(
            "INSERT INTO storage_backends (handle, kind, config_json)
             VALUES ('usb-GONE', 'usb', '{}')",
        )
        .execute(store.pool())
        .await
        .unwrap();

        // Rows exist; the mount never does.
        for n in 0..3 {
            store
                .open_clip(&NewClip {
                    camera_id: 1,
                    started_at: now,
                    hot_path: format!("usb/GONE/cam1/clip{n}.mp4"),
                    codec: "stub".into(),
                    container: "mp4".into(),
                    hot_handle: "usb-GONE".into(),
                    frame_width: 960,
                    frame_height: 540,
                })
                .await
                .unwrap();
        }

        let cutoff = now - chrono::Duration::days(30);
        let res = sweep_once(&store, &clips_dir, cutoff, Duration::ZERO)
            .await
            .unwrap();

        assert_eq!(
            res.missing, 0,
            "a detached medium must not produce one missing warning per clip"
        );
    }

    /// The alert builder registers the FINAL path but writes
    /// `<name>.partial.mp4`, so the partial is in no known set by
    /// construction. Without the grace window the sweep unlinks it
    /// mid-write and the builder's rename then fails.
    ///
    /// Motion clips are deliberately not exercised here: both recorders
    /// insert their row with the in-flight path, so a motion partial
    /// was always in the known set.
    #[tokio::test]
    async fn an_in_flight_alert_partial_survives_the_orphan_sweep() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();

        let rel = format!(
            "alert/1/{}/{}.mp4",
            now.format("%Y-%m-%d"),
            now.timestamp_millis()
        );
        store
            .insert_alert_clip(&nexus_store::NewAlertClip {
                camera_id: 1,
                started_at: now,
                path: rel.clone(),
            })
            .await
            .unwrap();

        // On disk there is only the partial; the row names the final path.
        let partial = clips_dir.join(&rel).with_extension("partial.mp4");
        tokio::fs::create_dir_all(partial.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&partial, b"still-being-encoded")
            .await
            .unwrap();

        let cutoff = now - chrono::Duration::days(30);
        let res = sweep_once(&store, &clips_dir, cutoff, ORPHAN_MIN_AGE)
            .await
            .unwrap();

        assert!(
            partial.exists(),
            "an in-flight alert partial was unlinked mid-write (orphans={}); \
             the rename to the final path would then fail",
            res.orphans
        );
        assert_eq!(
            res.missing, 0,
            "a building row whose file is still at the partial path must not \
             be reported missing"
        );
    }

    /// USB-vault clips live at `clips_dir/usb/<label>/...` -- inside the swept
    /// tree -- but their rows carry `hot_handle = "usb-<label>"`, which
    /// `known_clip_paths()` used to filter out.
    #[tokio::test]
    async fn a_usb_vault_clip_survives_the_orphan_sweep() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();

        // motion_clips.hot_handle REFERENCES storage_backends(handle),
        // so a vault clip can only exist once its backend is registered.
        sqlx::query(
            "INSERT INTO storage_backends (handle, kind, config_json)
             VALUES ('usb-NEXUS_VAULT', 'usb', '{}')",
        )
        .execute(store.pool())
        .await
        .unwrap();

        let rel = "usb/NEXUS_VAULT/cam1/vaulted.mp4";
        let abs = clips_dir.join(rel);
        tokio::fs::create_dir_all(abs.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&abs, b"vaulted-evidence").await.unwrap();
        store
            .open_clip(&NewClip {
                camera_id: 1,
                started_at: now,
                hot_path: rel.into(),
                codec: "stub".into(),
                container: "mp4".into(),
                hot_handle: "usb-NEXUS_VAULT".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();

        let cutoff = now - chrono::Duration::days(30);
        let res = sweep_once(&store, &clips_dir, cutoff, Duration::ZERO)
            .await
            .unwrap();

        assert!(
            abs.exists(),
            "a USB-vault clip with a live row was deleted by the orphan sweep \
             (orphans={}); its files are under clips_dir but its hot_handle is \
             not 'local'",
            res.orphans
        );
    }

    /// DIAGNOSTIC (issue: orphan sweep vs alert clips). An alert clip
    /// with a live `alert_clips` row must survive the sweep.
    #[tokio::test]
    async fn alert_clip_with_a_row_survives_the_orphan_sweep() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();

        // A real alert clip, laid out exactly as alert_clip_rel_path does:
        // alert/{camera_id}/{YYYY-MM-DD}/{start_unix_ms}.mp4
        let rel = format!(
            "alert/1/{}/{}.mp4",
            now.format("%Y-%m-%d"),
            now.timestamp_millis()
        );
        let abs = clips_dir.join(&rel);
        tokio::fs::create_dir_all(abs.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&abs, b"alert-clip-payload").await.unwrap();

        let id = store
            .insert_alert_clip(&nexus_store::NewAlertClip {
                camera_id: 1,
                started_at: now,
                path: rel.clone(),
            })
            .await
            .expect("insert alert clip row");
        assert!(id > 0, "row must exist");

        let cutoff = now - chrono::Duration::days(30);
        let res = sweep_once(&store, &clips_dir, cutoff, Duration::ZERO)
            .await
            .unwrap();

        assert!(
            abs.exists(),
            "alert clip with a live alert_clips row was deleted by the orphan sweep \
             (orphans={}); the known set did not include alert_clips",
            res.orphans
        );
    }

    /// SPEC-211 — a clip's preview stills, written beside it.
    async fn seed_stills(clip: &Path) -> PathBuf {
        let stills = nexus_pipeline::stills::stills_path(clip);
        tokio::fs::write(&stills, b"\0\0\0\x01j").await.unwrap();
        stills
    }

    #[tokio::test]
    async fn the_orphan_scan_keeps_a_stills_file_beside_a_known_clip() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();
        let (_id, clip) = seed_clip(&store, &clips_dir, 1, now, "cam1/17.partial.mp4").await;
        let stills = seed_stills(&clip).await;

        let res = sweep_once(
            &store,
            &clips_dir,
            now - chrono::Duration::days(30),
            Duration::ZERO,
        )
        .await
        .unwrap();
        assert_eq!((res.orphans, res.missing), (0, 0));
        assert!(stills.exists(), "the stills of a known clip are kept");
    }

    #[tokio::test]
    async fn deleting_a_clip_deletes_its_stills_file() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();
        let (old_id, old) = seed_clip(
            &store,
            &clips_dir,
            1,
            now - chrono::Duration::days(60),
            "cam1/old.mp4",
        )
        .await;
        finish_clip(&store, old_id, now - chrono::Duration::days(60)).await;
        let old_stills = seed_stills(&old).await;

        let res = sweep_once(
            &store,
            &clips_dir,
            now - chrono::Duration::days(30),
            ORPHAN_MIN_AGE,
        )
        .await
        .unwrap();
        assert_eq!(res.evicted, 1);
        assert!(store.get_clip(old_id).await.unwrap().is_none());
        assert!(!old.exists());
        // Inside the orphan grace window: only the eviction removes it.
        assert!(!old_stills.exists(), "the clip's stills go with it");
    }

    #[tokio::test]
    async fn a_stills_file_with_no_clip_is_an_orphan() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();
        let (_id, clip) = seed_clip(&store, &clips_dir, 1, now, "cam1/legit.mp4").await;
        let kept = seed_stills(&clip).await;
        let orphan = seed_stills(&clips_dir.join("cam1").join("gone.mp4")).await;

        let res = sweep_once(
            &store,
            &clips_dir,
            now - chrono::Duration::days(30),
            Duration::ZERO,
        )
        .await
        .unwrap();
        assert_eq!(res.orphans, 1);
        assert!(!orphan.exists(), "stills with no clip are reclaimed");
        assert!(kept.exists());
    }

    #[tokio::test]
    async fn orphan_file_without_row_is_deleted() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();

        // One legit clip (row + file).
        let (_id, legit) = seed_clip(&store, &clips_dir, 1, now, "cam1/legit.mp4").await;
        // One orphan: a file on disk with no DB row. Simulates a
        // crash mid-open BEFORE the insert committed.
        let orphan = clips_dir.join("cam1").join("orphan.mp4");
        tokio::fs::write(&orphan, b"crash-leftover").await.unwrap();

        let cutoff = now - chrono::Duration::days(30); // doesn't trigger retention
        let res = sweep_once(&store, &clips_dir, cutoff, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(res.evicted, 0);
        assert_eq!(res.orphans, 1, "orphan must be unlinked");
        assert_eq!(res.missing, 0);
        assert!(!orphan.exists(), "orphan file should be gone");
        assert!(legit.exists(), "legit file must NOT be touched");
    }

    #[tokio::test]
    async fn missing_file_with_row_is_logged_but_kept() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();

        // Insert a row, then delete the file out from under it.
        let (clip_id, path) = seed_clip(&store, &clips_dir, 1, now, "cam1/gone.mp4").await;
        tokio::fs::remove_file(&path).await.unwrap();

        let cutoff = now - chrono::Duration::days(30);
        let res = sweep_once(&store, &clips_dir, cutoff, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(res.evicted, 0);
        assert_eq!(res.orphans, 0);
        assert_eq!(res.missing, 1, "missing-file count must increment");
        // Row MUST still exist — operator decides whether to delete.
        assert!(
            store.get_clip(clip_id).await.unwrap().is_some(),
            "row must NOT be auto-deleted just because the file is gone"
        );
    }

    /// #343: a `ready` alert clip whose file is gone must not stay
    /// `ready` forever -- the dispatcher would keep resolving it and
    /// shipping every linked alarm clip-less. The sweep flips it to
    /// `evicted`, the state that already means "this alert HAD a clip".
    #[tokio::test]
    async fn a_ready_alert_clip_with_no_file_is_marked_evicted() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();

        let rel = format!(
            "alert/1/{}/{}.mp4",
            now.format("%Y-%m-%d"),
            now.timestamp_millis()
        );
        let id = store
            .insert_alert_clip(&nexus_store::NewAlertClip {
                camera_id: 1,
                started_at: now,
                path: rel.clone(),
            })
            .await
            .unwrap();
        store
            .mark_alert_clip_ready(id, 1000, 10, None)
            .await
            .unwrap();
        // The day directory survives; only the file is gone.
        tokio::fs::create_dir_all(clips_dir.join(&rel).parent().unwrap())
            .await
            .unwrap();

        let cutoff = now - chrono::Duration::days(30);
        let res = sweep_once(&store, &clips_dir, cutoff, Duration::ZERO)
            .await
            .unwrap();

        assert_eq!(res.missing, 1);
        let row = store.get_alert_clip(id).await.unwrap().unwrap();
        assert_eq!(
            row.state, "evicted",
            "a fileless ready alert clip must be evicted"
        );
    }

    #[tokio::test]
    async fn run_retention_runs_first_tick_then_shuts_down_on_signal() {
        let (store, _dir, clips_dir) = fixture().await;
        let now = Utc::now();
        let (old_id, old_path) = seed_clip(
            &store,
            &clips_dir,
            1,
            now - chrono::Duration::days(60),
            "cam1/old.mp4",
        )
        .await;
        finish_clip(&store, old_id, now - chrono::Duration::days(60)).await;

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let cfg = RetentionConfig {
            clips_dir: clips_dir.clone(),
            retention_days: 30,
            outbox_retention_days: 30,
            interval: Duration::from_secs(3600), // long; we only want the first tick
        };
        let store2 = store.clone();
        let handle = tokio::spawn(async move {
            run_retention(cfg, store2, async {
                let _ = rx.await;
            })
            .await;
        });

        // Wait long enough for the immediate first tick to land.
        for _ in 0..50 {
            if !old_path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            !old_path.exists(),
            "first tick should have evicted the stale file"
        );

        let _ = tx.send(());
        // Shutdown should be fast — no waiting for the next interval.
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("retention task did not shut down promptly")
            .expect("retention task panicked");
    }

    #[tokio::test]
    async fn catch_up_drains_more_than_one_daily_batch_and_spares_open_clips() {
        let (store, _dir, clips_dir) = fixture().await;
        let old = (Utc::now() - chrono::Duration::days(60)).to_rfc3339();
        sqlx::query(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 1201)
             INSERT INTO motion_clips (camera_id, started_at, ended_at, hot_handle, hot_path)
             SELECT 1, ?, ?, 'local', 'cam1/old-' || x || '.mp4' FROM n",
        )
        .bind(&old)
        .bind(&old)
        .execute(store.pool())
        .await
        .unwrap();
        let (open_id, open_path) = seed_clip(
            &store,
            &clips_dir,
            1,
            Utc::now() - chrono::Duration::days(90),
            "cam1/open.mp4",
        )
        .await;
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let cfg = RetentionConfig {
            clips_dir,
            retention_days: 30,
            outbox_retention_days: 0,
            interval: Duration::from_secs(3600),
        };
        let task_store = store.clone();
        let catch_up_started = Instant::now();
        let handle = tokio::spawn(run_retention(cfg, task_store, async {
            let _ = rx.await;
        }));
        // This checks eventual scheduling; throughput is measured below, not a latency assertion.
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let remaining: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM motion_clips WHERE ended_at IS NOT NULL",
                )
                .fetch_one(store.pool())
                .await
                .unwrap();
                if remaining <= 1101 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // The new row sorts behind the current keyset cursor. The
            // fixed-cutoff cycle must notice it at end and start a new pass.
            let late_old = (Utc::now() - chrono::Duration::days(70)).to_rfc3339();
            sqlx::query(
                "INSERT INTO motion_clips (camera_id, started_at, ended_at, hot_handle, hot_path)
                 VALUES (1, ?, ?, 'local', 'cam1/late-old.mp4')",
            )
            .bind(&late_old)
            .bind(&late_old)
            .execute(store.pool())
            .await
            .unwrap();
            loop {
                let remaining: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM motion_clips WHERE ended_at IS NOT NULL",
                )
                .fetch_one(store.pool())
                .await
                .unwrap();
                if remaining == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("catch-up stalled after its first batch");
        eprintln!(
            "retention throughput: clips=1202 elapsed_ms={} clips_per_day={:.0}",
            catch_up_started.elapsed().as_millis(),
            1202.0 * 86400.0 / catch_up_started.elapsed().as_secs_f64()
        );
        assert!(open_path.exists());
        assert!(store.get_clip(open_id).await.unwrap().is_some());
        tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("shutdown stalled")
            .unwrap();
    }

    #[tokio::test]
    async fn failed_unlink_keeps_pending_locator_but_does_not_starve_later_clips() {
        let (store, _dir, clips_dir) = fixture().await;
        let old = Utc::now() - chrono::Duration::days(60);
        let (failed_id, failed_path) = seed_clip(&store, &clips_dir, 1, old, "cam1/bad.mp4").await;
        finish_clip(&store, failed_id, old).await;
        tokio::fs::remove_file(&failed_path).await.unwrap();
        tokio::fs::create_dir(&failed_path).await.unwrap();
        let (later_id, later_path) = seed_clip(
            &store,
            &clips_dir,
            1,
            old + chrono::Duration::seconds(1),
            "cam1/later.mp4",
        )
        .await;
        finish_clip(&store, later_id, old + chrono::Duration::seconds(1)).await;

        let batch = sweep_retention_batch(
            &store,
            &clips_dir,
            Utc::now() - chrono::Duration::days(30),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            (batch.processed, batch.deleted, batch.errors.len()),
            (2, 1, 1)
        );
        assert!(store.get_clip(failed_id).await.unwrap().is_none());
        assert!(store
            .pending_clip_deletion(failed_id)
            .await
            .unwrap()
            .is_some());
        assert!(failed_path.exists());
        assert!(store.get_clip(later_id).await.unwrap().is_none());
        assert!(!later_path.exists());

        tokio::fs::remove_dir(&failed_path).await.unwrap();
        tokio::fs::write(&failed_path, b"now removable")
            .await
            .unwrap();
        sqlx::query("UPDATE motion_clip_deletions SET unlink_updated_at = '2000-01-01T00:00:00.000Z' WHERE clip_id = ?")
            .bind(failed_id).execute(store.pool()).await.unwrap();
        let never = std::future::pending();
        tokio::pin!(never);
        sweep_pending_deletions(&store, &clips_dir, &mut 0, never.as_mut())
            .await
            .unwrap();
        assert!(store
            .pending_clip_deletion(failed_id)
            .await
            .unwrap()
            .is_none());
        assert!(store.get_clip(failed_id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn cold_only_prefix_does_not_hide_later_expired_local_file() {
        let (store, _dir, clips_dir) = fixture().await;
        let older = (Utc::now() - chrono::Duration::days(70)).to_rfc3339();
        sqlx::query("INSERT INTO storage_backends (handle, kind, config_json) VALUES ('archive', 'lan', '{}')")
            .execute(store.pool()).await.unwrap();
        sqlx::query(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 501)
             INSERT INTO motion_clips (camera_id, started_at, ended_at, cold_handle, cold_path, cold_uploaded_at)
             SELECT 1, ?, ?, 'archive', 'cold/' || x || '.mp4', ? FROM n",
        )
        .bind(&older)
        .bind(&older)
        .bind(&older)
        .execute(store.pool()).await.unwrap();
        let local_start = Utc::now() - chrono::Duration::days(60);
        let (local_id, local_path) =
            seed_clip(&store, &clips_dir, 1, local_start, "cam1/local.mp4").await;
        finish_clip(&store, local_id, local_start).await;

        let cutoff = Utc::now() - chrono::Duration::days(30);
        let first = sweep_retention_batch(&store, &clips_dir, cutoff, None)
            .await
            .unwrap();
        assert!(first.has_more);
        // A restarted engine has no in-memory cursor; deleted rows are
        // durable progress, so it resumes from the oldest remaining row.
        let mut cursor = None;
        let mut deleted = first.deleted;
        loop {
            let batch = sweep_retention_batch(&store, &clips_dir, cutoff, cursor)
                .await
                .unwrap();
            deleted += batch.deleted;
            cursor = batch.cursor;
            if !batch.has_more {
                break;
            }
        }
        assert_eq!(deleted, 502);
        assert!(!local_path.exists());
        assert!(store.get_clip(local_id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn cancellation_before_deletion_leaves_clip_and_file_intact() {
        let (store, _dir, clips_dir) = fixture().await;
        let old = Utc::now() - chrono::Duration::days(60);
        let (id, path) = seed_clip(&store, &clips_dir, 1, old, "cam1/cancel.mp4").await;
        finish_clip(&store, id, old).await;
        let mut shutdown = std::future::ready(());
        let batch = sweep_retention_batch_with_shutdown(
            &store,
            &clips_dir,
            Utc::now() - chrono::Duration::days(30),
            None,
            std::pin::Pin::new(&mut shutdown),
        )
        .await
        .unwrap();
        assert!(batch.cancelled);
        assert_eq!(batch.deleted, 0);
        assert!(path.exists());
        assert!(store.get_clip(id).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn bounded_retention_preserves_owned_finished_clip_and_its_files() {
        let (store, _dir, clips_dir) = fixture().await;
        let old = Utc::now() - chrono::Duration::days(60);
        let (id, path) = seed_clip(&store, &clips_dir, 1, old, "cam1/owned.mp4").await;
        finish_clip(&store, id, old).await;
        let _owner = store.clip_operation_lock(id).read_owned().await;
        let batch = sweep_retention_batch(
            &store,
            &clips_dir,
            Utc::now() - chrono::Duration::days(30),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            batch.deleted, 0,
            "retention must serialize against finalization and uploads"
        );
        assert_eq!(batch.deferred, 1);
        assert!(path.exists());
        assert!(store.get_clip(id).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn bounded_retention_yields_with_a_physical_locator_after_one_child_batch() {
        let (store, _dir, clips_dir) = fixture().await;
        let old = Utc::now() - chrono::Duration::days(60);
        let (id, path) = seed_clip(&store, &clips_dir, 1, old, "cam1/bounded.mp4").await;
        finish_clip(&store, id, old).await;
        sqlx::query("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 1025) INSERT INTO motion_events (camera_id, clip_id, track_id, kind, captured_at, bbox_x1, bbox_y1, bbox_x2, bbox_y2, label, confidence) SELECT 1, ?, x, 'updated', '2026-01-01', 0, 0, 1, 1, 'person', 0.9 FROM n")
            .bind(id).execute(store.pool()).await.unwrap();
        let batch = sweep_retention_batch(
            &store,
            &clips_dir,
            Utc::now() - chrono::Duration::days(30),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            batch.deleted, 0,
            "a scheduling budget cannot interrupt an atomic cascade"
        );
        assert!(path.exists(), "unlink must wait for bounded child drain");
        let remaining: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM motion_events WHERE clip_id = ?")
                .bind(id)
                .fetch_one(store.pool())
                .await
                .unwrap();
        assert_eq!(remaining, 513);
    }

    #[tokio::test]
    async fn bounded_retention_unlink_failure_keeps_a_hidden_retryable_locator() {
        let (store, _dir, clips_dir) = fixture().await;
        let old = Utc::now() - chrono::Duration::days(60);
        let (id, path) = seed_clip(&store, &clips_dir, 1, old, "cam1/blocked.mp4").await;
        finish_clip(&store, id, old).await;
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        let batch = sweep_retention_batch(
            &store,
            &clips_dir,
            Utc::now() - chrono::Duration::days(30),
            None,
        )
        .await
        .unwrap();
        assert_eq!(batch.deleted, 0);
        assert!(
            store.get_clip(id).await.unwrap().is_none(),
            "failed unlink must leave logically deleted work for independent retry"
        );
        let row: (String, String, Option<String>) = sqlx::query_as("SELECT media_unlink, stills_unlink, deleted_at FROM motion_clip_deletions WHERE clip_id = ?").bind(id).fetch_one(store.pool()).await.unwrap();
        assert_eq!(row, ("failed".into(), "not_found".into(), None));
    }

    #[tokio::test]
    async fn bounded_retention_protected_row_does_not_pin_the_daily_cycle() {
        let (store, _dir, clips_dir) = fixture().await;
        let old = Utc::now() - chrono::Duration::days(60);
        let (protected, protected_path) =
            seed_clip(&store, &clips_dir, 1, old, "cam1/protected.mp4").await;
        finish_clip(&store, protected, old).await;
        let _owner = store.clip_operation_lock(protected).read_owned().await;
        let (later, later_path) = seed_clip(
            &store,
            &clips_dir,
            1,
            old + chrono::Duration::seconds(1),
            "cam1/later.mp4",
        )
        .await;
        finish_clip(&store, later, old).await;
        seed_outbox(&store, "first-cycle", "sent", 100)
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let worker_store = store.clone();
        let worker = tokio::spawn(run_retention(
            RetentionConfig {
                clips_dir: clips_dir.clone(),
                retention_days: 30,
                outbox_retention_days: 1,
                interval: Duration::from_millis(100),
            },
            worker_store,
            async {
                let _ = rx.await;
            },
        ));
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let first: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM alert_sink_outbox WHERE event_id = 'first-cycle')",
                )
                .fetch_one(store.pool())
                .await
                .unwrap();
                if !first && !later_path.exists() {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("first daily cycle must scan past the protected row");
        seed_outbox(&store, "next-cycle", "sent", 100)
            .await
            .unwrap();
        let progressed = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let next: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM alert_sink_outbox WHERE event_id = 'next-cycle')",
                )
                .fetch_one(store.pool())
                .await
                .unwrap();
                if !next {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok();
        tx.send(()).unwrap();
        worker.await.unwrap();
        assert!(progressed, "a protected expired clip pinned the old cutoff and prevented the next daily outbox sweep");
        assert!(protected_path.exists());
        assert!(store.get_clip(protected).await.unwrap().is_some());
        assert!(!later_path.exists());
    }

    #[tokio::test]
    async fn bounded_retention_overdue_pending_yields_a_due_daily_turn() {
        tokio::time::pause();
        let mut daily = interval(Duration::from_secs(1));
        let mut pending = interval(Duration::from_secs(1));
        daily.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        pending.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut prefer_daily = false;
        let never = std::future::pending();
        tokio::pin!(never);
        let first =
            next_retention_tick(&mut daily, &mut pending, &mut prefer_daily, never.as_mut()).await;
        // A pending page took longer than its scheduling period. Both jobs
        // are now overdue; the previous winner must yield the next turn.
        tokio::time::advance(Duration::from_secs(2)).await;
        let second =
            next_retention_tick(&mut daily, &mut pending, &mut prefer_daily, never.as_mut()).await;
        assert_ne!(
            first, second,
            "overdue pending work monopolized both due job turns"
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        let mut stopped = std::future::ready(());
        assert_eq!(
            next_retention_tick(
                &mut daily,
                &mut pending,
                &mut prefer_daily,
                std::pin::Pin::new(&mut stopped)
            )
            .await,
            None
        );
    }

    #[tokio::test]
    async fn bounded_pending_worker_runs_with_empty_active_views_and_retries_after_restart() {
        let (store, dir, clips_dir) = fixture().await;
        let old = Utc::now() - chrono::Duration::days(60);
        let (failed, failed_path) = seed_clip(&store, &clips_dir, 1, old, "cam1/failed.mp4").await;
        finish_clip(&store, failed, old).await;
        std::fs::remove_file(&failed_path).unwrap();
        std::fs::create_dir(&failed_path).unwrap();
        let row = store.get_clip(failed).await.unwrap().unwrap();
        let guard = store
            .claim_retention_clip(&row, Utc::now())
            .await
            .unwrap()
            .unwrap();
        assert!(
            continue_clip_deletion(&store, &clips_dir, failed, &guard)
                .await
                .unwrap()
                .failed
        );
        drop(guard);
        let (later, later_path) = seed_clip(&store, &clips_dir, 1, old, "cam1/later.mp4").await;
        finish_clip(&store, later, old).await;
        sqlx::query("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 1025) INSERT INTO motion_events (camera_id, clip_id, track_id, kind, captured_at, bbox_x1, bbox_y1, bbox_x2, bbox_y2, label, confidence) SELECT 1, ?, x, 'updated', '2026-01-01', 0, 0, 1, 1, 'person', 0.9 FROM n")
            .bind(later).execute(store.pool()).await.unwrap();
        let row = store.get_clip(later).await.unwrap().unwrap();
        drop(
            store
                .claim_retention_clip(&row, Utc::now())
                .await
                .unwrap()
                .unwrap(),
        );
        store.delete_camera(1).await.unwrap();
        assert!(store.cameras_with_clips().await.unwrap().is_empty());
        sweep_orphans_once(&store, &clips_dir, Duration::ZERO)
            .await
            .unwrap();
        assert!(
            later_path.exists(),
            "orphan scanning must spare pending deleted-camera locators"
        );

        let (tx, rx) = tokio::sync::oneshot::channel();
        let worker_store = store.clone();
        let cfg = RetentionConfig {
            clips_dir: clips_dir.clone(),
            retention_days: 365,
            outbox_retention_days: 0,
            interval: Duration::from_secs(86400),
        };
        let worker = tokio::spawn(run_retention(cfg, worker_store, async {
            let _ = rx.await;
        }));
        tokio::time::timeout(Duration::from_secs(8), async {
            while store.pending_clip_deletion(later).await.unwrap().is_some() {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("pending work must run independently of the daily retention cutoff");
        assert!(!later_path.exists());
        assert!(
            store.pending_clip_deletion(failed).await.unwrap().is_some(),
            "one failed path must back off without starving later work"
        );
        tx.send(()).unwrap();
        worker.await.unwrap();
        std::fs::remove_dir(&failed_path).unwrap();
        std::fs::write(&failed_path, b"retry").unwrap();
        sqlx::query("UPDATE motion_clip_deletions SET unlink_updated_at = '2000-01-01T00:00:00.000Z' WHERE clip_id = ?").bind(failed).execute(store.pool()).await.unwrap();
        store.pool().close().await;
        drop(store);
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!("sqlite:{}", dir.path().join("nexus.db").display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: dir.path().join("unused.duckdb"),
            })
            .await
            .unwrap(),
        );
        let never = std::future::pending();
        tokio::pin!(never);
        sweep_pending_deletions(&store, &clips_dir, &mut 0, never.as_mut())
            .await
            .unwrap();
        assert!(!failed_path.exists());
        let journal: (String, bool) = sqlx::query_as(
            "SELECT reason, deleted_at IS NOT NULL FROM motion_clip_deletions WHERE clip_id = ?",
        )
        .bind(failed)
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(journal, ("retention".into(), true));
    }

    #[tokio::test]
    async fn bounded_pending_finalization_retry_preserves_observed_unlinks() {
        let (store, _dir, clips_dir) = fixture().await;
        let old = Utc::now() - chrono::Duration::days(60);
        let (id, path) = seed_clip(&store, &clips_dir, 1, old, "cam1/final.mp4").await;
        finish_clip(&store, id, old).await;
        let stills = nexus_pipeline::stills::stills_path(&path);
        std::fs::write(&stills, b"stills").unwrap();
        let row = store.get_clip(id).await.unwrap().unwrap();
        let guard = store
            .claim_retention_clip(&row, Utc::now())
            .await
            .unwrap()
            .unwrap();
        sqlx::query("CREATE TRIGGER reject_final_delete BEFORE DELETE ON motion_clips BEGIN SELECT RAISE(ABORT, 'injected finalization interruption'); END").execute(store.pool()).await.unwrap();
        assert!(continue_clip_deletion(&store, &clips_dir, id, &guard)
            .await
            .is_err());
        assert!(!path.exists());
        assert!(!stills.exists());
        let row: (String, String, Option<String>) = sqlx::query_as("SELECT media_unlink, stills_unlink, deleted_at FROM motion_clip_deletions WHERE clip_id = ?").bind(id).fetch_one(store.pool()).await.unwrap();
        assert_eq!(row, ("removed".into(), "removed".into(), None));
        assert!(store.clip_operation_lock(id).try_read_owned().is_err());
        drop(guard);
        sqlx::query("DROP TRIGGER reject_final_delete")
            .execute(store.pool())
            .await
            .unwrap();
        let never = std::future::pending();
        tokio::pin!(never);
        sweep_pending_deletions(&store, &clips_dir, &mut 0, never.as_mut())
            .await
            .unwrap();
        let row: (String, String, bool) = sqlx::query_as("SELECT media_unlink, stills_unlink, deleted_at IS NOT NULL FROM motion_clip_deletions WHERE clip_id = ?").bind(id).fetch_one(store.pool()).await.unwrap();
        assert_eq!(row, ("removed".into(), "removed".into(), true));
    }

    #[tokio::test]
    async fn bounded_pending_unlink_outcomes_are_independent_and_cancel_is_safe() {
        for media_fails in [true, false] {
            let (store, _dir, clips_dir) = fixture().await;
            let old = Utc::now() - chrono::Duration::days(60);
            let (id, path) = seed_clip(&store, &clips_dir, 1, old, "cam1/independent.mp4").await;
            finish_clip(&store, id, old).await;
            let stills = nexus_pipeline::stills::stills_path(&path);
            if media_fails {
                std::fs::remove_file(&path).unwrap();
                std::fs::create_dir(&path).unwrap();
                std::fs::write(&stills, b"stills").unwrap();
            } else {
                std::fs::create_dir(&stills).unwrap();
            }
            let row = store.get_clip(id).await.unwrap().unwrap();
            drop(
                store
                    .claim_retention_clip(&row, Utc::now())
                    .await
                    .unwrap()
                    .unwrap(),
            );
            let mut stopped = std::future::ready(());
            sweep_pending_deletions(&store, &clips_dir, &mut 0, std::pin::Pin::new(&mut stopped))
                .await
                .unwrap();
            assert!(path.exists());
            assert!(stills.exists());
            let guard = store.clip_operation_lock(id).write_owned().await;
            let step = continue_clip_deletion(&store, &clips_dir, id, &guard)
                .await
                .unwrap();
            assert!(step.failed);
            assert!(!step.deleted);
            assert!(step.freed_bytes > 0);
            let row: (String, String) = sqlx::query_as(
                "SELECT media_unlink, stills_unlink FROM motion_clip_deletions WHERE clip_id = ?",
            )
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
            let expected = if media_fails {
                ("failed", "removed")
            } else {
                ("removed", "failed")
            };
            assert_eq!(row, (expected.0.into(), expected.1.into()));
        }
    }

    #[tokio::test]
    async fn bounded_pending_rejects_escaping_paths_and_symlink_ancestors() {
        let (store, dir, clips_dir) = fixture().await;
        let outside = dir.path().join("outside.mp4");
        std::fs::write(&outside, b"keep").unwrap();
        let old = Utc::now() - chrono::Duration::days(60);
        let mut paths = vec![
            "../outside.mp4".to_owned(),
            outside.to_string_lossy().into_owned(),
        ];
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(dir.path(), clips_dir.join("escape")).unwrap();
            paths.push("escape/outside.mp4".into());
        }
        for rel in paths {
            let id = store
                .open_clip(&NewClip {
                    camera_id: 1,
                    started_at: old,
                    hot_path: rel,
                    hot_handle: "local".into(),
                    codec: "stub".into(),
                    container: "mp4".into(),
                    frame_width: 960,
                    frame_height: 540,
                })
                .await
                .unwrap();
            finish_clip(&store, id, old).await;
            let row = store.get_clip(id).await.unwrap().unwrap();
            let guard = store
                .claim_retention_clip(&row, Utc::now())
                .await
                .unwrap()
                .unwrap();
            let step = continue_clip_deletion(&store, &clips_dir, id, &guard)
                .await
                .unwrap();
            assert!(step.failed);
            assert!(!step.deleted);
            assert_eq!(step.freed_bytes, 0);
            assert_eq!(std::fs::read(&outside).unwrap(), b"keep");
        }
    }

    #[tokio::test]
    #[ignore = "manual synthetic writer-latency benchmark"]
    async fn large_cascade_with_concurrent_recording_writes_benchmark() {
        let (store, _dir, clips_dir) = fixture().await;
        let old = Utc::now() - chrono::Duration::days(60);
        let (id, _) = seed_clip(&store, &clips_dir, 1, old, "cam1/large.mp4").await;
        finish_clip(&store, id, old).await;
        for _ in 0..64 {
            sqlx::query(
                "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 1024)
                 INSERT INTO motion_events (camera_id, clip_id, track_id, kind, captured_at,
                   bbox_x1, bbox_y1, bbox_x2, bbox_y2, label, confidence)
                 SELECT 1, ?, x, 'updated', ?, 0, 0, 1, 1, 'person', 0.9 FROM n",
            )
            .bind(id)
            .bind(old.to_rfc3339())
            .execute(store.pool())
            .await
            .unwrap();
        }
        let writer_store = store.clone();
        let writer = tokio::spawn(async move {
            let mut max_write = Duration::ZERO;
            for i in 0..32 {
                let now = Utc::now();
                let started = Instant::now();
                let clip_id = writer_store
                    .open_clip(&NewClip {
                        camera_id: 1,
                        started_at: now,
                        hot_path: format!("cam1/new-{i}.mp4"),
                        codec: "stub".into(),
                        container: "mp4".into(),
                        hot_handle: "local".into(),
                        frame_width: 960,
                        frame_height: 540,
                    })
                    .await
                    .unwrap();
                finish_clip(&writer_store, clip_id, now).await;
                max_write = max_write.max(started.elapsed());
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            max_write
        });
        tokio::task::yield_now().await;
        let deletion_started = Instant::now();
        let batch = sweep_retention_batch(
            &store,
            &clips_dir,
            Utc::now() - chrono::Duration::days(30),
            None,
        )
        .await
        .unwrap();
        assert_eq!(batch.deleted, 0);
        let mut batches = 1;
        let mut writers_before_completion = 0;
        while store.pending_clip_deletion(id).await.unwrap().is_some() {
            let guard = store.clip_operation_lock(id).write_owned().await;
            let step = continue_clip_deletion(&store, &clips_dir, id, &guard)
                .await
                .unwrap();
            assert!(step.child_rows <= 512);
            batches += 1;
            writers_before_completion = sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM motion_clips WHERE id > ? AND ended_at IS NOT NULL",
            )
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
            tokio::task::yield_now().await;
        }
        let elapsed = deletion_started.elapsed();
        let max_write = writer.await.unwrap();
        assert!(
            writers_before_completion > 0,
            "a recording writer must progress before the large deletion completes"
        );
        let remaining: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM motion_events WHERE clip_id = ?")
                .bind(id)
                .fetch_one(store.pool())
                .await
                .unwrap();
        assert_eq!(remaining, 0);
        eprintln!(
            "retention benchmark: 65536 events, batches={}, delete_ms={}, max_recording_write_ms={}, writers_before_completion={}",
            batches, elapsed.as_millis(), max_write.as_millis(), writers_before_completion
        );
    }
}
