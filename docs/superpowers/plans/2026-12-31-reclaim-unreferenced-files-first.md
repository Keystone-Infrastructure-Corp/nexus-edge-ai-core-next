# Reclaim Unreferenced Files First Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task, inside the repository's required implement-loop (AGENTS.md). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Under disk pressure, never destroy a clip that has not uploaded while unreferenced files remain reclaimable under `clips_dir`.

**Architecture:** Removing a camera deletes its `motion_clips` and `alert_clips` rows (`Store::cleanup_camera_batch`) but leaves the files for the orphan scan, which runs only at engine start and every 24 hours. Pressure reclaim cannot see those files, so it falls through to unique footage. Add the existing orphan scan as a pressure tier, after redundant uploaded copies and pending deletions and before any unique footage.

**Tech Stack:** Rust, Tokio, SQLx/SQLite. No new dependency, migration, config key or wire change.

**Spec:** BUG-433 in the cloud vault, plus the Cause section below. Related: BUG-427, BUG-428.

## Cause

- 2026-12-31, 0.1.249 core: until 19:37 UTC every low-disk episode recovered by dropping about 5 GB of uploaded copies, with zero hard evictions. At 19:37 to 19:38 the cameras were removed, then re-added.
- At 21:21 the next episode dropped all 361 uploaded copies (4.9 GB) and did not reach the 20% recovery level (low watermark 15 plus `HYSTERESIS_PCT` 5). Unique clips past the 30-minute grace were then lost.
- Disk use was 86 GB; clips queued for upload held about 1.8 GB. 0.1.250 does not change this path.
- **Confirmed:** restarting the engine at 02:33:52 UTC on 2027-01-01 ran the orphan scan and raised free space from 17.4% to 72.9%, about 58 GB, in just over a minute.

## Global Constraints

- Work from `origin/main` at `c9b22dd1` or later, in this worktree.
- Keep every protection in `sweep_orphans_once`: `ORPHAN_MIN_AGE` (1 hour), the `clip_path_is_owned` check, and the final reference query.
- Keep `FINISHED_CLIP_GRACE_MINUTES` (30) and the order: uploaded copies, pending deletions, unreferenced files, quarantined, unique.
- A failing scan must not block reclaim indefinitely: a full disk stops recording.

## Review Focus

1. A file still being written, or under an hour old, with no row: it must survive.
2. The scan errors on every attempt: one reclaim tick is skipped per retry, and eviction proceeds for 60 seconds in between, whatever the tick interval.
3. Nothing is unreferenced and pressure persists: the directory walk must not repeat for every evicted clip.
4. A removed camera's alert clip files: reclaimed the same way as motion clips.
5. Uploaded copies still exist: they go first, and no directory walk happens.

## Known limits (accepted)

- While a removed camera's rows are still being purged, its files count as referenced. Reclaim retries every 60 seconds and skips one tick each time; the ticks between can still evict unique clips.
- A removed camera's last hour of files waits for `ORPHAN_MIN_AGE`.

---

### Task 1: Add the unreferenced-file tier

**Files:**
- Modify: `crates/nexus-engine/src/retention.rs` (`sweep_orphans_once`, `ORPHAN_MIN_AGE`: visibility only)
- Modify: `crates/nexus-engine/src/storage_safety.rs` (`EvictionCursor`, `evict_one`, the `pressure_reclaim` tier comment, tests)

**Interfaces:**
- Consumes: `async fn sweep_orphans_once(store: &Arc<Store>, clips_dir: &Path, orphan_min_age: Duration) -> anyhow::Result<SweepResult>`; `SweepResult.orphans: usize`.
- Produces: both retention items become `pub(crate)`; `EvictionCursor` gains `orphan_scan_after: Option<tokio::time::Instant>` and `scan_ended_tick: bool`; new `const ORPHAN_SCAN_WAIT: Duration = Duration::from_secs(60)`. `evict_one` keeps its signature.

- [ ] **Step 1: Write the failing regression** in the `storage_safety.rs` test module. `age_snapshot` already backdates mtime by exactly one hour; add a sibling `age_file(path: &Path)` that backdates by two hours.

```rust
#[tokio::test]
async fn removed_camera_files_are_reclaimed_before_unique_footage() {
    let (store, _dir, clips_dir) = build_store_with_mixed_clips(1, 0, 2).await;
    let mut camera = store.list_cameras().await.unwrap().remove(0);
    camera.id = 2;
    store.upsert_camera(&camera).await.unwrap();
    for rel in ["1/clip_0000.mp4", "1/clip_0001.mp4"] {
        age_file(&clips_dir.join(rel));
    }
    // Unique footage on the surviving camera, past the 30-minute grace.
    let ended = Utc::now() - chrono::Duration::hours(1);
    let unique = store
        .open_clip(&NewClip {
            camera_id: 2,
            started_at: ended,
            hot_path: "unique.mp4".into(),
            codec: "stub".into(),
            container: "mp4".into(),
            hot_handle: "local".into(),
            frame_width: 960,
            frame_height: 540,
        })
        .await
        .unwrap();
    store
        .close_clip(
            unique,
            &nexus_store::ClipClose {
                ended_at: ended,
                duration_ms: 1000,
                size_bytes: 1,
                hot_path: Some("unique.mp4".into()),
                sha256: Some("u".into()),
            },
        )
        .await
        .unwrap();
    tokio::fs::write(clips_dir.join("unique.mp4"), b"u").await.unwrap();
    store.delete_camera(1).await.unwrap();
    while store.cleanup_camera_batch().await.unwrap() {}
    assert!(clips_dir.join("1/clip_0000.mp4").exists(), "purge leaves the files");

    let bus: Arc<dyn Bus> = Arc::new(nexus_bus::BroadcastBus::new(64));
    let mut cursor = EvictionCursor::default();
    assert!(!evict_one(&store, &clips_dir, &bus, &mut cursor).await.unwrap());

    assert!(!clips_dir.join("1/clip_0000.mp4").exists());
    assert!(!clips_dir.join("1/clip_0001.mp4").exists());
    assert!(clips_dir.join("unique.mp4").exists());
    assert!(store.get_clip(unique).await.unwrap().is_some());
}
```

- [ ] **Step 2: Run it and confirm the intended failure**

Run: `cargo test -p nexus-engine removed_camera_files_are_reclaimed_before_unique_footage`
Expected: FAIL on `!clips_dir.join("1/clip_0000.mp4").exists()`, because the unique clip was evicted instead.

- [ ] **Step 3: Add the tier to `evict_one`**, directly after the `has_pending_clip_deletions` check and before `let cutoff`. Skip it while `orphan_scan_after` is in the future. Outcomes:

| Scan result | Next scan | `evict_one` |
|---|---|---|
| `orphans > 0` | 60 s after the next step that reaches this tier | `info!`, return `Ok(false)`: the tick ends and the next one measures free space first |
| `orphans == 0`, no purge running | 60 s after the scan | fall through to quarantined, then unique |
| `orphans == 0`, `deleted_cameras` not empty | 60 s after the next step that reaches this tier | return `Ok(false)` |
| `Err` | 60 s after the next step that reaches this tier | `warn!`, return `Ok(false)` |

Independent review changed the first and third rows: returning `Ok(true)` let up to seven unique clips go before the caller's next probe, and a scan during a purge armed a 10-minute wait. A second review replaced that wait with 60 seconds everywhere, and starts it at the next step when a scan ended the tick: otherwise files passing the minimum age one by one, or a lasting fault with a tick interval over 60 seconds, could end every tick and let the disk fill. Later reviews made the loop clear both the wait and `scan_ended_tick` once the disk recovers, so each low-disk episode scans first. Accepted limit: if uploaded copies keep reclaim busy after a scan ended a tick, the first 60 seconds at this tier evict before the next scan.

Pass `ORPHAN_MIN_AGE`. Insert the tier into the numbered list in the `pressure_reclaim` doc comment.

- [ ] **Step 4: Run the regression**

Run: same command as Step 2. Expected: PASS.

- [ ] **Step 5: Add the Review Focus tests**, each calling `evict_one` directly:
  - `young_unreferenced_file_survives_pressure`: a just-written file with no row still exists after the call.
  - `failed_orphan_scan_skips_one_step_then_evicts`: drop the `active_alert_clips` view so the scan's alert query fails. The first call returns `Ok(false)` and the unique clip remains; the second call, same cursor, evicts it. If dropping the view also breaks the unique-eviction path, inject the error with a `#[cfg(test)]` hook instead.
  - `empty_orphan_scan_is_not_repeated_within_the_cooldown`: after one call that finds nothing, add a backdated unreferenced file. The next call with the same cursor evicts a unique clip and leaves that file. Once the wait has passed, the next call removes the file.
  - `trickling_orphans_do_not_hold_off_reclaim`: after a scan that freed a file, a second eligible file does not end another tick; the next call evicts a unique clip.
  - `removed_camera_alert_file_is_reclaimed_under_pressure`: a backdated `alert/1/a.mp4` whose `alert_clips` row was purged with its camera is removed.
  - `uploaded_copies_go_before_unreferenced_files`: with one uploaded clip and one backdated unreferenced file, the first call clears the uploaded clip's `hot_path`, leaves the file, and leaves `orphan_scan_after` as `None`.

- [ ] **Step 6: Run the affected suites**

Run: `cargo test -p nexus-engine storage_safety && cargo test -p nexus-engine retention && cargo test -p nexus-engine cold_replicator && cargo clippy -p nexus-engine --all-targets -- -D warnings`
Expected: all pass, no warnings. Then run the Linux validation AGENTS.md requires.

- [ ] **Step 7: Commit**

```bash
git add crates/nexus-engine/src/retention.rs crates/nexus-engine/src/storage_safety.rs docs/superpowers/plans/2026-12-31-reclaim-unreferenced-files-first.md
git commit -m "[nexus-engine] Reclaim unreferenced files before unique footage"
```

### Task 2: Record the bug

**Files:**
- Create: one BUG record in `nexus-cloud-console/.obsidian-vault/bugs/`, from `_template-bug.md`

- [ ] **Step 1:** Get the number with `cargo xtask vault-next bug` (open PRs already reach BUG-432) and re-check it at merge.
- [ ] **Step 2:** Record the symptom, cause, resolution and the restart result. Cross-link BUG-427 and BUG-428.
- [ ] **Step 3:** Run `cargo xtask check-vault`. Expected: pass. Open it as the paired cloud PR.

## Rollout acceptance

1. Dev core first. Do not fill a disk or remove production cameras to force the case; the regression test covers it.
2. The affected core after promotion to beta: over 48 hours that include a natural low-disk episode, `evicted_before_upload_count` stays 0 while any unreferenced file older than an hour exists, and the episode recovers to at least 20% free.
3. Until a core has this release, restart its engine after removing cameras, once the purge has finished and the files are over an hour old.

## Out of scope

- Upload throughput at this site: 2.1 GB uploaded against 2.8 GB recorded in one hour, cause unknown.
- The storage API reports `ok` between 15% and 20% free while the engine is still reclaiming, because `derive_watermark_state` ignores hysteresis. This hid the problem and deserves its own fix.
