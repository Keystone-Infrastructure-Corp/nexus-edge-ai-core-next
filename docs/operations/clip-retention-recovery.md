# Clip retention recovery

This procedure accompanies edge issues 468 and 469. Deploying an eviction fix prevents future avoidable loss; it cannot recreate clips already deleted before upload. Use cloud and surviving local copies to inventory recoverable footage separately.

## Observe before maintenance

Capture the engine version, database and clips paths, filesystem identities, available bytes, database size, WAL size, and SQLite `page_size`, `page_count`, and `freelist_count`. Use the diagnostics or storage APIs when available. Keep the measurement time with each snapshot. Do not full-scan a production motion-events table merely to count its rows.

For a database copy opened read-only, these inexpensive statements distinguish logical allocation from reusable space:

```sql
PRAGMA query_only = ON;
PRAGMA page_size;
PRAGMA page_count;
PRAGMA freelist_count;
PRAGMA auto_vacuum;
```

`page_count * page_size` is allocated main-database space; `freelist_count * page_size` is reusable main-database space. Filesystem available space is a different measurement. The WAL may grow while readers hold old snapshots. A successful WAL checkpoint can permit WAL truncation; it does not shrink an `auto_vacuum=NONE` main database.

## Catch up first

After the fixed binary is deployed through the normal release gates, monitor retention backlog, oldest overdue timestamp, batch duration, write errors, upload lag and pressure deletion reasons. Require declining overdue backlog and sustained recording during catch-up. Normal DELETE makes database pages reusable. An initially unchanged database file size is expected; verify that page reuse arrests growth before scheduling a rebuild.

If database and clips directories use separate filesystems, deleting clips cannot fix database-disk pressure. Do not use low database space as a reason to delete recordings from a different disk.

## Rehearse compaction on a disposable copy

Compaction is a separate, explicitly authorized maintenance operation. Never run automatic full VACUUM on a nearly full production disk.

1. Produce a **full** consistent backup using SQLite's backup API, or stop all readers and writers, checkpoint the WAL with `busy = 0` and every log frame checkpointed, then copy the complete database set while it remains offline. A raw copy of the main database while WAL writers run is not a backup. The diagnostics SQLite snapshot is scrubbed: it drops tables and redacts credentials, so **never use it as a restore backup**.
2. Retain the original backup and prove restore/reopen on an isolated host with the same SQLite compatibility and engine version. Prevent that host from enrolling or uploading as the production core.
3. Check `PRAGMA integrity_check` returns `ok` and `PRAGMA foreign_key_check` returns zero rows. Record any pre-existing defect before proceeding.
4. Measure the backup's allocated size and WAL, compacted output size, elapsed time and peak temporary-space use. Run `VACUUM INTO` with a new, nonexistent destination on the disposable copy using established SQLite tooling. Test refusal of a nonempty existing destination without deleting the source; do not rely on SQLite rejecting an empty file. Qualify insufficient-space handling separately on a disposable, space-limited volume; the Store fixture test does not simulate that failure or measure peak scratch space.
5. Validate the output's integrity, foreign keys, schema/user version and representative camera, clip, alert and delivery records. Reopen it with the engine and verify recording, alert playback and export against disposable fixtures. The Store fixture test covers camera, clip and alert rows plus a new recording metadata write; it does not exercise media playback, upload, export or the full engine.
6. Set the production window and scratch-space requirement from the measured peak plus operational margin. If scratch space is insufficient, use an approved maintenance volume; do not delete unique footage to make room.

## Production procedure after separate authorization

1. Confirm the reviewed exact binary, maintenance window, rollback owner and off-device verified backup.
2. Stop the engine and all SQLite readers/writers through the supported service procedure. Confirm no process still holds the database or WAL. Do not replace an open database.
3. Checkpoint with SQLite and inspect the returned busy/log/checkpointed counts. A busy result or uncheckpointed frame is a stop condition, not success. Obtain a fresh full consistent backup after writers stop; the scrubbed diagnostics snapshot cannot restore the core.
4. Compact to a new path. Keep the original database and sidecars intact until output validation succeeds. Never overwrite the source in place or blindly remove its WAL.
5. Repeat integrity/foreign-key/schema and representative-record checks. Preserve owner, group, permissions and any service access attributes.
6. With all writers still stopped, swap the validated output into service using the reviewed host-specific procedure. Retain the complete original set for rollback; never pair the new main database with an old WAL.
7. Restart the engine; verify camera health, new recording finalization/upload, alert playback/export, database access and disk free space. Observe at least one retention cycle. On failure, stop writers before restoring the verified original set.

Incremental vacuum does not repair existing `auto_vacuum=NONE` databases by flipping a setting. Enabling it requires a rebuild and separate migration validation. This runbook does not authorize that migration.

## Release acceptance

For the canary, require at least 48 hours, two naturally occurring pressure episodes, and a completed retention catch-up cycle. Extend observation until all are observed. Do not force production disk pressure by creating filler files. Retain deletion evidence and compare per-camera local age, permanent-loss reasons, upload delay, database/WAL usage and recording write errors.

Stop rollout for wrong-order eviction, deletion of live/grace-protected footage, unexplained clip removal, recording foreign-key errors or an increasing overdue backlog. Binary rollback may restore the original eviction defect and never restores already deleted footage. Keep historical cases without enough evidence explicitly unresolved.
