# Clip Reclaim and Retention Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans task-by-task within the repository's required implement-loop controller. Repository routing, worktree, TDD, review and cleanup instructions take precedence over generic skill orchestration. Do not start a second controller inside a dispatched unit.

**Goal:** Prevent avoidable recording loss under disk pressure, drain expired metadata safely, and make every recording removal explainable.

**Architecture:** Separate globally ordered removal of redundant local copies from last-resort destruction of unique footage. Run retention in bounded, resumable batches. Coordinate destructive operations with recorder/upload ownership and record their reasons independently of upload-loss counters.

**Tech Stack:** Rust, Tokio, SQLx, SQLite WAL, existing engine/recorder/storage abstractions; no new infrastructure or dependencies.

**Spec:** GitHub edge issues [469](https://github.com/Keystone-Infrastructure-Corp/nexus-edge-ai-core-next/issues/469) and [468](https://github.com/Keystone-Infrastructure-Corp/nexus-edge-ai-core-next/issues/468), including the December 29 field report. This document proposes implementation decisions; it is not an approved factory spec.

## Global Constraints

- Baseline inspected: origin/main `6ac0a4e20de1209882ab0f226991a7bdb5ecb824`. Primary local checkout is older and contains unrelated changes: execute in an isolated worktree pinned to a freshly verified main.
- Follow AGENTS.md: implement-loop, observed failing regression before behavior changes, fresh independent review, Linux validation for Linux-gated code. Preserve upload-selection, active-camera filtering, delivery accounting, and stills cleanup introduced since the original issue baseline.
- No cloud dependency in local cleanup. No wire-format changes unless separately designed in the cloud repository.
- A soft eviction removes the local media and stills only; preserves the clip row, cloud pointer, and events.
- A hard eviction destroys unique footage. Never permit it while a reclaimable redundant local copy remains on the pressured filesystem. Files on another filesystem cannot relieve this pressure.
- Never delete a live recorder's clip. A timestamp alone is insufficient proof of abandonment.
- Existing uploaded footage, alerts and their delivery/outbox behavior must remain consistent with current contracts. Do not redefine cascade semantics opportunistically.
- Planning does not authorize production cleanup, vacuum, deployment or factory dispatch.

## Review Focus

1. Upload finishes between selection and deletion: revalidate under the store's writer transaction; never delete the newly uploaded row or double-count loss. Task 2.
2. Recorder stalls beyond the old ten-minute abandonment cutoff: protect live ownership and pending finalization. Task 3.
3. USB clips, deleted-camera views and separate database/clip disks: select and measure the resource actually under pressure, preserving camera lifecycle isolation. Tasks 1 and 5.
4. One expired clip has a huge cascade, or unlink repeatedly fails: bounded continuation, cancellation, no tight retry loop or misleading reclaimed-byte count. Task 4.
5. Crash after metadata commit or file unlink: reconcile safely and preserve a durable deletion reason without changing SPEC-090 accounting. Task 3.

## Delivery order

PR A: Tasks 1–2, prevent avoidable loss immediately. PR B: Task 3, ownership and removal evidence. PR C: Task 4, retention catch-up. PR D: Task 5, storage visibility and maintenance tooling. PRs B and C can be reviewed independently after A, but final acceptance requires all four. Pair BUG/spec documentation in the owning cloud vault through the repository workflow. Do not gate the urgent ordering fix on production database compaction.

### Task 1: Global oldest-first soft eviction

**Files:** `crates/nexus-engine/src/storage_safety.rs`; `crates/nexus-store/src/motion.rs`; new `crates/nexus-store/tests/eviction_policy.rs`; next unused migration only if query-plan evidence requires an index.

**Interface:** Replace the per-camera soft candidate lookup with a global eligible candidate lookup; use `ORDER BY started_at ASC, id ASC`. Resolve backend paths against the pressured filesystem before treating them as reclaimable. Keep existing active-camera visibility semantics.

- [ ] Add failing regressions: camera A has a one-minute-old clip, camera B a five-day-old uploaded clip. Starting at A, B must be soft-evicted first whether A is uploaded or unuploaded. Both cases currently select A.
- [ ] Add equal-timestamp tie ordering, uneven camera clip rates, cold-only rows, and clips on another filesystem. Assert cloud pointers and linked events survive soft eviction.
- [ ] Move global soft selection outside the camera loop. Only enter hard selection after eligible soft candidates are exhausted. Preserve round-robin fairness for destruction of unique footage; do not claim that hard eviction is globally oldest-first.
- [ ] Handle missing files by clearing stale hot pointers and continuing; handle genuine unlink failure without falling through to destruction of unique footage. Log the blocking candidate/error and leave pressure visible. Preserve periodic free-space reprobes.
- [ ] Inspect EXPLAIN QUERY PLAN using a large synthetic database; add a measured, narrowly scoped index if needed. Check filesystem resolution does not create an unbounded scan per eviction.
- [ ] Run `cargo test -p nexus-store --test eviction_policy` and `cargo test -p nexus-engine storage_safety`; capture intended RED and GREEN; independently review and commit.

### Task 2: Grace and race-safe hard eviction

**Files:** `crates/nexus-store/src/motion.rs`, `crates/nexus-engine/src/storage_safety.rs`, `crates/nexus-engine/src/cold_replicator.rs`, `crates/nexus-store/tests/eviction_policy.rs`.

**Policy:** Propose a 30-minute minimum grace measured from `ended_at` for ordinary unuploaded footage, including policy-held footage. This covers the reported 12–30 minute upload lag but is not a delivery guarantee. No low/panic override of grace or live-recording protection: use the existing recording-admission/panic behavior when no safe candidate exists. Validate this tradeoff on small disks before rollout.

- [ ] Add failing tests for just-finished clips, exact grace boundary, old start/recent finish, uploaded-during-selection, and all/rule-matches upload modes. Preserve held-versus-selected accounting.
- [ ] Introduce a pressure-specific transactional delete helper rather than weakening the generic retention delete API. Inside the writer transaction, revalidate clip completion, grace, cloud pointer, and absence of eligible soft candidates; return a typed skip/retry outcome if conditions changed.
- [ ] Coordinate uploader ownership before destroying an in-flight upload's source. Reuse an existing transfer lease if available; otherwise introduce explicit shared ownership with bounded failed-transfer expiry and revalidation. Cover cancellation and lease release; do not hold a SQLite transaction across network I/O.
- [ ] Retain last-resort hard round-robin only among eligible candidates. Emit age, reason, camera, clip id, size and pressure state for each destructive decision.
- [ ] Run focused store/engine/replicator tests, including deterministic barriers around the race. Verify a completed upload cannot be misclassified or have its cloud pointer deleted. Independently review and commit.

### Task 3: Prove abandonment and explain missing clips

**Files:** `crates/nexus-engine/src/storage_safety.rs`, `crates/nexus-engine/src/retention.rs`, `crates/nexus-pipeline/src/recording_controller.rs`, `crates/nexus-pipeline/src/gst_clip_recorder.rs`, `crates/nexus-pipeline/src/recorder.rs`, `crates/nexus-store/src/motion.rs`, `crates/nexus-store/src/recording_delivery.rs`; locate `discard_clip_metadata` at the execution baseline; next unused store migration and store tests.

**Evidence boundary:** The reported 63 missing clips without tombstones are unexplained. They are not proven live-clip eviction. Existing delivery tombstones are conditional and can be removed when an upload completes.

- [ ] Map every clip-row/file removal path, including retention, quarantine, camera deletion, failed open, short-clip discard and reconciliation. Obtain the issue author's per-clip list through an authorized channel if available; correlate existing evidence without requiring it for the confirmed fixes.
- [ ] Write failing tests for a live recording older than ten minutes, pending finalization, a restarted engine's abandoned row, and an abandoned row on a camera with a large uploaded backlog.
- [ ] Add explicit recorder ownership covering open through finalize/discard completion. Serialize deletion claims against ownership acquisition; guard both pressure and retention. Age plus absence of live ownership proves abandonment only after startup reconciliation. Protect pending retries as well as actively writing recorders.
- [ ] Add a bounded abandoned-clip reconciliation pass independent of per-camera soft availability. Reclaim verified crash leftovers without waiting for that camera's uploaded backlog to disappear.
- [ ] Add a separate bounded deletion journal, committed with metadata removal: clip/camera, start/end, reason, copy/selection state, logical size, and deletion time. Preserve SPEC-090 loss-counter semantics. Record file-unlink outcome separately and prune journal entries after 30 days in bounded batches; no credentials or media content.
- [ ] Cover normal discard, hard eviction, quarantine, retention, camera cleanup, upload-completes-after-delete, and crash boundaries. Every actual clip-row deletion has an attributable reason; a retained/open clip has none. Preserve existing alert/outbox contracts.
- [ ] Run store and recorder tests, plus Linux GStreamer/system-libs coverage. Publish a separate evidence conclusion for the 63 clips; do not close that question merely because instrumentation ships. Independently review and commit.

### Task 4: Bounded retention catch-up

**Files:** `crates/nexus-engine/src/retention.rs`, retention wiring in `crates/nexus-engine/src/main.rs`, `crates/nexus-store/src/motion.rs`, store query/index tests.

**Interface:** A retention batch returns processed/deleted counts, continuation state, errors and elapsed time. Keep a fixed cutoff for a catch-up cycle and deterministic `(started_at, id)` progress. Run orphan scanning on its normal cadence, not on every catch-up batch.

- [ ] Add failing tests for 1,201 expired clips, more than 500 cold-only rows preceding expired local files, restart/cancellation, persistent unlink failure, protected live rows and concurrent inserts. Assert all eligible expired rows eventually drain and recent/live rows survive.
- [ ] Replace one batch per day with bounded continuation. Start with at most 100 clips per batch and a one-second scheduling budget checked between deletions; yield between batches and resume after one second while backlog remains. Treat these as initial tuning values, not a hard SQL latency guarantee.
- [ ] Use keyset progress to avoid a protected or failed row starving later rows; retry deferred rows on subsequent cycles. Check cancellation between deletions and preserve metadata/file crash recovery. Avoid retaining a database writer transaction across filesystem work.
- [ ] Benchmark large motion-event cascades under concurrent recording. If one DELETE exceeds the acceptance latency budget, implement bounded child-row draining for eligible expired clips with a persistent deletion state and coherent read behavior; do not claim a time budget can interrupt an atomic cascade.
- [ ] Log cycle totals, remaining-backlog indicator, oldest eligible expired time, failures and durations. Prefer indexed existence/minimum queries to repeated full-table counts.
- [ ] Run `cargo test -p nexus-engine retention` and affected store tests. On a disposable production-scale fixture, require catch-up throughput above the observed 8,100 new clips/day, decreasing overdue backlog, and no recording write timeouts/FK errors. Set the latency gate from baseline measurements before comparing the patch. Independently review and commit.

### Task 5: Database disk monitoring and existing-space recovery

**Files:** `crates/nexus-engine/src/storage_safety.rs`, `crates/nexus-engine/src/main.rs`, existing diagnostics/storage reporting, `crates/nexus-store/src/lib.rs`; new `docs/operations/clip-retention-recovery.md` and task-scoped maintenance tooling if needed.

- [ ] Add tests for shared DB/clip filesystem, separate filesystems, probe failures and WAL growth. Monitor the database/WAL filesystem as well as clips; deduplicate when they share a filesystem.
- [ ] Report DB logical size, freelist/reusable bytes, WAL size and filesystem free bytes separately. Database-only pressure must not trigger deletion of clips on a different filesystem.
- [ ] After retention catch-up, establish that freed pages are reused and growth stabilizes. Explain that ordinary deletion does not shrink an existing auto_vacuum=NONE database file.
- [ ] Write an operator-run compaction procedure: verified backup/restore rehearsal, measured scratch-space requirement, stop/quiesce all writers, compact using established SQLite tooling, integrity/foreign-key checks, permissions, reopen and playback/recording verification. Never replace an open database or run an automatic full VACUUM under low space.
- [ ] Do not enable incremental vacuum on existing databases as a quick fix: conversion requires rebuild. Evaluate a separate migration only after measured maintenance evidence; this is not required for the urgent loss-prevention release.
- [ ] Rehearse on a disposable copy. Production maintenance remains a separately authorized operation. Independently review and commit.

### Task 6: Acceptance and rollout

- [ ] Run repository-required fmt, clippy, workspace tests, model/span checks, type-generation parity and applicable Linux/system-libs CI. Record exact base/head, RED/GREEN and independent acceptance for each PR; respect compatibility/deployment gates.
- [ ] Replay synthetic low-disk episodes with uneven camera rates, upload delay, cloud outage, live/abandoned clips, unlink failures and large retention backlog. No hard loss while a reclaimable uploaded copy exists; oldest uploaded eligible copy goes first; no live or grace-protected clip is deleted; cancellation and panic behavior remain responsive.
- [ ] After deployment authorization, canary one affected core. Capture pre/post local age distribution, uploaded bytes retained, destructive reasons, upload lag, overdue metadata, DB/WAL/free-space and recording latency. Require at least 48 hours AND two pressure episodes AND a completed retention catch-up cycle; extend observation if those events do not occur.
- [ ] Verify alert playback and export around known timestamps using newly recorded footage. Already lost clips cannot be recreated; inventory recoverable cloud/local copies separately.
- [ ] Halt expansion on unexplained removals, wrong-order eviction, recording/FK errors or a growing overdue backlog. Use schema-compatible rollback and retain deletion evidence; rollback cannot restore destroyed media and the older binary restores the known eviction defect.
- [ ] Close #469 only after selection, grace, abandonment and unexplained-loss evidence gates pass. Close #468 after sustained catch-up and disk-accounting verification. Report any historical losses that remain unclassifiable explicitly.
