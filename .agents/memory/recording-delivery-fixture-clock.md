---
name: recording-delivery-fixture-clock
description: "A recording-delivery test that pins a calendar date and also writes at the real clock expires 7 days later; base such tests on a captured recent date"
metadata:
  type: project
---

`mark_alert_clip_ready` (and `mark_alert_clip_evicted`) in `nexus-store` stamp
`Utc::now()`, and `add_to_bucket` then deletes every recording minute bucket more than
`BUCKET_RETENTION_SECS` (7 days) older than that write. In a test that writes ordinary
buckets at a fixed date (the file-level `at()` in `tests/recording_delivery.rs`,
2026-11-24) and then marks an alert ready, the alert write deletes the ordinary buckets
once the real clock is 7 days past the fixed date. The test then reads 0 where it
expects 3000. Nothing in the product changed, and a fresh run on the same commit
breaks.

**Why:** Edge #423, CI run 46788695280, failed on 2026-12-02 in
`recording_delivery_counts_every_retry_attempt_and_failure` and
`recording_delivery_totals_two_cameras_and_keeps_alert_separate` at an unchanged base.

**How to apply:**

- A test that mixes caller-supplied times with a real-clock store write takes its date
  from the clock once: `let day = (Utc::now() - Duration::days(2)).date_naive();` and a
  local `at` closure. Two days back is more than a day before the real-clock write, so
  it falls outside that write's hour and day windows. It is still well inside the 7-day
  retention, and it never lands in the future, which would trip the clock-jump check.
- Tests that only pass explicit times can keep the fixed `at()`.
- Gate: `cargo test --locked -p nexus-store --test recording_delivery`. With a
  `days(8)` offset both tests must fail.
