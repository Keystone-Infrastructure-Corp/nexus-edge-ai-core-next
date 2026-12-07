-- 0043_requeue_retry_exhausted_clips.sql — BUG-395 / SPEC-112.
--
-- `cold_quarantined = 1` now means one thing: the clip itself is proven bad
-- media (over the cold-upload size ceiling, or a damaged layout found at
-- close). Retry exhaustion used to set it too, so a valid clip that only
-- saw a backend outage after eight failed uploads was excluded from upload
-- and hard-evicted ahead of ordinary footage.
--
-- Requeue every quarantined row that is not provably bad. Rows with an
-- unknown or hand-written reason are not assumed corrupt either; the
-- upload size guard re-checks oversize on the next tick. `cold_attempts`
-- and `cold_last_error` stay as diagnostics, so a clip that fails again
-- goes straight to the capped 6 h backoff instead of hammering the backend.
-- Nothing is deleted.
UPDATE motion_clips
   SET cold_quarantined = 0,
       cold_next_attempt_at = NULL
 WHERE cold_quarantined = 1
   AND COALESCE(cold_last_error, '') NOT LIKE 'size % bytes exceeds cold-upload ceiling %'
   AND COALESCE(cold_last_error, '') NOT LIKE 'clip layout: %';
