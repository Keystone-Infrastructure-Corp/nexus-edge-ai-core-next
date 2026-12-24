-- SPEC-202 — which closed motion clips the cold replicator uploads.
--
--   * `upload_selection` — 'all' (default: every clip, as before) or
--                          'rule_matches' (clips with an alert, the clip
--                          directly before and after each, and expedited
--                          clips). Every other clip is held on the core.
--   * `upload_all_since` — stamped (RFC 3339, the `started_at` shape) each
--                          time the value goes from 'rule_matches' to
--                          'all': a held clip that started before it never
--                          uploads on its own.
ALTER TABLE storage_cold_replica ADD COLUMN upload_selection TEXT NOT NULL DEFAULT 'all'
    CHECK (upload_selection IN ('all', 'rule_matches'));
ALTER TABLE storage_cold_replica ADD COLUMN upload_all_since TEXT;

-- Held accounting, beside the SPEC-090 counters (minute buckets):
--   * `held_bytes`                  — finalized bytes the selection held.
--   * `held_released_bytes`         — bytes of clips counted held that were
--                                     delivered after all (at delivery).
--   * `held_pressure_deleted_count` — held clips deleted by disk pressure.
-- A held clip deleted is not a loss: never `evicted_before_upload_*`.
ALTER TABLE recording_minute_buckets ADD COLUMN held_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE recording_minute_buckets ADD COLUMN held_released_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE recording_minute_buckets ADD COLUMN held_pressure_deleted_count INTEGER NOT NULL DEFAULT 0;
-- Idempotent marker, as `acct_generated`: the clip's bytes are in `held_bytes`.
ALTER TABLE motion_clips ADD COLUMN acct_held INTEGER NOT NULL DEFAULT 0;
