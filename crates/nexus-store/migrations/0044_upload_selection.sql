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
