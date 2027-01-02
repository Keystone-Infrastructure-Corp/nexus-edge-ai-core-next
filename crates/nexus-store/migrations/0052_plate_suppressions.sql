-- SPEC-255: the alerts an allow list stopped, one row per audit event, with the
-- alert that replaced it when the match no longer held.
-- `plate_token` is a keyed token, never plate text (AGENTS.md rule 7). This
-- table must never join the diagnostics snapshot's keep list.
CREATE TABLE plate_suppressions (
    event_id               TEXT PRIMARY KEY,
    camera_id              INTEGER NOT NULL,
    rule_id                TEXT NOT NULL,
    sighting_id            TEXT NOT NULL,
    plate_token            TEXT NOT NULL,
    token_key_version      INTEGER NOT NULL,
    list_id                TEXT NOT NULL,
    -- When the enrolment it was recorded under was stored: the rows of an ended
    -- one are deleted, and no other.
    enrolled_at_ms         INTEGER NOT NULL,
    created_at_ms          INTEGER NOT NULL,
    superseded_by_event_id TEXT
);
CREATE INDEX idx_plate_suppressions_created ON plate_suppressions (created_at_ms);
