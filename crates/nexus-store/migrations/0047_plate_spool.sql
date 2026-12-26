-- SPEC-253 — durable spool of plate sightings waiting for the cloud's ack.
-- `item_json` is the wire item (two keyed tokens and sealed text). This table
-- holds no plate text (AGENTS.md rule 7) and must never join the diagnostics
-- snapshot's keep list.
CREATE TABLE plate_spool (
    sighting_id   TEXT PRIMARY KEY,
    revision      INTEGER NOT NULL,
    is_final      INTEGER NOT NULL,
    item_json     TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
CREATE INDEX idx_plate_spool_created ON plate_spool (created_at_ms);
