-- The journal is also the durable work queue. Keep the physical parent as
-- the file locator until bounded children and actual unlink results resolve.
CREATE INDEX idx_motion_clip_deletions_pending
    ON motion_clip_deletions(clip_id) WHERE deleted_at IS NULL;
CREATE VIEW pending_clip_deletions AS
    SELECT clip_id FROM motion_clip_deletions WHERE deleted_at IS NULL;

DROP VIEW active_motion_clips;
CREATE VIEW active_motion_clips AS SELECT * FROM motion_clips
    WHERE camera_id NOT IN deleted_cameras AND id NOT IN pending_clip_deletions;
DROP VIEW active_motion_events;
CREATE VIEW active_motion_events AS SELECT * FROM motion_events
    WHERE camera_id NOT IN deleted_cameras
      AND clip_id NOT IN pending_clip_deletions
      AND (NOT EXISTS (SELECT 1 FROM deleted_cameras)
           OR EXISTS (SELECT 1 FROM active_motion_clips c WHERE c.id = motion_events.clip_id));
DROP VIEW active_events;
CREATE VIEW active_events AS SELECT * FROM events
    WHERE camera_id NOT IN deleted_cameras
      AND (clip_id IS NULL OR clip_id NOT IN pending_clip_deletions);
DROP VIEW active_outbox;
CREATE VIEW active_outbox AS SELECT * FROM alert_sink_outbox o
    WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.event_id = o.event_id
                      AND (e.camera_id IN deleted_cameras OR e.clip_id IN pending_clip_deletions));

DROP TRIGGER skip_deleted_motion;
CREATE TRIGGER skip_deleted_motion BEFORE UPDATE ON motion_clips
WHEN OLD.camera_id IN deleted_cameras OR OLD.id IN pending_clip_deletions
BEGIN SELECT RAISE(IGNORE); END;
CREATE TRIGGER guard_pending_motion_event BEFORE INSERT ON motion_events
WHEN NEW.clip_id IN pending_clip_deletions
BEGIN SELECT RAISE(ABORT, 'pending clip deletion'); END;
CREATE TRIGGER guard_pending_motion_event_update BEFORE UPDATE OF clip_id ON motion_events
WHEN NEW.clip_id IN pending_clip_deletions
BEGIN SELECT RAISE(ABORT, 'pending clip deletion'); END;
CREATE TRIGGER guard_pending_event BEFORE INSERT ON events
WHEN NEW.clip_id IN pending_clip_deletions
BEGIN SELECT RAISE(ABORT, 'pending clip deletion'); END;
CREATE TRIGGER guard_pending_event_update BEFORE UPDATE OF clip_id ON events
WHEN NEW.clip_id IN pending_clip_deletions
BEGIN SELECT RAISE(ABORT, 'pending clip deletion'); END;
CREATE TRIGGER guard_pending_outbox BEFORE INSERT ON alert_sink_outbox
WHEN EXISTS (SELECT 1 FROM events e WHERE e.event_id = NEW.event_id
             AND e.clip_id IN pending_clip_deletions)
BEGIN SELECT RAISE(ABORT, 'pending clip deletion'); END;
CREATE TRIGGER guard_pending_outbox_update BEFORE UPDATE OF event_id ON alert_sink_outbox
WHEN EXISTS (SELECT 1 FROM events e WHERE e.event_id = NEW.event_id
             AND e.clip_id IN pending_clip_deletions)
BEGIN SELECT RAISE(ABORT, 'pending clip deletion'); END;

DROP TRIGGER journal_motion_clip_deletion;
CREATE TRIGGER journal_motion_clip_deletion BEFORE DELETE ON motion_clips
BEGIN
    INSERT INTO motion_clip_deletions (
        clip_id, camera_id, started_at, ended_at, size_bytes,
        had_hot_copy, had_cold_copy, reason, deleted_at
    ) VALUES (
        OLD.id, OLD.camera_id, OLD.started_at, OLD.ended_at, OLD.size_bytes,
        OLD.hot_handle IS NOT NULL, OLD.cold_handle IS NOT NULL,
        CASE WHEN OLD.camera_id IN deleted_cameras
             THEN 'camera_deleted' ELSE 'unclassified' END,
        strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    ) ON CONFLICT(clip_id) DO UPDATE SET deleted_at = excluded.deleted_at;
END;
