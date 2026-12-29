-- BUG-427. Keep the FK parent (and its rowid reservation) until the worker
-- has drained all children. No history table needs rebuilding on upgrade.
ALTER TABLE cameras ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0;
CREATE INDEX idx_cameras_deleted ON cameras(id) WHERE deleted = 1;
CREATE VIEW deleted_cameras AS SELECT id FROM cameras WHERE deleted = 1;
CREATE VIEW active_motion_clips AS SELECT * FROM motion_clips
    WHERE camera_id NOT IN deleted_cameras;
-- The two FKs can disagree. Skip the clip lookup entirely unless
-- cleanup is pending, then check the parent by primary key.
CREATE VIEW active_motion_events AS SELECT * FROM motion_events
    WHERE camera_id NOT IN deleted_cameras
      AND (NOT EXISTS (SELECT 1 FROM deleted_cameras)
           OR EXISTS (SELECT 1 FROM active_motion_clips c WHERE c.id = motion_events.clip_id));
CREATE VIEW active_alert_clips AS SELECT * FROM alert_clips
    WHERE camera_id NOT IN deleted_cameras;
CREATE VIEW active_events AS SELECT * FROM events
    WHERE camera_id NOT IN deleted_cameras;
-- Orphans still need to reach the dispatcher for dead lettering.
CREATE VIEW active_outbox AS SELECT * FROM alert_sink_outbox o
    WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.event_id = o.event_id
                      AND e.camera_id IN deleted_cameras);
CREATE VIEW active_camera_visual_prompts AS SELECT * FROM camera_visual_prompts
    WHERE camera_id NOT IN deleted_cameras;

-- A supervisor can finish work after the delete commits. Reject new
-- children as the FK would, without racing a separate existence check.
CREATE TRIGGER guard_motion_clip BEFORE INSERT ON motion_clips
WHEN NEW.camera_id IN deleted_cameras
BEGIN SELECT RAISE(ABORT, 'deleted camera'); END;
-- Camera and clip are independent foreign keys. A stale clip id must
-- not replenish a cleanup batch even when the supplied camera is live.
CREATE TRIGGER guard_motion_event BEFORE INSERT ON motion_events
WHEN NEW.camera_id IN deleted_cameras
  OR (SELECT camera_id FROM motion_clips WHERE id = NEW.clip_id) IN deleted_cameras
BEGIN SELECT RAISE(ABORT, 'deleted camera'); END;
CREATE TRIGGER guard_alert_clip BEFORE INSERT ON alert_clips
WHEN NEW.camera_id IN deleted_cameras
BEGIN SELECT RAISE(ABORT, 'deleted camera'); END;
CREATE TRIGGER guard_event BEFORE INSERT ON events
WHEN NEW.camera_id IN deleted_cameras
BEGIN SELECT RAISE(ABORT, 'deleted camera'); END;
CREATE TRIGGER guard_prompt BEFORE INSERT ON camera_visual_prompts
WHEN NEW.camera_id IN deleted_cameras
BEGIN SELECT RAISE(ABORT, 'deleted camera'); END;

-- An UPDATE on a logically absent row must affect zero rows. In particular
-- a late PUT completion must use the eviction receipt to take back its loss.
CREATE TRIGGER skip_deleted_motion BEFORE UPDATE ON motion_clips
WHEN OLD.camera_id IN deleted_cameras
BEGIN SELECT RAISE(IGNORE); END;
CREATE TRIGGER skip_deleted_alert BEFORE UPDATE ON alert_clips
WHEN OLD.camera_id IN deleted_cameras
BEGIN SELECT RAISE(IGNORE); END;
