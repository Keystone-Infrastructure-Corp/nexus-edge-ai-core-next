-- Removal evidence is independent of delivery receipts, which a late PUT
-- consumes. No FK: camera cleanup and the clip DELETE must leave it intact.
CREATE TABLE motion_clip_deletions (
    clip_id INTEGER PRIMARY KEY,
    camera_id INTEGER NOT NULL,
    started_at TEXT NOT NULL,
    ended_at TEXT,
    size_bytes INTEGER NOT NULL,
    had_hot_copy INTEGER NOT NULL CHECK (had_hot_copy IN (0, 1)),
    had_cold_copy INTEGER NOT NULL CHECK (had_cold_copy IN (0, 1)),
    selected INTEGER CHECK (selected IN (0, 1)),
    reason TEXT NOT NULL CHECK (reason IN (
        'pressure', 'quarantine', 'retention', 'abandoned',
        'recorder_discard', 'camera_deleted', 'unclassified'
    )),
    intended_at TEXT,
    deleted_at TEXT,
    media_unlink TEXT NOT NULL DEFAULT 'pending'
        CHECK (media_unlink IN ('pending', 'removed', 'not_found', 'failed')),
    stills_unlink TEXT NOT NULL DEFAULT 'pending'
        CHECK (stills_unlink IN ('pending', 'removed', 'not_found', 'failed')),
    unlink_updated_at TEXT
);
CREATE INDEX idx_motion_clip_deletions_time
    ON motion_clip_deletions(deleted_at, clip_id) WHERE deleted_at IS NOT NULL;

-- Explicit callers snapshot before detaching/draining children. Camera
-- cleanup has already drained selection evidence, so fallback is unknown.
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
    ) ON CONFLICT(clip_id) DO UPDATE SET
        deleted_at = excluded.deleted_at,
        reason = CASE WHEN excluded.reason = 'camera_deleted'
                      THEN excluded.reason ELSE motion_clip_deletions.reason END;
END;
