-- Global oldest-first redundant-copy reclaim (edge #469).
CREATE INDEX idx_motion_clips_uploaded_started
    ON motion_clips(started_at, id)
    WHERE hot_handle IS NOT NULL AND cold_handle IS NOT NULL;

-- Bounded expired-clip keyset traversal (edge #468).
CREATE INDEX idx_motion_clips_finished_started
    ON motion_clips(started_at, id)
    WHERE ended_at IS NOT NULL;
