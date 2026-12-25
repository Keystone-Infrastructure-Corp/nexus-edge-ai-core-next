-- SPEC-211 — the unsigned blob URL of a held clip's preview stills, set once
-- they upload. NULL: never uploaded (no stills file, or the upload failed).
ALTER TABLE motion_clips ADD COLUMN cloud_stills_url TEXT;
