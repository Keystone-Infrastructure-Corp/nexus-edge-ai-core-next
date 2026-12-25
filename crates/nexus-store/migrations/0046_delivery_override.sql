-- SPEC-229 — deliver or hold alerts until a set time, in place of the weekly
-- grid. `override_json` is the serde form of `DeliveryOverride`
-- (`{"deliver": bool, "until": "<RFC 3339 UTC>"}`); NULL means no override.
ALTER TABLE delivery_settings ADD COLUMN override_json TEXT;
