//! Static-object filter (v1 EventFilter::staticVehicle*)

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticObjectConfig {
    /// Frames a vehicle track must dwell below
    /// `significant_movement_pixels` (EMA-smoothed) before promoting
    /// to "static" and being suppressed from the rule eval slice.
    /// Unset (default): derived from `dwell_secs` at the camera's
    /// measured inference rate. Set to pin a frame count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dwell_frames: Option<u32>,
    /// Wall-clock dwell used when `dwell_frames` is unset. Default: 5 s,
    /// so on a ~1.9 fps Hailo-8 camera a parked vehicle promotes (~10
    /// frames) before ByteTrack retires its track (#335).
    #[serde(default = "default_static_object_dwell_secs")]
    pub dwell_secs: f32,
    /// Also promote stationary `person` tracks to anchors, so a phantom
    /// stationary person (e.g. a misdetected gym machine) stops looping
    /// alerts on a `parking_lot_mode` camera. Opt-in per site: a
    /// stationary person is suppressed until they move. Default: false.
    #[serde(default)]
    pub anchor_persons: bool,
    /// Px-EMA threshold above which a static track is considered
    /// "moving again". v1 default: 36.
    #[serde(default = "default_static_object_significant_movement_pixels")]
    pub significant_movement_pixels: u32,
    /// Consecutive moving frames required to demote a previously
    /// promoted track and erase its persistent anchor. v1 default: 3.
    #[serde(default = "default_static_object_significant_movement_frames")]
    pub significant_movement_frames: u32,
    /// EMA blend factor for the per-track movement signal. New value
    /// weighs `alpha`, prior smoothed value weighs `1 - alpha`. v1
    /// default: 0.35.
    #[serde(default = "default_static_object_movement_ema_alpha")]
    pub movement_ema_alpha: f32,
    /// Pixel radius for matching a fresh observation to an existing
    /// persistent anchor. v1 default: 40.
    #[serde(default = "default_static_object_match_distance_pixels")]
    pub match_distance_pixels: u32,
    /// Pixel jump above which the per-track FSM state is wiped on the
    /// assumption that the upstream tracker has recycled this
    /// `track_id` onto a different physical object. Without this the
    /// new vehicle inherits the previous track's `static_promoted`
    /// flag and gets suppressed despite never having been parked.
    /// Set to `0` to disable the guard. Default: 60.
    #[serde(default = "default_static_object_track_id_reuse_reset_pixels")]
    pub track_id_reuse_reset_pixels: u32,
    /// When true, write/load the per-camera anchor registry to disk
    /// under `runtime.state_dir`. v1 default: true.
    #[serde(default = "crate::inference::default_true")]
    pub persistence_enabled: bool,
    /// Time-to-live for a persisted anchor with no matching observation.
    /// Each frame that produces a vehicle track within `match_distance_pixels`
    /// of an anchor refreshes its `last_seen_unix_ms`; once an anchor goes
    /// untouched for `anchor_ttl_secs` (measured against the frame's own
    /// `captured_at`, so it works equally well across long offline periods),
    /// the filter prunes it from the registry. Fixes the “stale anchor
    /// keeps haunting the live viewer after the parked car drove off-screen”
    /// failure mode that demotion-on-resumed-motion can't cover. v1 default:
    /// 3600 (one hour). Set to `0` to disable the sweep entirely.
    #[serde(default = "default_static_object_anchor_ttl_secs")]
    pub anchor_ttl_secs: u32,
}

impl Default for StaticObjectConfig {
    fn default() -> Self {
        Self {
            dwell_frames: None,
            dwell_secs: default_static_object_dwell_secs(),
            anchor_persons: false,
            significant_movement_pixels: default_static_object_significant_movement_pixels(),
            significant_movement_frames: default_static_object_significant_movement_frames(),
            movement_ema_alpha: default_static_object_movement_ema_alpha(),
            match_distance_pixels: default_static_object_match_distance_pixels(),
            track_id_reuse_reset_pixels: default_static_object_track_id_reuse_reset_pixels(),
            persistence_enabled: true,
            anchor_ttl_secs: default_static_object_anchor_ttl_secs(),
        }
    }
}

fn default_static_object_dwell_secs() -> f32 {
    5.0
}
fn default_static_object_significant_movement_pixels() -> u32 {
    36
}
fn default_static_object_significant_movement_frames() -> u32 {
    3
}
fn default_static_object_movement_ema_alpha() -> f32 {
    0.35
}
fn default_static_object_match_distance_pixels() -> u32 {
    40
}
fn default_static_object_track_id_reuse_reset_pixels() -> u32 {
    60
}
fn default_static_object_anchor_ttl_secs() -> u32 {
    3600
}

/// SPEC-263, SPEC-273: marks a track static when it has not moved off its
/// first detection box since it was first seen, after an allowance. Runs on
/// every camera, independent of `parking_lot_mode`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnmovedObjectConfig {
    /// Default: true.
    #[serde(default = "crate::inference::default_true")]
    pub enabled: bool,
    /// Seconds a track that has never moved is allowed before it is
    /// marked static, counting the time earlier tracks of its label stayed
    /// on the same spot. Default: 120.
    #[serde(default = "default_unmoved_object_after_secs")]
    pub after_secs: f32,
    /// Overlap (IoU) with the first box under which a `person` track has
    /// moved, for good. Also the overlap a newborn track of any label needs
    /// with a remembered box to inherit its time. Default: 0.8.
    #[serde(default = "default_unmoved_object_min_iou")]
    pub min_iou: f32,
    /// How long the box of a track that ended without moving is remembered,
    /// in memory only. `0` disables the memory. Default: 86400 (one day).
    #[serde(default = "default_unmoved_object_memory_ttl_secs")]
    pub memory_ttl_secs: u32,
    /// A `person` track whose detections average at least this confidence
    /// is never marked and never remembered. `0` protects every person.
    /// Default: 0.5.
    #[serde(default = "default_unmoved_object_person_keep_confidence")]
    pub person_keep_confidence: f32,
}

impl Default for UnmovedObjectConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            after_secs: default_unmoved_object_after_secs(),
            min_iou: default_unmoved_object_min_iou(),
            memory_ttl_secs: default_unmoved_object_memory_ttl_secs(),
            person_keep_confidence: default_unmoved_object_person_keep_confidence(),
        }
    }
}

impl UnmovedObjectConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !(self.after_secs.is_finite() && self.after_secs >= 1.0) {
            return Err(format!(
                "after_secs must be a finite number >= 1, got {}",
                self.after_secs
            ));
        }
        if !(0.1..=1.0).contains(&self.min_iou) {
            return Err(format!(
                "min_iou must be within 0.1 to 1.0, got {}",
                self.min_iou
            ));
        }
        if !(0.0..=1.0).contains(&self.person_keep_confidence) {
            return Err(format!(
                "person_keep_confidence must be within 0 to 1, got {}",
                self.person_keep_confidence
            ));
        }
        Ok(())
    }
}

fn default_unmoved_object_after_secs() -> f32 {
    120.0
}
fn default_unmoved_object_min_iou() -> f32 {
    0.8
}
fn default_unmoved_object_memory_ttl_secs() -> u32 {
    86_400
}
fn default_unmoved_object_person_keep_confidence() -> f32 {
    0.5
}

#[cfg(test)]
mod tests {
    use crate::{Config, TrackerConfig};

    /// SPEC-263: an existing config with no `[tracker.unmoved_object]`
    /// section loads with the filter on and its documented defaults.
    #[test]
    fn an_empty_tracker_table_turns_the_unmoved_object_filter_on() {
        let cfg: TrackerConfig = toml::from_str("").unwrap();
        let u = &cfg.unmoved_object;
        assert!(u.enabled);
        assert_eq!(u.after_secs, 120.0);
        assert_eq!(u.min_iou, 0.8);
        assert_eq!(u.memory_ttl_secs, 86_400);

        let d = TrackerConfig::default().unmoved_object;
        assert!(d.enabled);
        assert_eq!(d.after_secs, 120.0);
        assert_eq!(d.min_iou, 0.8);
        assert_eq!(d.memory_ttl_secs, 86_400);
    }

    #[test]
    fn the_unmoved_object_filter_can_be_turned_off() {
        let cfg: TrackerConfig = toml::from_str("[unmoved_object]\nenabled = false\n").unwrap();
        assert!(!cfg.unmoved_object.enabled);
        assert_eq!(cfg.unmoved_object.after_secs, 120.0);
    }

    #[test]
    fn an_unknown_unmoved_object_key_is_refused() {
        let err = toml::from_str::<TrackerConfig>("[unmoved_object]\nafter_seconds = 60\n");
        assert!(err.is_err());
    }

    #[test]
    fn a_bad_unmoved_object_setting_is_a_config_error() {
        for (after_secs, min_iou) in [
            (0.5, 0.8),
            (f32::NAN, 0.8),
            (f32::INFINITY, 0.8),
            (120.0, 0.05),
            (120.0, 1.01),
            (120.0, f32::NAN),
        ] {
            let mut cfg = Config::default();
            cfg.tracker.unmoved_object.after_secs = after_secs;
            cfg.tracker.unmoved_object.min_iou = min_iou;
            assert!(
                cfg.validate().is_err(),
                "after_secs={after_secs} min_iou={min_iou} must be refused"
            );
        }
        let mut cfg = Config::default();
        cfg.tracker.unmoved_object.after_secs = 1.0;
        cfg.tracker.unmoved_object.min_iou = 0.1;
        cfg.validate().unwrap();
        cfg.tracker.unmoved_object.min_iou = 1.0;
        cfg.validate().unwrap();
    }

    /// SPEC-273: a config written before the setting existed gets 0.5.
    #[test]
    fn person_keep_confidence_defaults_to_one_half() {
        let cfg: TrackerConfig = toml::from_str("").unwrap();
        assert_eq!(cfg.unmoved_object.person_keep_confidence, 0.5);
        let cfg: TrackerConfig = toml::from_str("[unmoved_object]\nafter_secs = 60\n").unwrap();
        assert_eq!(cfg.unmoved_object.person_keep_confidence, 0.5);
        let d = TrackerConfig::default().unmoved_object;
        assert_eq!(d.person_keep_confidence, 0.5);
    }

    /// SPEC-273: the confidence that protects a person is a share, 0 to 1.
    #[test]
    fn person_keep_confidence_must_be_within_0_to_1() {
        for bad in [-0.1, 1.1, f32::NAN] {
            let mut cfg = Config::default();
            cfg.tracker.unmoved_object.person_keep_confidence = bad;
            assert!(cfg.validate().is_err(), "{bad} must be refused");
        }
        for good in [0.0, 1.0] {
            let mut cfg = Config::default();
            cfg.tracker.unmoved_object.person_keep_confidence = good;
            cfg.validate().unwrap();
        }
    }
}
