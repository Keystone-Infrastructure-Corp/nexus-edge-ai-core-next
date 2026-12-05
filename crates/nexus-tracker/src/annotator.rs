//! Per-camera track annotator. Stamps motion / dwell / zone / group
//! attributes onto every [`TrackedObject`] that comes out of the
//! tracker so the rule layer can filter on them.
//!
//! Mirrors v1's `src/tracking/track_annotator.cpp` so the M4
//! predicate-equivalence test can hold. Attributes populated:
//!
//! * `motion.speed_class`   — `stationary | walking | running | vehicle_speed`
//! * `motion.direction`     — 8-way compass (`n / ne / e / se / s / sw / w / nw`) or `none`
//! * `motion.parked_vehicle`— `yes | no` (only on `vehicle.*` labels; `yes`
//!   only inside one of the camera's `parking` zones)
//! * `motion.dwell_seconds` — integer seconds since the track was first seen
//! * `motion.zone_state`    — `outside | entering | inside | exiting`
//! * `motion.zone_ids`      — `Vec<String>` of inclusion/dwell zone IDs
//!   the object is currently inside (post-transition). Lets rules
//!   target a specific zone, e.g.
//!   `'parking' in object.attributes['motion.zone_ids']`.
//! * `group.size`           — count of *other* same-label tracks within
//!   `group_radius_box_multiplier × bbox half-perimeter`
//!
//! State surface: one `TrackAnnotator` per camera, owned by the
//! supervisor task. State is keyed by `track_id` only (no camera key
//! needed at this scope). Stale tracks are GC'd after
//! `stale_state_frames` empty observations.

use std::collections::HashMap;
use std::time::Instant;

use nexus_config::{AnnotatorConfig, ZoneConfig, ZoneKind};
use nexus_types::{Frame, TrackId, TrackedObject};
use serde_json::json;

use crate::rate::InferenceRate;
use crate::static_object::StaticAnchor;

const FIRST_FRAME_DT_SECONDS: f64 = 1.0 / 30.0;

type CenterGrid = HashMap<(i32, i32), Vec<(f32, f32)>>;

#[derive(Debug, Default, Clone)]
struct PerTrackState {
    first_seen_at: Option<Instant>,
    last_seen_at: Option<Instant>,
    last_seen_tick: u64,
    last_center: Option<(f32, f32)>,
    /// EMA of px/frame movement magnitude. Drives speed_class and parked.
    movement_ema: f64,
    /// EMA of (dx, dy) — drives direction.
    direction_dx_ema: f64,
    direction_dy_ema: f64,
    /// Frames spent below the parked threshold (vehicles only).
    parked_frames_accum: u32,
    /// Per-zone "was inside last frame" flag for the entering/exiting FSM.
    inside_by_zone: HashMap<String, bool>,
    /// Phase 8.1 — id of the static anchor this track is currently
    /// within proximity of (None when clear). Drives near_static_vehicle_id.
    near_anchor_id: Option<String>,
    /// Phase 8.1 — capture stamp at which the track entered the
    /// current anchor's proximity. Drives near_static_vehicle_seconds.
    near_anchor_since: Option<Instant>,
}

pub struct TrackAnnotator {
    cfg: AnnotatorConfig,
    state_by_track: HashMap<TrackId, PerTrackState>,
    frame_tick: u64,
    /// Phase 8.1 — anchor ids seen on the previous frame, so removal
    /// (anchor present last frame, absent now) can be reported.
    prev_anchor_ids: Vec<String>,
    /// Measured inference rate; converts `parked_min_secs` to frames.
    rate: InferenceRate,
}

impl TrackAnnotator {
    pub fn new(cfg: AnnotatorConfig) -> Self {
        Self {
            cfg,
            state_by_track: HashMap::new(),
            frame_tick: 0,
            prev_anchor_ids: Vec::new(),
            rate: InferenceRate::default(),
        }
    }

    /// Stamp attributes onto every track in `objects`. Mutates internal
    /// per-track state so subsequent calls have access to deltas.
    ///
    /// `anchors` is the static-object registry's current anchor set
    /// (from the previous frame's classify pass) used for the Phase 8.1
    /// `motion.near_static_vehicle_*` / `motion.removed_anchor_ids`
    /// proximity attributes. Pass an empty slice to disable.
    pub fn annotate(
        &mut self,
        frame: &Frame,
        zones: &[ZoneConfig],
        anchors: &[StaticAnchor],
        objects: &mut [TrackedObject],
    ) {
        self.frame_tick = self.frame_tick.saturating_add(1);
        self.rate.observe_at(frame.captured_mono);
        if objects.is_empty() {
            self.gc_stale();
            return;
        }

        let frame_w = frame.width as f32;
        let frame_h = frame.height as f32;

        // Group-size pre-pass: bucket centers + radii by label so the
        // per-track loop is O(k) instead of O(n²) — same shape as v1.
        //
        // Two layouts:
        //   * naive (`group_spatial_bucket_size_px = None`): per-label
        //     `Vec<(cx, cy)>`, scanned linearly per track.
        //   * Phase M_PERF_CROWD C2 (`Some(px)` with `px > 0`): per-label
        //     `HashMap<(GridX, GridY), Vec<(cx, cy)>>`, keyed by
        //     `floor(center / px)`. Per-track scan iterates only the
        //     grid cells whose AABB intersects the disk of `radius`
        //     around the track centre.
        let bucket_px = self
            .cfg
            .group_spatial_bucket_size_px
            .filter(|n| *n > 0)
            .map(|n| n as f32);
        let mut centers_by_label: HashMap<String, Vec<(f32, f32)>> = HashMap::new();
        let mut bucketed_centers_by_label: HashMap<String, CenterGrid> = HashMap::new();
        for o in objects.iter() {
            let c = o.bbox.center();
            if let Some(px) = bucket_px {
                let key = ((c.0 / px).floor() as i32, (c.1 / px).floor() as i32);
                bucketed_centers_by_label
                    .entry(o.label.clone())
                    .or_default()
                    .entry(key)
                    .or_default()
                    .push(c);
            } else {
                centers_by_label.entry(o.label.clone()).or_default().push(c);
            }
        }

        // Phase 8.1 tool pre-pass: (center, label, confidence) of every
        // detection whose lowercased label is in `tool_proximity_labels`.
        // Scanned per moving track to stamp `motion.tool_in_proximity_*`.
        let tools: Vec<((f32, f32), String, f32)> = if self.cfg.tool_proximity_labels.is_empty() {
            Vec::new()
        } else {
            objects
                .iter()
                .filter(|o| {
                    self.cfg
                        .tool_proximity_labels
                        .iter()
                        .any(|t| t.eq_ignore_ascii_case(&o.label))
                })
                .map(|o| (o.bbox.center(), o.label.to_lowercase(), o.confidence))
                .collect()
        };
        // Phase 8.1 anchor ids present this frame (label@cx×cy, integer px).
        let anchor_ids: Vec<String> = anchors.iter().map(anchor_id).collect();
        let parked_min_frames = self
            .cfg
            .parked_min_frames_to_flag
            .unwrap_or_else(|| self.rate.frames(self.cfg.parked_min_secs));

        for o in objects.iter_mut() {
            let state = self.state_by_track.entry(o.track_id).or_default();
            let now = frame.captured_mono;
            let center = o.bbox.center();
            // ---- dt seconds since last observation ----
            let dt_seconds = match state.last_seen_at {
                Some(prev) => {
                    let delta_us = now.saturating_duration_since(prev).as_micros();
                    if delta_us > 0 {
                        delta_us as f64 / 1_000_000.0
                    } else {
                        FIRST_FRAME_DT_SECONDS
                    }
                }
                None => FIRST_FRAME_DT_SECONDS,
            };
            if state.first_seen_at.is_none() {
                state.first_seen_at = Some(now);
            }
            state.last_seen_at = Some(now);
            state.last_seen_tick = self.frame_tick;

            // ---- movement + direction EMAs ----
            let (dx, dy, px_per_frame) = match state.last_center {
                Some((lx, ly)) => {
                    let dx = (center.0 - lx) as f64;
                    let dy = (center.1 - ly) as f64;
                    (dx, dy, (dx * dx + dy * dy).sqrt())
                }
                None => (0.0, 0.0, 0.0),
            };
            let m_alpha = self.cfg.movement_ema_alpha as f64;
            let d_alpha = self.cfg.direction_ema_alpha as f64;
            if state.last_center.is_some() {
                state.movement_ema = m_alpha * px_per_frame + (1.0 - m_alpha) * state.movement_ema;
                state.direction_dx_ema = d_alpha * dx + (1.0 - d_alpha) * state.direction_dx_ema;
                state.direction_dy_ema = d_alpha * dy + (1.0 - d_alpha) * state.direction_dy_ema;
            } else {
                state.movement_ema = px_per_frame;
                state.direction_dx_ema = dx;
                state.direction_dy_ema = dy;
            }
            state.last_center = Some(center);

            // ---- speed_class ----
            let dt_safe = dt_seconds.max(1e-6);
            let px_per_sec = state.movement_ema / dt_safe;
            let is_vehicle = is_vehicle_label(&o.label);
            let speed_class =
                if is_vehicle && px_per_sec >= self.cfg.speed_vehicle_px_per_sec as f64 {
                    "vehicle_speed"
                } else if px_per_sec >= self.cfg.speed_running_px_per_sec as f64 {
                    "running"
                } else if px_per_sec >= self.cfg.speed_walking_px_per_sec as f64 {
                    "walking"
                } else {
                    "stationary"
                };
            o.attributes
                .insert("motion.speed_class".into(), json!(speed_class));

            // ---- direction (8-way compass) ----
            let dir_mag_px_per_sec = (state.direction_dx_ema * state.direction_dx_ema
                + state.direction_dy_ema * state.direction_dy_ema)
                .sqrt()
                / dt_safe;
            let direction = if dir_mag_px_per_sec >= self.cfg.direction_min_px_per_sec as f64 {
                compass8(state.direction_dx_ema, state.direction_dy_ema)
            } else {
                "none"
            };
            o.attributes
                .insert("motion.direction".into(), json!(direction));

            // ---- parked_vehicle (vehicle.* only) ----
            // Only inside one of the camera's parking zones, by the static
            // filter's center-in-polygon test: a car stopped at a red light
            // is not parked (owner decision 2026-12-05).
            if is_vehicle {
                if state.movement_ema <= self.cfg.parked_ema_threshold_px as f64 {
                    state.parked_frames_accum = state.parked_frames_accum.saturating_add(1);
                } else {
                    state.parked_frames_accum = 0;
                }
                let in_parking = zones
                    .iter()
                    .filter(|z| z.kind == ZoneKind::Parking)
                    .any(|z| {
                        point_in_normalized_polygon(
                            center.0 / frame_w.max(1.0),
                            center.1 / frame_h.max(1.0),
                            &z.polygon,
                        )
                    });
                let parked = in_parking && state.parked_frames_accum >= parked_min_frames;
                o.attributes.insert(
                    "motion.parked_vehicle".into(),
                    json!(if parked { "yes" } else { "no" }),
                );
            }

            // ---- dwell_seconds (integer seconds since first_seen_at) ----
            let dwell_ms = state
                .first_seen_at
                .map(|first| now.saturating_duration_since(first).as_millis() as u64)
                .unwrap_or(0);
            o.attributes
                .insert("motion.dwell_seconds".into(), json!(dwell_ms / 1000));

            // ---- zone_state + zone_ids ----
            // Per-zone FSM: outside -> entering -> inside -> exiting -> outside.
            // Aggregate via priority: entering > exiting > inside > outside,
            // so a single rule that matches "entering" still fires on the
            // first frame the track crosses *any* zone boundary, even if
            // the track is already "inside" a different zone.
            //
            // `motion.zone_ids` is the list of inclusion/dwell zone IDs the
            // object is currently INSIDE (post-transition). Lets rules
            // target a specific zone by id:
            //   `'parking' in object.attributes['motion.zone_ids']`
            // Excluded zones never appear (they're filtered upstream by
            // `filter_excluded_zones`; even if they reached here, an
            // exclusion zone the object is "inside" would have already
            // dropped the detection — they're not meaningful as labels).
            let mut aggregate_state = "outside";
            let mut state_priority: u8 = 1;
            let mut inside_zone_ids: Vec<String> = Vec::new();
            for zone in zones.iter().filter(|z| z.kind != ZoneKind::Exclusion) {
                let inside_now = point_in_normalized_polygon(
                    center.0 / frame_w.max(1.0),
                    center.1 / frame_h.max(1.0),
                    &zone.polygon,
                );
                // Update the flag in place: re-inserting would allocate the
                // zone id for every track on every frame.
                let inside_prev = match state.inside_by_zone.get_mut(&zone.id) {
                    Some(inside) => std::mem::replace(inside, inside_now),
                    None => {
                        state.inside_by_zone.insert(zone.id.clone(), inside_now);
                        false
                    }
                };

                if inside_now {
                    inside_zone_ids.push(zone.id.clone());
                }

                let (zone_state, prio) = match (inside_now, inside_prev) {
                    (true, false) => ("entering", 4u8),
                    (false, true) => ("exiting", 3),
                    (true, true) => ("inside", 2),
                    (false, false) => ("outside", 1),
                };
                if prio > state_priority {
                    state_priority = prio;
                    aggregate_state = zone_state;
                }
            }
            o.attributes
                .insert("motion.zone_state".into(), json!(aggregate_state));
            o.attributes
                .insert("motion.zone_ids".into(), json!(inside_zone_ids));

            // ---- group.size ----
            // Same-label tracks whose centers fall within
            // group_radius_box_multiplier × half-perimeter of *this* bbox.
            // Subtract self.
            let half_perim = 0.5 * (o.bbox.width() + o.bbox.height());
            let radius = self.cfg.group_radius_box_multiplier * half_perim;
            let r2 = (radius * radius) as f64;
            let mut group: u32 = 0;
            if let Some(px) = bucket_px {
                if let Some(grid) = bucketed_centers_by_label.get(&o.label) {
                    // Only the cells whose AABB intersects the disk of
                    // `radius` around `center` can hold a neighbour.
                    let min_x = ((center.0 - radius) / px).floor() as i32;
                    let max_x = ((center.0 + radius) / px).floor() as i32;
                    let min_y = ((center.1 - radius) / px).floor() as i32;
                    let max_y = ((center.1 + radius) / px).floor() as i32;
                    for gx in min_x..=max_x {
                        for gy in min_y..=max_y {
                            if let Some(centers) = grid.get(&(gx, gy)) {
                                for (cx, cy) in centers {
                                    let ddx = (*cx - center.0) as f64;
                                    let ddy = (*cy - center.1) as f64;
                                    if ddx * ddx + ddy * ddy <= r2 {
                                        group = group.saturating_add(1);
                                    }
                                }
                            }
                        }
                    }
                }
            } else if let Some(centers) = centers_by_label.get(&o.label) {
                for (cx, cy) in centers {
                    let ddx = (*cx - center.0) as f64;
                    let ddy = (*cy - center.1) as f64;
                    if ddx * ddx + ddy * ddy <= r2 {
                        group = group.saturating_add(1);
                    }
                }
            }
            let group = group.saturating_sub(1); // remove self
            o.attributes.insert("group.size".into(), json!(group));

            // ---- Phase 8.1 proximity attributes ----
            // near_static_vehicle: nearest static anchor within
            // proximity_radius_box_multiplier × half-perimeter. Stamp the
            // anchor id and an accumulating dwell-near duration. Only
            // meaningful for non-anchor labels (people, tools), so skip
            // anchor classes themselves.
            let half_perim = 0.5 * (o.bbox.width() + o.bbox.height());
            let near_radius = self.cfg.proximity_radius_box_multiplier * half_perim;
            let near_r2 = (near_radius * near_radius) as f64;
            let mut nearest: Option<&str> = None;
            let mut nearest_d2 = f64::MAX;
            for (i, a) in anchors.iter().enumerate() {
                let dx = (a.center_x - center.0) as f64;
                let dy = (a.center_y - center.1) as f64;
                let d2 = dx * dx + dy * dy;
                if d2 <= near_r2 && d2 < nearest_d2 {
                    nearest_d2 = d2;
                    nearest = Some(anchor_ids[i].as_str());
                }
            }
            match nearest {
                Some(id) => {
                    if state.near_anchor_id.as_deref() != Some(id) {
                        state.near_anchor_id = Some(id.to_string());
                        state.near_anchor_since = Some(now);
                    }
                    let secs = state
                        .near_anchor_since
                        .map(|t| now.saturating_duration_since(t).as_secs())
                        .unwrap_or(0);
                    o.attributes
                        .insert("motion.near_static_vehicle_id".into(), json!(id));
                    o.attributes
                        .insert("motion.near_static_vehicle_seconds".into(), json!(secs));
                }
                None => {
                    state.near_anchor_id = None;
                    state.near_anchor_since = None;
                }
            }

            // tool_in_proximity: closest tool detection within
            // tool_proximity_radius_box_multiplier × half-perimeter.
            if !tools.is_empty() {
                let tool_radius = self.cfg.tool_proximity_radius_box_multiplier * half_perim;
                let tool_r2 = (tool_radius * tool_radius) as f64;
                let mut best: Option<(&str, f32)> = None;
                let mut best_d2 = f64::MAX;
                for (tc, tl, tconf) in &tools {
                    let dx = (tc.0 - center.0) as f64;
                    let dy = (tc.1 - center.1) as f64;
                    let d2 = dx * dx + dy * dy;
                    // skip the tool's own bbox (distance ~0 to itself)
                    if d2 <= tool_r2 && d2 < best_d2 && o.label.to_lowercase() != *tl {
                        best_d2 = d2;
                        best = Some((tl.as_str(), *tconf));
                    }
                }
                if let Some((label, conf)) = best {
                    o.attributes
                        .insert("motion.tool_in_proximity_label".into(), json!(label));
                    o.attributes
                        .insert("motion.tool_in_proximity_confidence".into(), json!(conf));
                }
            }
        }

        // ---- Phase 8.1 anchor-removal (frame-global) ----
        // Anchors present last frame but absent now → removed. Stamp the
        // removed ids on every track + a carried-label on the nearest
        // person so a CEL rule can fire `equipment_removed_from_zone`.
        let removed: Vec<String> = self
            .prev_anchor_ids
            .iter()
            .filter(|id| !anchor_ids.contains(id))
            .cloned()
            .collect();
        if !removed.is_empty() {
            let carried_label: Option<String> = removed
                .first()
                .and_then(|id| id.split('@').next())
                .map(str::to_string);
            for o in objects.iter_mut() {
                o.attributes
                    .insert("motion.removed_anchor_ids".into(), json!(removed));
                if let Some(label) = &carried_label {
                    o.attributes
                        .insert("motion.carrying_anchor_label".into(), json!(label));
                }
            }
        }
        self.prev_anchor_ids = anchor_ids;

        self.gc_stale();
    }

    fn gc_stale(&mut self) {
        let max_age = self.cfg.stale_state_frames as u64;
        let tick = self.frame_tick;
        self.state_by_track
            .retain(|_, s| tick.saturating_sub(s.last_seen_tick) <= max_age);
    }

    pub fn name(&self) -> &'static str {
        "track-annotator"
    }
}

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

fn is_vehicle_label(label: &str) -> bool {
    // Mirrors v1: `label.startsWith("vehicle")`. Domain labels use the
    // `vehicle.*` taxonomy after `mapCocoToDomainLabel`.
    label.starts_with("vehicle")
}

/// Phase 8.1 — stable id for a static anchor: `label@cx×cy` with px
/// rounded to the nearest integer. Same anchor across frames yields the
/// same id; a removed/re-added anchor changes id only if it moves > ~0.5px.
fn anchor_id(a: &StaticAnchor) -> String {
    format!(
        "{}@{}x{}",
        a.label.to_lowercase(),
        a.center_x.round() as i64,
        a.center_y.round() as i64
    )
}

/// Image-y is down; "n" should mean "up the screen", so flip dy. Returns
/// one of `e | ne | n | nw | w | sw | s | se` matching v1.
fn compass8(dx: f64, dy: f64) -> &'static str {
    use std::f64::consts::TAU;
    let mut a = (-dy).atan2(dx);
    if a < 0.0 {
        a += TAU;
    }
    let bucket = (a / (TAU / 8.0) + 0.5).floor() as i32;
    let idx = (bucket.rem_euclid(8)) as usize;
    const COMPASS: [&str; 8] = ["e", "ne", "n", "nw", "w", "sw", "s", "se"];
    COMPASS[idx]
}

/// Even-odd winding on a normalized (0..1) polygon, evaluated at a
/// normalized point. Returns false if the polygon has fewer than 3
/// vertices.
pub(crate) fn point_in_normalized_polygon(x: f32, y: f32, poly: &[(f32, f32)]) -> bool {
    if poly.len() < 3 {
        return false;
    }
    let mut inside = false;
    let n = poly.len();
    let xd = x as f64;
    let yd = y as f64;
    for i in 0..n {
        let (p1x, p1y) = poly[i];
        let (p2x, p2y) = poly[(i + 1) % n];
        let p1y = p1y as f64;
        let p2y = p2y as f64;
        let p1x = p1x as f64;
        let p2x = p2x as f64;
        let intersects = ((p1y > yd) != (p2y > yd))
            && (xd < ((p2x - p1x) * (yd - p1y) / ((p2y - p1y) + 1e-9) + p1x));
        if intersects {
            inside = !inside;
        }
    }
    inside
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use nexus_types::{BBox, Frame, PixelFormat};
    use std::sync::Arc;

    /// The monotonic stamp read beside wall time `ms`, for a clock that was
    /// never stepped.
    fn mono_ms(ms: i64) -> std::time::Instant {
        static T0: std::sync::LazyLock<std::time::Instant> =
            std::sync::LazyLock::new(std::time::Instant::now);
        *T0 + std::time::Duration::from_millis(ms as u64)
    }

    fn frame_at(secs: i64, w: u32, h: u32) -> Frame {
        Frame {
            camera_id: 1,
            frame_id: secs as u64,
            captured_at: Utc.timestamp_opt(secs, 0).unwrap(),
            captured_mono: mono_ms(secs * 1000),
            width: w,
            height: h,
            format: PixelFormat::Rgb24,
            data: Arc::new(Vec::new()),
            trace_id: "test".into(),
        }
    }

    fn frame_at_ms(ms: i64, w: u32, h: u32) -> Frame {
        Frame {
            camera_id: 1,
            frame_id: ms as u64,
            captured_at: Utc.timestamp_millis_opt(ms).unwrap(),
            captured_mono: mono_ms(ms),
            width: w,
            height: h,
            format: PixelFormat::Rgb24,
            data: Arc::new(Vec::new()),
            trace_id: "test".into(),
        }
    }

    fn obj(track_id: TrackId, label: &str, cx: f32, cy: f32) -> TrackedObject {
        TrackedObject {
            track_id,
            label: label.into(),
            confidence: 0.9,
            bbox: BBox {
                x1: cx - 5.0,
                y1: cy - 5.0,
                x2: cx + 5.0,
                y2: cy + 5.0,
            },
            detection_bbox: None,
            age_frames: 1,
            age_ms: 0,
            attributes: Default::default(),
        }
    }

    #[test]
    fn stationary_object_classifies_stationary() {
        let mut a = TrackAnnotator::new(AnnotatorConfig::default());
        let mut o1 = vec![obj(1, "person", 100.0, 100.0)];
        a.annotate(&frame_at(0, 1920, 1080), &[], &[], &mut o1);
        assert_eq!(o1[0].attributes["motion.speed_class"], "stationary");
        // Second frame, same position → still stationary.
        let mut o2 = vec![obj(1, "person", 100.0, 100.0)];
        a.annotate(&frame_at(1, 1920, 1080), &[], &[], &mut o2);
        assert_eq!(o2[0].attributes["motion.speed_class"], "stationary");
        assert_eq!(o2[0].attributes["motion.direction"], "none");
    }

    #[test]
    fn fast_horizontal_motion_classifies_running() {
        let mut a = TrackAnnotator::new(AnnotatorConfig::default());
        let mut o1 = vec![obj(1, "person", 100.0, 500.0)];
        a.annotate(&frame_at_ms(0, 1920, 1080), &[], &[], &mut o1);
        // After ~250 px in 1 s → 250 px/s → walking (>30) but not
        // running yet because the EMA is still ramping. Push two more
        // identical-velocity frames to let the EMA settle past 120.
        for i in 1..=4 {
            let mut o = vec![obj(1, "person", 100.0 + 250.0 * i as f32, 500.0)];
            a.annotate(&frame_at_ms(i as i64 * 1000, 1920, 1080), &[], &[], &mut o);
            if i == 4 {
                assert_eq!(o[0].attributes["motion.speed_class"], "running");
                assert_eq!(o[0].attributes["motion.direction"], "e");
            }
        }
    }

    /// Dwell and speed are measured on the monotonic capture stamp, so an
    /// hour's step of the wall clock either way moves neither: a person
    /// walking 6 px every 100 ms stays `walking`, and dwells 100 ms a frame.
    #[test]
    fn a_wall_clock_step_moves_neither_dwell_nor_speed() {
        for step_ms in [3_600_000, -3_600_000] {
            let mut a = TrackAnnotator::new(AnnotatorConfig::default());
            for i in 0..30i64 {
                let mut f = frame_at_ms(i * 100, 1920, 1080);
                if i >= 15 {
                    f.captured_at += chrono::Duration::milliseconds(step_ms);
                }
                let mut o = vec![obj(1, "person", 100.0 + 6.0 * i as f32, 500.0)];
                a.annotate(&f, &[], &[], &mut o);
                assert_eq!(
                    o[0].attributes["motion.dwell_seconds"],
                    json!(i / 10),
                    "{step_ms} ms step: frame {i}'s dwell"
                );
                if i >= 10 {
                    assert_eq!(
                        o[0].attributes["motion.speed_class"], "walking",
                        "{step_ms} ms step: frame {i}'s speed"
                    );
                }
            }
        }
    }

    #[test]
    fn vehicle_label_uses_vehicle_speed_threshold() {
        let mut a = TrackAnnotator::new(AnnotatorConfig::default());
        // Same 250 px/s motion, but on a vehicle.* label, doesn't reach
        // the vehicle_speed threshold (250 px/s) — should be running
        // (vehicle uses the running bucket as the next-down rung).
        let mut o1 = vec![obj(1, "vehicle.car", 100.0, 500.0)];
        a.annotate(&frame_at_ms(0, 1920, 1080), &[], &[], &mut o1);
        for i in 1..=4 {
            let mut o = vec![obj(1, "vehicle.car", 100.0 + 250.0 * i as f32, 500.0)];
            a.annotate(&frame_at_ms(i as i64 * 1000, 1920, 1080), &[], &[], &mut o);
            if i == 4 {
                // EMA has settled at ~250 px/sec → running, NOT vehicle_speed.
                assert_eq!(o[0].attributes["motion.speed_class"], "running");
            }
        }
        // Now bump to ~500 px/s — should clear the vehicle_speed bar.
        for i in 5..=10 {
            let mut o = vec![obj(1, "vehicle.car", 100.0 + 500.0 * i as f32, 500.0)];
            a.annotate(&frame_at_ms(i as i64 * 1000, 1920, 1080), &[], &[], &mut o);
            if i == 10 {
                assert_eq!(o[0].attributes["motion.speed_class"], "vehicle_speed");
            }
        }
    }

    /// One parking zone over the whole frame, so only stillness decides.
    fn parking_everywhere() -> Vec<ZoneConfig> {
        vec![ZoneConfig {
            id: "lot".into(),
            name: "lot".into(),
            polygon: vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)],
            kind: ZoneKind::Parking,
            min_bbox_area_px_override: None,
        }]
    }

    #[test]
    fn parked_vehicle_flips_yes_after_min_frames() {
        let cfg = AnnotatorConfig {
            parked_min_frames_to_flag: Some(3),
            ..Default::default()
        };
        let mut a = TrackAnnotator::new(cfg);
        let lot = parking_everywhere();
        for i in 0..5 {
            let mut o = vec![obj(1, "vehicle.car", 100.0, 100.0)];
            a.annotate(&frame_at_ms(i * 1000, 1920, 1080), &lot, &[], &mut o);
            // i=0,1 → accum 1,2 (still "no"); i=2 → accum 3 (>=3 → "yes").
            let expected = if i >= 2 { "yes" } else { "no" };
            assert_eq!(
                o[0].attributes["motion.parked_vehicle"], expected,
                "frame {i}"
            );
        }
    }

    /// A vehicle standing still is parked only inside one of the camera's
    /// parking zones: not at a red light outside them, and never on a camera
    /// without one, even inside its other zones (owner decision 2026-12-05).
    #[test]
    fn a_still_vehicle_is_parked_only_inside_a_parking_zone() {
        let zone = |id: &str, kind, polygon: &[(f32, f32)]| ZoneConfig {
            id: id.into(),
            name: id.into(),
            polygon: polygon.to_vec(),
            kind,
            min_bbox_area_px_override: None,
        };
        // The car stands at (100, 100) px of 1920x1080: the left half.
        let left = [(0.0, 0.0), (0.5, 0.0), (0.5, 1.0), (0.0, 1.0)];
        let right = [(0.5, 0.0), (1.0, 0.0), (1.0, 1.0), (0.5, 1.0)];
        let cases = [
            ("no zones", vec![], "no"),
            (
                "inside a dwell and an inclusion zone",
                vec![
                    zone("d", ZoneKind::Dwell, &left),
                    zone("i", ZoneKind::Inclusion, &left),
                ],
                "no",
            ),
            (
                "a parking zone elsewhere",
                vec![zone("p", ZoneKind::Parking, &right)],
                "no",
            ),
            (
                "inside a parking zone",
                vec![
                    zone("i", ZoneKind::Inclusion, &right),
                    zone("p", ZoneKind::Parking, &left),
                ],
                "yes",
            ),
        ];
        for (case, zones, want) in cases {
            let mut a = TrackAnnotator::new(AnnotatorConfig {
                parked_min_frames_to_flag: Some(3),
                ..Default::default()
            });
            let flags: Vec<_> = (0..5)
                .map(|i| {
                    let mut o = vec![obj(1, "vehicle.car", 100.0, 100.0)];
                    a.annotate(&frame_at_ms(i * 1000, 1920, 1080), &zones, &[], &mut o);
                    o[0].attributes["motion.parked_vehicle"].clone()
                })
                .collect();
            assert_eq!(flags[4], want, "{case}: {flags:?}");
        }
    }

    #[test]
    fn parked_default_is_one_second_at_the_measured_rate() {
        // #335: at ~2 inferences/s the default flags after ~1 s (2 frames),
        // not after 30 frames (15 s).
        let mut a = TrackAnnotator::new(AnnotatorConfig::default());
        let lot = parking_everywhere();
        let flags: Vec<_> = (0..4)
            .map(|i| {
                let mut o = vec![obj(1, "vehicle.car", 100.0, 100.0)];
                a.annotate(&frame_at_ms(i * 500, 1920, 1080), &lot, &[], &mut o);
                o[0].attributes["motion.parked_vehicle"].clone()
            })
            .collect();
        assert_eq!(flags, vec!["no", "yes", "yes", "yes"]);
    }

    /// The measured inference rate is a duration between frames, so it is
    /// read on the monotonic capture stamp: an hour's step of the wall clock
    /// either way leaves a 5 s parked threshold at 10 frames at 2 fps.
    #[test]
    fn a_wall_clock_step_does_not_move_the_parked_threshold() {
        for step_ms in [3_600_000, -3_600_000] {
            let mut a = TrackAnnotator::new(AnnotatorConfig {
                parked_min_secs: 5.0,
                ..Default::default()
            });
            let lot = parking_everywhere();
            let flipped_at = (0..40i64).find(|&i| {
                let mut f = frame_at_ms(i * 500, 1920, 1080);
                if i >= 3 {
                    f.captured_at += chrono::Duration::milliseconds(step_ms);
                }
                let mut o = vec![obj(1, "vehicle.car", 100.0, 100.0)];
                a.annotate(&f, &lot, &[], &mut o);
                o[0].attributes["motion.parked_vehicle"] == "yes"
            });
            assert_eq!(flipped_at, Some(9), "{step_ms} ms step");
        }
    }

    #[test]
    fn dwell_seconds_counts_from_first_observation() {
        let mut a = TrackAnnotator::new(AnnotatorConfig::default());
        let mut o = vec![obj(1, "person", 100.0, 100.0)];
        a.annotate(&frame_at(0, 1920, 1080), &[], &[], &mut o);
        assert_eq!(o[0].attributes["motion.dwell_seconds"], 0);
        let mut o2 = vec![obj(1, "person", 100.0, 100.0)];
        a.annotate(&frame_at(7, 1920, 1080), &[], &[], &mut o2);
        assert_eq!(o2[0].attributes["motion.dwell_seconds"], 7);
    }

    #[test]
    fn zone_state_fsm_transitions_through_entering_inside_exiting() {
        let mut a = TrackAnnotator::new(AnnotatorConfig::default());
        // Box covering the upper-left quadrant in normalized coords.
        let zone = ZoneConfig {
            id: "z1".into(),
            name: "z1".into(),
            polygon: vec![(0.0, 0.0), (0.5, 0.0), (0.5, 0.5), (0.0, 0.5)],
            kind: ZoneKind::Inclusion,
            min_bbox_area_px_override: None,
        };
        let zones = vec![zone];

        // Frame 1: outside (center at 90% across).
        let mut o = vec![obj(1, "person", 1700.0, 100.0)];
        a.annotate(&frame_at(0, 1920, 1080), &zones, &[], &mut o);
        assert_eq!(o[0].attributes["motion.zone_state"], "outside");

        // Frame 2: cross into the zone → entering.
        let mut o = vec![obj(1, "person", 200.0, 200.0)];
        a.annotate(&frame_at(1, 1920, 1080), &zones, &[], &mut o);
        assert_eq!(o[0].attributes["motion.zone_state"], "entering");

        // Frame 3: still inside → inside.
        let mut o = vec![obj(1, "person", 300.0, 300.0)];
        a.annotate(&frame_at(2, 1920, 1080), &zones, &[], &mut o);
        assert_eq!(o[0].attributes["motion.zone_state"], "inside");

        // Frame 4: leave → exiting.
        let mut o = vec![obj(1, "person", 1700.0, 100.0)];
        a.annotate(&frame_at(3, 1920, 1080), &zones, &[], &mut o);
        assert_eq!(o[0].attributes["motion.zone_state"], "exiting");
    }

    #[test]
    fn a_track_first_seen_inside_a_zone_is_entering() {
        let mut a = TrackAnnotator::new(AnnotatorConfig::default());
        let zones = vec![ZoneConfig {
            id: "z1".into(),
            name: "z1".into(),
            polygon: vec![(0.0, 0.0), (0.5, 0.0), (0.5, 0.5), (0.0, 0.5)],
            kind: ZoneKind::Inclusion,
            min_bbox_area_px_override: None,
        }];
        let mut o = vec![obj(1, "person", 200.0, 200.0)];
        a.annotate(&frame_at(0, 1920, 1080), &zones, &[], &mut o);
        assert_eq!(o[0].attributes["motion.zone_state"], "entering");

        // Still inside on the next frame: entering is reported once.
        let mut o = vec![obj(1, "person", 300.0, 300.0)];
        a.annotate(&frame_at(1, 1920, 1080), &zones, &[], &mut o);
        assert_eq!(
            o[0].attributes["motion.zone_state"], "inside",
            "the first sight of a zone must record that the track is inside it"
        );
    }

    #[test]
    fn exclusion_zones_do_not_drive_zone_state() {
        let mut a = TrackAnnotator::new(AnnotatorConfig::default());
        let zone = ZoneConfig {
            id: "x".into(),
            name: "x".into(),
            polygon: vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)],
            kind: ZoneKind::Exclusion,
            min_bbox_area_px_override: None,
        };
        let mut o = vec![obj(1, "person", 100.0, 100.0)];
        a.annotate(&frame_at(0, 1920, 1080), &[zone], &[], &mut o);
        // Despite being inside the exclusion polygon, zone_state stays
        // outside — exclusion zones are a gate concern, not an annotator one.
        assert_eq!(o[0].attributes["motion.zone_state"], "outside");
    }

    #[test]
    fn zone_ids_lists_inclusion_zones_currently_inside() {
        let mut a = TrackAnnotator::new(AnnotatorConfig::default());
        // Two overlapping inclusion zones + one exclusion zone that
        // covers the whole frame. The exclusion zone must NEVER show
        // up in motion.zone_ids regardless of object position.
        let zones = vec![
            ZoneConfig {
                id: "parking".into(),
                name: "parking".into(),
                polygon: vec![(0.0, 0.0), (0.5, 0.0), (0.5, 1.0), (0.0, 1.0)],
                kind: ZoneKind::Inclusion,
                min_bbox_area_px_override: None,
            },
            ZoneConfig {
                id: "loading_dock".into(),
                name: "loading_dock".into(),
                polygon: vec![(0.2, 0.2), (0.6, 0.2), (0.6, 0.6), (0.2, 0.6)],
                kind: ZoneKind::Inclusion,
                min_bbox_area_px_override: None,
            },
            ZoneConfig {
                id: "should_never_appear".into(),
                name: "x".into(),
                polygon: vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)],
                kind: ZoneKind::Exclusion,
                min_bbox_area_px_override: None,
            },
        ];

        // Center at (0.15, 0.15) — inside `parking` only.
        let mut o = vec![obj(1, "person", 1920.0 * 0.15, 1080.0 * 0.15)];
        a.annotate(&frame_at(0, 1920, 1080), &zones, &[], &mut o);
        let ids = o[0].attributes["motion.zone_ids"].as_array().unwrap();
        assert_eq!(ids.len(), 1);
        assert_eq!(ids[0], "parking");

        // Center at (0.4, 0.4) — inside BOTH parking and loading_dock.
        let mut o = vec![obj(1, "person", 1920.0 * 0.4, 1080.0 * 0.4)];
        a.annotate(&frame_at(1, 1920, 1080), &zones, &[], &mut o);
        let ids = o[0].attributes["motion.zone_ids"].as_array().unwrap();
        let id_strs: Vec<&str> = ids.iter().map(|v| v.as_str().unwrap()).collect();
        assert!(id_strs.contains(&"parking"));
        assert!(id_strs.contains(&"loading_dock"));
        assert!(!id_strs.contains(&"should_never_appear"));

        // Center at (0.9, 0.9) — outside both inclusion zones.
        let mut o = vec![obj(1, "person", 1920.0 * 0.9, 1080.0 * 0.9)];
        a.annotate(&frame_at(2, 1920, 1080), &zones, &[], &mut o);
        let ids = o[0].attributes["motion.zone_ids"].as_array().unwrap();
        assert!(ids.is_empty());
    }

    #[test]
    fn group_size_counts_same_label_neighbors_minus_self() {
        let mut a = TrackAnnotator::new(AnnotatorConfig::default());
        let mut o = vec![
            obj(1, "person", 100.0, 100.0),
            obj(2, "person", 110.0, 100.0),
            obj(3, "person", 120.0, 100.0),
            obj(4, "dog", 105.0, 100.0),      // different label, ignored
            obj(5, "person", 1000.0, 1000.0), // far away, ignored
        ];
        a.annotate(&frame_at(0, 1920, 1080), &[], &[], &mut o);
        assert_eq!(o[0].attributes["group.size"], 2);
        assert_eq!(o[1].attributes["group.size"], 2);
        assert_eq!(o[2].attributes["group.size"], 2);
        assert_eq!(o[4].attributes["group.size"], 0);
    }

    #[test]
    fn stale_track_state_is_gc_after_threshold() {
        let cfg = AnnotatorConfig {
            stale_state_frames: 2,
            ..Default::default()
        };
        let mut a = TrackAnnotator::new(cfg);
        let mut o = vec![obj(1, "person", 100.0, 100.0)];
        a.annotate(&frame_at(0, 1920, 1080), &[], &[], &mut o);
        assert_eq!(a.state_by_track.len(), 1);

        // Three more frames with NO objects — track 1 is now stale and
        // should be evicted by the 4th frame (3 ticks > 2 stale_state_frames).
        a.annotate(&frame_at(1, 1920, 1080), &[], &[], &mut []);
        a.annotate(&frame_at(2, 1920, 1080), &[], &[], &mut []);
        a.annotate(&frame_at(3, 1920, 1080), &[], &[], &mut []);
        assert_eq!(
            a.state_by_track.len(),
            0,
            "stale track state should be GC'd"
        );
    }

    #[test]
    fn point_in_polygon_basic_square() {
        let sq = vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)];
        assert!(point_in_normalized_polygon(0.5, 0.5, &sq));
        assert!(!point_in_normalized_polygon(1.5, 0.5, &sq));
    }

    #[test]
    fn compass8_cardinals() {
        // dx > 0, dy = 0 → east
        assert_eq!(compass8(10.0, 0.0), "e");
        // dx = 0, dy < 0 → image-up → north
        assert_eq!(compass8(0.0, -10.0), "n");
        // dx < 0, dy = 0 → west
        assert_eq!(compass8(-10.0, 0.0), "w");
        // dx = 0, dy > 0 → image-down → south
        assert_eq!(compass8(0.0, 10.0), "s");
    }

    // ---- Phase M_PERF_CROWD C2 — spatial-bucketed group.size ----

    fn lcg_next(s: &mut u64) -> u64 {
        *s = s
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *s
    }

    fn track_with_bbox(
        track_id: TrackId,
        label: &str,
        cx: f32,
        cy: f32,
        w: f32,
        h: f32,
    ) -> TrackedObject {
        TrackedObject {
            track_id,
            label: label.into(),
            confidence: 0.9,
            bbox: BBox {
                x1: cx - w * 0.5,
                y1: cy - h * 0.5,
                x2: cx + w * 0.5,
                y2: cy + h * 0.5,
            },
            detection_bbox: None,
            age_frames: 1,
            age_ms: 0,
            attributes: Default::default(),
        }
    }

    #[test]
    fn bucketed_group_size_matches_naive_on_random_cluster() {
        // For a randomly placed cluster of same-label and mixed-label
        // tracks in a 1920×1080 frame, the bucketed group-size pre-pass
        // must agree byte-for-byte with the naive O(N²) pass.
        //
        // Bucket size 96 px is comfortably > max half-perimeter
        // (max bbox 60×60 → max radius = 2.5 × 60 = 150 px) — so the
        // 3×3-of-cell-equivalent walk (here AABB-of-disk) covers every
        // possible neighbour. (Actually with radius up to 150 px and
        // bucket 96 px the walk spans ~4×4 cells per track.)
        let labels = ["person", "vehicle.car", "dog"];
        let mut seed = 0x00C0_FFEE_F00D_u64;
        let mut objects_naive: Vec<TrackedObject> = (0..60)
            .map(|i| {
                let label = labels[(lcg_next(&mut seed) % 3) as usize];
                let cx = (lcg_next(&mut seed) % 1920) as f32;
                let cy = (lcg_next(&mut seed) % 1080) as f32;
                let w = 20.0 + (lcg_next(&mut seed) % 40) as f32;
                let h = 20.0 + (lcg_next(&mut seed) % 40) as f32;
                track_with_bbox(i as TrackId + 1, label, cx, cy, w, h)
            })
            .collect();
        let mut objects_bucketed = objects_naive.clone();

        let mut a_naive = TrackAnnotator::new(AnnotatorConfig::default());
        a_naive.annotate(&frame_at(0, 1920, 1080), &[], &[], &mut objects_naive);

        let mut a_bucketed = TrackAnnotator::new(AnnotatorConfig {
            group_spatial_bucket_size_px: Some(96),
            ..Default::default()
        });
        a_bucketed.annotate(&frame_at(0, 1920, 1080), &[], &[], &mut objects_bucketed);

        for (n, b) in objects_naive.iter().zip(objects_bucketed.iter()) {
            assert_eq!(n.track_id, b.track_id);
            assert_eq!(
                n.attributes["group.size"], b.attributes["group.size"],
                "track {} group.size mismatch",
                n.track_id
            );
        }
    }

    #[test]
    fn bucketed_group_size_zero_size_falls_back_to_naive() {
        // `Some(0)` is treated identically to `None` — naive path.
        let labels = ["person", "vehicle.car"];
        let mut seed = 0xDEAD_BEEF_u64;
        let mut objects_naive: Vec<TrackedObject> = (0..30)
            .map(|i| {
                let label = labels[(lcg_next(&mut seed) % 2) as usize];
                let cx = (lcg_next(&mut seed) % 1280) as f32;
                let cy = (lcg_next(&mut seed) % 720) as f32;
                track_with_bbox(i as TrackId + 1, label, cx, cy, 30.0, 30.0)
            })
            .collect();
        let mut objects_zero = objects_naive.clone();

        let mut a_naive = TrackAnnotator::new(AnnotatorConfig::default());
        a_naive.annotate(&frame_at(0, 1280, 720), &[], &[], &mut objects_naive);

        let mut a_zero = TrackAnnotator::new(AnnotatorConfig {
            group_spatial_bucket_size_px: Some(0),
            ..Default::default()
        });
        a_zero.annotate(&frame_at(0, 1280, 720), &[], &[], &mut objects_zero);

        for (n, z) in objects_naive.iter().zip(objects_zero.iter()) {
            assert_eq!(n.attributes["group.size"], z.attributes["group.size"]);
        }
    }
}
