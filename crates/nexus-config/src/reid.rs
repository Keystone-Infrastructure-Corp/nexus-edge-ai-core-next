//! Phase 5.6 — cross-camera re-identification

use crate::inference::default_ep_priority;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// A re-ID model the engine can load: its wire id, its file name in the
/// model pack, and the input size and embedding length it was exported with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReidModel {
    pub id: &'static str,
    pub file: &'static str,
    pub input_w: u32,
    pub input_h: u32,
    pub dim: usize,
}

/// Every re-ID model the engine knows. The first row is the default.
pub const REID_MODELS: [ReidModel; 2] = [
    ReidModel {
        id: "dinov2-s-v1",
        file: "dinov2_s_224.onnx",
        input_w: 224,
        input_h: 224,
        dim: 384,
    },
    ReidModel {
        id: "osnet-ain-x1.0-v1",
        file: "osnet_ain_x1_0_256x128.onnx",
        input_w: 128,
        input_h: 256,
        dim: 512,
    },
];

/// The [`REID_MODELS`] row with this id.
pub fn reid_model(id: &str) -> Option<ReidModel> {
    REID_MODELS.into_iter().find(|m| m.id == id)
}

/// `[reid]` block. Disabled by default. When `enabled = true`, the
/// per-camera supervisor runs the configured [`nexus_reid::Extractor`]
/// on each stable track once on first-stable and again every
/// `emit_interval_s` of capture time, publishing `entity_sighting`
/// envelopes through the cloud tunnel. See
/// `crates/nexus-pipeline/src/entity_sighting.rs` for the per-track
/// FSM and `WEDGE_PLAN.md §4` for the wire contract.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ReidConfig {
    /// Master switch. `false` keeps the supervisor's per-frame
    /// scheduler tick alive (it's cheap) but installs the
    /// [`nexus_pipeline::NoopSightingHook`] so nothing reaches the
    /// cloud.
    #[serde(default)]
    pub enabled: bool,
    /// Optional ONNX file for the model named by `model_id`, and only
    /// that one. `None` uses the release's own `share/models/<file>`
    /// ([`ReidModel::file`]). With no usable file, or the engine's `ort`
    /// feature off, a `nexus_reid::MockExtractor` runs instead and nothing
    /// is published. A file copied by hand into `share/models` is lost at
    /// the next engine upgrade; a path outside the release folder is kept.
    #[serde(default)]
    pub model_path: Option<PathBuf>,
    /// Model id string. MUST match the cloud's wire allowlist —
    /// "dinov2-s-v1" (384-dim, default) or "osnet-ain-x1.0-v1" (512-dim);
    /// see [`REID_MODELS`]. Anything else logs an error and runs the mock.
    /// A model chosen through the admin API wins over this one.
    #[serde(default = "default_reid_model_id")]
    pub model_id: String,
    /// Embedding dimension. For a known `model_id` the engine uses the
    /// model's own (384 for dinov2-s-v1, 512 for osnet-ain-x1.0-v1) and
    /// warns when this disagrees.
    #[serde(default = "default_reid_dim")]
    pub dim: usize,
    /// Periodic re-emit cadence in seconds. After the first
    /// stable-track emit, the scheduler waits this long before
    /// firing again. Default 5s — bandwidth-friendly at ~7-10
    /// concurrent tracks per camera.
    #[serde(default = "default_reid_emit_interval_s")]
    pub emit_interval_s: u64,
    /// Concurrent-track count above which the scheduler switches
    /// the periodic re-emit branch to [`crowded_emit_interval_s`].
    /// `0` disables the adaptive cadence (always use
    /// `emit_interval_s`). M_PERF_CROWD B2 — defaults to 15.
    /// First-emit unaffected: freshly-stable entities still emit
    /// promptly so the cloud linker can stitch them.
    #[serde(default = "default_reid_crowded_track_threshold")]
    pub crowded_track_threshold: u32,
    /// Periodic re-emit cadence in seconds used while the per-camera
    /// tracked-object count exceeds [`crowded_track_threshold`].
    /// M_PERF_CROWD B2 — defaults to 15s, giving ~3× bandwidth
    /// reduction at 30+ concurrent tracks (30 × every-5s →
    /// 30 × every-15s).
    #[serde(default = "default_reid_crowded_emit_interval_s")]
    pub crowded_emit_interval_s: u64,
    /// Minimum tracker `age_frames` before the first emit fires.
    /// Filters out single-frame false positives that the tracker
    /// would otherwise let through. Default 5 frames (~165 ms at
    /// 30 fps; ~1 s at 5 fps).
    #[serde(default = "default_reid_min_track_age_frames")]
    pub min_track_age_frames: u32,
    /// M_PERF_CROWD B4 — worker-side bbox-width floor (pixels in
    /// supervisor-frame coordinates, pre-crop-resize) for re-id
    /// extraction. Snapshots whose source bbox width is below this
    /// value are dropped before the batched ORT call so we don't
    /// burn compute on crops too small to embed reliably.
    ///
    /// Threshold tuning:
    /// * **Reduce (20-24)** if same-person sightings from different
    ///   cameras/poses aren't linking — relaxation captures more
    ///   pose variations so the cross-camera kNN has more chances
    ///   to find common neighbors (trades some noise for recall).
    /// * **Increase (48-64)** if the same person is appearing as
    ///   multiple entities due to embedding drift across angles
    ///   — stricter filtering reduces noisy small-crop embeddings.
    ///
    /// Default 16 (paired with a 40px height floor). Measured 2026-12-24
    /// on production footage at the 512x288 analysis frame: 31% of detected
    /// people fell below the former 40x96 floor, and crops between 16x40 and
    /// that floor separated people nearly as well as larger ones (43%
    /// against 46% recall at 1% false matches for the default model). The
    /// floor is in pixels of the analysis frame and does not scale with its
    /// size, so the measured 16x40 holds for a 512x288 frame. `0` disables
    /// the filter.
    #[serde(default = "default_reid_min_crop_w_px")]
    pub min_crop_w_px: u32,
    /// M_PERF_CROWD B4 — worker-side bbox-height floor (pixels) for
    /// re-id extraction. See [`min_crop_w_px`] for tuning guidance.
    /// Default 40, for the reason given there. `0` disables the filter.
    #[serde(default = "default_reid_min_crop_h_px")]
    pub min_crop_h_px: u32,
    /// Highest IoU a due track's box may share with another tracked object
    /// of the same class seen on this frame before its re-id crop is held back. An overlapped crop mixes
    /// two people into one embedding, so the scheduler waits for a clear
    /// frame and emits anyway once one `emit_interval_s` has passed since the
    /// track became due. `0.0` disables the check. Default 0.1; range
    /// 0.0..=1.0.
    #[serde(default = "default_reid_max_overlap_iou")]
    pub max_overlap_iou: f32,
    /// EP priority list for the ORT session. Applies to the auto-discovered
    /// release-staged model file too, not just an explicit
    /// `model_path`. `nexus-probe emit-config` pins this per box; the
    /// default chain below matches no shipped hardware.
    ///
    /// **Note for accelerator boxes:** bare `"openvino"` resolves to
    /// OpenVINO `device_type = AUTO`, which can only place the graph on
    /// a device whose OpenVINO plugin is actually loaded. On a box that
    /// only exposes one accelerator, name it explicitly (`"npu"` /
    /// `"gpu"`) or the ViT silently lands on the CPU EP.
    #[serde(default = "default_ep_priority")]
    pub ep_priority: Vec<String>,
    /// ORT intra-op thread-pool size for the extractor session.
    /// `None` (default) auto-sizes — see
    /// [`InferenceConfig::ort_intra_threads`].
    #[serde(default)]
    pub ort_intra_threads: Option<usize>,
    /// Let the extractor's ORT thread pool busy-wait before blocking.
    /// Disabled by default — see [`InferenceConfig::ort_allow_spinning`].
    #[serde(default)]
    pub ort_allow_spinning: bool,
}

impl Default for ReidConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            model_path: None,
            model_id: default_reid_model_id(),
            dim: default_reid_dim(),
            emit_interval_s: default_reid_emit_interval_s(),
            crowded_track_threshold: default_reid_crowded_track_threshold(),
            crowded_emit_interval_s: default_reid_crowded_emit_interval_s(),
            min_track_age_frames: default_reid_min_track_age_frames(),
            min_crop_w_px: default_reid_min_crop_w_px(),
            min_crop_h_px: default_reid_min_crop_h_px(),
            max_overlap_iou: default_reid_max_overlap_iou(),
            ep_priority: default_ep_priority(),
            ort_intra_threads: None,
            ort_allow_spinning: false,
        }
    }
}

fn default_reid_model_id() -> String {
    "dinov2-s-v1".into()
}
fn default_reid_dim() -> usize {
    384
}
fn default_reid_emit_interval_s() -> u64 {
    5
}
fn default_reid_crowded_track_threshold() -> u32 {
    15
}
fn default_reid_crowded_emit_interval_s() -> u64 {
    15
}
fn default_reid_min_track_age_frames() -> u32 {
    5
}
fn default_reid_min_crop_w_px() -> u32 {
    16
}
fn default_reid_min_crop_h_px() -> u32 {
    40
}
fn default_reid_max_overlap_iou() -> f32 {
    0.1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spec_232_defaults() {
        let c: ReidConfig = toml::from_str("").unwrap();
        assert_eq!(c.max_overlap_iou, 0.1);
        assert_eq!(c.min_crop_w_px, 16);
        assert_eq!(c.min_crop_h_px, 40);
        assert_eq!(ReidConfig::default().max_overlap_iou, 0.1);
    }

    #[test]
    fn reid_model_lookup_gives_each_models_own_shape() {
        let shape = |id| reid_model(id).map(|m| (m.file, m.input_w, m.input_h, m.dim));
        assert_eq!(
            shape("dinov2-s-v1"),
            Some(("dinov2_s_224.onnx", 224, 224, 384))
        );
        assert_eq!(
            shape("osnet-ain-x1.0-v1"),
            Some(("osnet_ain_x1_0_256x128.onnx", 128, 256, 512))
        );
        assert_eq!(shape("osnet-x1.0-v1"), None);
    }

    #[test]
    fn default_model_id_and_dim_match_a_known_model() {
        let c = ReidConfig::default();
        assert_eq!(reid_model(&c.model_id).map(|m| m.dim), Some(c.dim));
    }
}
