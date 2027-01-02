//! `InferenceRouter` — picks the right [`Detector`] per camera.
//!
//! M3 closeout. The rest of the stack already knows how to:
//!   * build one detector at a time ([`crate::build`]),
//!   * route per-frame work through it (the supervisor),
//!   * fan-push per-camera config to every backend in a pool.
//!
//! What was missing: the ability to run *different* model kinds for
//! different cameras in the same engine — e.g. one operator running
//! `yolo` on cameras with hard accuracy requirements and `yolo_world`
//! on the rest. That's what `CameraConfig.model_override` is for, and
//! this router is the layer that honors it.
//!
//! Shape:
//!   * One [`InferenceLayer`] per *unique* model identity referenced by
//!     any enabled camera. As of v0.1.19 identity = `(kind, input_w,
//!     input_h)` — two cameras that both override `kind = "yolo"` but
//!     ask for different input sizes (640 vs. 1280) get *separate*
//!     layers, each backed by its own per-size ONNX. Without this
//!     per-size key, the router would dedupe by kind alone and the
//!     first camera to introduce a kind would lock in its size for
//!     every sibling — silently. Layers share backend / workers /
//!     ep_priority with the default; only the `model` substruct
//!     changes.
//!   * [`detector_for_camera`] picks the layer keyed by the camera's
//!     override (or the default identity), falling back to the
//!     default if the override couldn't be built.
//!   * [`default_pool`] gives the OPS API back its single-pool view
//!     (shows the default identity's pool — every other identity's
//!     pool is observable on `pools()` once the API surfaces it).
//!   * [`detectors`] returns `(kind, detector)` pairs (kind only —
//!     callers like `models_catalog` collect into a kind-keyed set
//!     and don't care which size variant). If two layers share a
//!     kind, both surface as `("yolo", _)` — consumers that need to
//!     disambiguate should use [`layer_keys`].

use std::collections::BTreeMap;
use std::sync::Arc;

use nexus_config::{CameraConfig, DetectorSize, InferenceConfig, ModelConfig};
use tracing::{error, info, warn};

use crate::detectors::{Detector, InferenceError};
use crate::pool::DetectorPool;
use crate::visual_prompts::VisualPromptStore;
use crate::{build_with_context, BuildContext, InferenceLayer, MinScoreDetector};

/// Composite identity key for an inference layer. Two cameras share a
/// layer iff they would produce equal `LayerKey`s. Built from the
/// `kind` + `(input_w, input_h)` of the camera's resolved model config
/// (override if set, default otherwise).
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct LayerKey {
    kind: String,
    input_w: u32,
    input_h: u32,
    /// SPEC-227 — nano and small at one shape are different models.
    size: DetectorSize,
}

impl LayerKey {
    fn from_model(model: &ModelConfig) -> Self {
        Self {
            kind: model.kind.clone(),
            input_w: model.input_width,
            input_h: model.input_height,
            size: model.size,
        }
    }

    /// Key for the threshold-floor map. The closed-vocab aliases build
    /// one model (`build_detector_kind`) and on Hailo share one cached
    /// detector, so they must share one floor.
    fn floor_key(&self) -> Self {
        let kind = if is_closed_vocab(&self.kind) {
            "yolo".into()
        } else {
            self.kind.clone()
        };
        Self {
            kind,
            ..self.clone()
        }
    }

    fn display(&self) -> String {
        let size = match self.size {
            DetectorSize::N => "",
            DetectorSize::S => ":s",
        };
        format!("{}{size}@{}x{}", self.kind, self.input_w, self.input_h)
    }
}

/// Whether two models share one threshold floor (one detector on Hailo).
pub(crate) fn same_floor(a: &ModelConfig, b: &ModelConfig) -> bool {
    LayerKey::from_model(a).floor_key() == LayerKey::from_model(b).floor_key()
}

pub struct InferenceRouter {
    /// Default identity — used by every camera that doesn't override.
    default_key: LayerKey,
    layers: BTreeMap<LayerKey, InferenceLayer>,
    /// `inference.model.score_threshold`: what a camera with no override asks for.
    default_threshold: f32,
    /// The score threshold each layer's detector was built with. A layer
    /// is shared, so this is a floor: nothing below it ever leaves the
    /// detector, whatever a camera on it asks for.
    floors: BTreeMap<LayerKey, f32>,
    /// The host config every layer derives from (backend, EPs, model pack).
    host: InferenceConfig,
}

impl InferenceRouter {
    /// Build a router from one default config + the list of cameras that
    /// will run on it. Walks `cameras` for every distinct override
    /// identity and builds an additional [`InferenceLayer`] for each,
    /// sharing the default's backend / workers / ep_priority.
    ///
    /// Disabled cameras are still considered — we want the router to
    /// own a layer the moment a camera is re-enabled at runtime, not
    /// only after a process restart. Building unused layers is cheap on
    /// the in_process backend (one Arc) and the operator opted in by
    /// declaring the override.
    pub fn build(
        default_cfg: &InferenceConfig,
        cameras: &[CameraConfig],
    ) -> Result<Self, InferenceError> {
        Self::build_with_visual_store(default_cfg, cameras, None, None)
    }

    /// Same as [`Self::build`] but also wires a [`VisualPromptStore`]
    /// (required when any camera uses `model_override.kind =
    /// "yoloe_visual"`) and an optional embedding-dim override.
    pub fn build_with_visual_store(
        default_cfg: &InferenceConfig,
        cameras: &[CameraConfig],
        visual_prompt_store: Option<Arc<dyn VisualPromptStore>>,
        visual_embedding_dim: Option<usize>,
    ) -> Result<Self, InferenceError> {
        // SPEC-227 — a small default this core cannot run boots on nano.
        let mut host = default_cfg.clone();
        if let Err(why) = refuse_unrunnable_size(&host) {
            error!("router: inference.model {why}; ignoring size `s`, running size `n`");
            to_nano(&mut host.model);
        }
        let default_cfg = &host;
        let default_key = LayerKey::from_model(&default_cfg.model);
        let mut layers: BTreeMap<LayerKey, InferenceLayer> = BTreeMap::new();

        // Each shared layer is built at the LOWEST threshold any camera on
        // it asks for; `detector_for_camera` re-applies each camera's own.
        // Built at the first camera's instead, a camera asking for less
        // lost its candidates inside the detector, by camera order.
        let mut floors: BTreeMap<LayerKey, f32> = BTreeMap::new();
        floors.insert(default_key.floor_key(), default_cfg.model.score_threshold);
        // SPEC-227 — the key of the layer a model really gets, so a size this
        // core cannot run lowers the floor of the one it runs instead.
        let resolved = |m: &ModelConfig| {
            settle_size(default_cfg, m)
                .0
                .map_or_else(|| default_key.clone(), |c| LayerKey::from_model(&c.model))
        };
        let mut lower = |key: LayerKey, threshold: f32| {
            floors
                .entry(key.floor_key())
                .and_modify(|f| *f = f.min(threshold))
                .or_insert(threshold);
        };
        for cam in cameras {
            let base = cam.detector.model_override.as_ref();
            let threshold = base.map_or(default_cfg.model.score_threshold, |m| m.score_threshold);
            if let Some(m) = base {
                lower(resolved(m), threshold);
            }
            if let (Some(dw), Some(dh)) = (
                cam.behavior.detector_downscale_to_width,
                cam.behavior.detector_downscale_to_height,
            ) {
                let mut low = base.unwrap_or(&default_cfg.model).clone();
                low.input_width = dw;
                low.input_height = dh;
                lower(resolved(&low), threshold);
            }
        }
        // An ensemble member shares a standalone layer's detector on Hailo
        // (cached per HEF), so its threshold lowers that layer's floor too.
        // Members are built at that floor too (`BuildContext::score_floor`),
        // so build order does not matter.
        let models = std::iter::once(&default_cfg.model).chain(
            cameras
                .iter()
                .filter_map(|c| c.detector.model_override.as_ref()),
        );
        for member in models.flat_map(|m| &m.members) {
            // A member's `s` is always refused, so every member builds as nano.
            let key = LayerKey {
                size: DetectorSize::N,
                ..LayerKey::from_model(member)
            };
            lower(key, member.score_threshold);
        }
        let ctx = BuildContext {
            visual_prompt_store,
            visual_embedding_dim,
            score_floor: Some(Arc::new({
                let floors = floors.clone();
                move |m: &ModelConfig| {
                    floors
                        .get(&LayerKey::from_model(m).floor_key())
                        .copied()
                        .unwrap_or(m.score_threshold)
                }
            })),
        };
        let with_floor = |mut cfg: InferenceConfig, key: &LayerKey| {
            if let Some(floor) = floors.get(&key.floor_key()) {
                cfg.model.score_threshold = *floor;
            }
            cfg
        };
        let default_layer =
            build_with_context(&with_floor(default_cfg.clone(), &default_key), &ctx)?;
        info!(
            key = %default_key.display(),
            "router: built default inference layer"
        );
        layers.insert(default_key.clone(), default_layer);

        // Walk overrides, dedup by (kind, input_w, input_h). Two
        // cameras that pick the same kind+size share one layer (each
        // camera's score_threshold is re-applied in `detector_for_camera`).
        // The (kind, size) key matters: as of v0.1.19 we ship three
        // per-size yolo26n ONNXs and the engine's `from_config` picks
        // the file by input_width — two cameras with kind=yolo but
        // different sizes MUST get different layers, otherwise the
        // first one to be processed silently locks the size.
        for cam in cameras {
            let Some(override_cfg) = cam.detector.model_override.as_ref() else {
                continue;
            };
            let mut key = LayerKey::from_model(override_cfg);
            if key == default_key || layers.contains_key(&key) {
                continue;
            }
            // Every camera that resolves to this override identity, so a
            // failure names all of them rather than the first one seen.
            let camera_ids: Vec<i64> = cameras
                .iter()
                .filter(|c| {
                    c.detector.model_override.as_ref().map(LayerKey::from_model)
                        == Some(key.clone())
                })
                .map(|c| c.id)
                .collect();
            let (settled, refused) = settle_size(default_cfg, override_cfg);
            if let Some(why) = refused {
                warn!(
                    key = %key.display(),
                    camera_ids = ?camera_ids,
                    runs = %settled.as_ref().map_or_else(
                        || default_key.display(),
                        |c| LayerKey::from_model(&c.model).display()
                    ),
                    "router: per-camera model_override {why}; ignoring that size"
                );
            }
            let Some(derived) = settled else { continue };
            key = LayerKey::from_model(&derived.model);
            if layers.contains_key(&key) {
                continue;
            }
            let derived = with_floor(derived, &key);
            match build_with_context(&derived, &ctx) {
                Ok(layer) => {
                    // A fail-soft build still returns Ok, with a detector
                    // that reports nothing; its own error log names only
                    // `inference.model`, so say which config it really was.
                    if layer.detector.name() == "unavailable" {
                        error!(
                            key = %key.display(),
                            camera_ids = ?camera_ids,
                            "router: the per-camera model_override (not inference.model) \
                             for these cameras failed to build; they will report ZERO \
                             detections until that override is corrected"
                        );
                    } else {
                        info!(
                            key = %key.display(),
                            camera_ids = ?camera_ids,
                            "router: built override inference layer"
                        );
                    }
                    layers.insert(key, layer);
                }
                Err(e) => {
                    warn!(
                        key = %key.display(),
                        camera_ids = ?camera_ids,
                        "router: failed to build the per-camera model_override layer \
                         (not inference.model) ({e}); these cameras will fall back to \
                         the default identity"
                    );
                }
            }
        }

        // M_PERF_CROWD Phase E3 — pre-build a low-res inference layer
        // for each camera that opted into adaptive detector input
        // downscale. The low-res layer reuses the camera's effective
        // model `kind` (override if set, default otherwise) but swaps
        // `input_width` / `input_height` for the operator-specified
        // downscale target. Same dedup as overrides: layers are keyed
        // by `(kind, input_w, input_h)`, so multiple cameras that
        // share a (kind, size) downscale target reuse one layer.
        for cam in cameras {
            let (Some(dw), Some(dh)) = (
                cam.behavior.detector_downscale_to_width,
                cam.behavior.detector_downscale_to_height,
            ) else {
                continue;
            };
            let base_model = cam
                .detector
                .model_override
                .as_ref()
                .unwrap_or(&default_cfg.model);
            let mut low_model = base_model.clone();
            low_model.input_width = dw;
            low_model.input_height = dh;
            let mut key = LayerKey::from_model(&low_model);
            if layers.contains_key(&key) {
                continue;
            }
            let (settled, refused) = settle_size(default_cfg, &low_model);
            if let Some(why) = refused {
                warn!(
                    key = %key.display(),
                    camera_id = cam.id,
                    runs = %settled.as_ref().map_or_else(
                        || "no low-res layer".to_owned(),
                        |c| LayerKey::from_model(&c.model).display()
                    ),
                    "router: low-res layer {why}; ignoring that size"
                );
            }
            let Some(derived) = settled else { continue };
            key = LayerKey::from_model(&derived.model);
            if layers.contains_key(&key) {
                continue;
            }
            let derived = with_floor(derived, &key);
            match build_with_context(&derived, &ctx) {
                Ok(layer) => {
                    info!(
                        key = %key.display(),
                        camera_id = cam.id,
                        "router: built low-res inference layer (E3 downscale)"
                    );
                    layers.insert(key, layer);
                }
                Err(e) => {
                    warn!(
                        key = %key.display(),
                        camera_id = cam.id,
                        "router: failed to build low-res layer ({e}); \
                         camera will stay on its high-res detector even when crowded"
                    );
                }
            }
        }

        Ok(Self {
            default_key,
            layers,
            default_threshold: default_cfg.model.score_threshold,
            floors,
            host: default_cfg.clone(),
        })
    }

    /// Detector for a given camera. Picks the override-identity layer
    /// if one exists for that camera's override; falls back to the
    /// default identity otherwise. Always returns some `Arc<dyn
    /// Detector>` — the default layer is built before this can be
    /// called, so the fallback is total.
    #[expect(
        clippy::expect_used,
        reason = "the default layer is inserted into `layers` in `build_with_visual_store` and `layers` is never mutated afterwards"
    )]
    pub fn detector_for_camera(&self, cam: &CameraConfig) -> Arc<dyn Detector> {
        // An override whose layer is missing already got a build-time
        // warning; on the hot path it just uses the default.
        let key = self.main_key(cam);
        let detector = self
            .layers
            .get(&key)
            .expect("router invariant: default layer present")
            .detector
            .clone();
        self.with_camera_threshold(cam, &key, detector)
    }

    /// The layer a camera's main detector really runs on: its override's
    /// when that was built, the default otherwise.
    /// SPEC-227: an override whose size this core could not run, runs the
    /// size [`settle_size`] gave it.
    fn main_key(&self, cam: &CameraConfig) -> LayerKey {
        let Some(key) = cam
            .detector
            .model_override
            .as_ref()
            .map(LayerKey::from_model)
        else {
            return self.default_key.clone();
        };
        self.built(key).unwrap_or_else(|| self.default_key.clone())
    }

    /// `key`, or the same model at the size built in its place.
    fn built(&self, key: LayerKey) -> Option<LayerKey> {
        let other = if one_size(&self.host, &key.kind) {
            self.host.model.size
        } else {
            DetectorSize::N
        };
        let instead = LayerKey {
            size: other,
            ..key.clone()
        };
        [key, instead]
            .into_iter()
            .find(|k| self.layers.contains_key(k))
    }

    /// The `(kind, input width, input height)` of the layer
    /// [`Self::main_key`] picks: what the camera's main detector really runs,
    /// a never-built override included (that runs on the default).
    pub fn main_model(&self, cam: &CameraConfig) -> (String, u32, u32) {
        let key = self.main_key(cam);
        (key.kind, key.input_w, key.input_h)
    }

    /// SPEC-227 — the detector size of the layer [`Self::main_key`] picks:
    /// `n` when a requested `s` was refused at boot, or did not open.
    pub fn main_size(&self, cam: &CameraConfig) -> DetectorSize {
        self.size_running(&self.main_key(cam))
    }

    /// The size of the layer [`Self::main_key`] picks, which stays the same
    /// when nano later replaces it: a restart would not change what runs.
    pub fn layer_size(&self, cam: &CameraConfig) -> DetectorSize {
        self.main_key(cam).size
    }

    /// The size `key`'s layer detects with: nano when a Hailo chip could not
    /// open the small file (SPEC-290), which a worker process reports late.
    fn size_running(&self, key: &LayerKey) -> DetectorSize {
        let replaced = key.size != DetectorSize::N
            && (self.layers.get(key)).is_some_and(|l| crate::health::runs_nano(&l.identity));
        if replaced {
            DetectorSize::N
        } else {
            key.size
        }
    }

    /// The camera's E3 low-res layer, when it asked for one and it built, at
    /// the size [`settle_size`] gave that shape.
    fn low_res_key(&self, cam: &CameraConfig) -> Option<LayerKey> {
        let key = LayerKey {
            input_w: cam.behavior.detector_downscale_to_width?,
            input_h: cam.behavior.detector_downscale_to_height?,
            ..cam
                .detector
                .model_override
                .as_ref()
                .map_or_else(|| self.default_key.clone(), LayerKey::from_model)
        };
        self.built(key)
    }

    /// Re-apply the camera's own threshold on top of a shared layer's.
    fn with_camera_threshold(
        &self,
        cam: &CameraConfig,
        key: &LayerKey,
        detector: Arc<dyn Detector>,
    ) -> Arc<dyn Detector> {
        match self.thresholds_on(cam, key) {
            Some((_, effective)) => Arc::new(MinScoreDetector::new(detector, effective)),
            None => detector,
        }
    }

    /// `(requested, effective)` for `cam` on the layer `key` it actually
    /// runs on. `None` when that layer is an ensemble, whose members carry
    /// their own thresholds; an ensemble override's own top-level
    /// threshold is ignored the same way, so one that fell back to the
    /// default layer asks for the default threshold.
    fn thresholds_on(&self, cam: &CameraConfig, key: &LayerKey) -> Option<(f32, f32)> {
        if key.kind == "ensemble" {
            return None;
        }
        let requested = match cam.detector.model_override.as_ref() {
            Some(m) if m.kind != "ensemble" => m.score_threshold,
            _ => self.default_threshold,
        };
        let floor = self
            .floors
            .get(&key.floor_key())
            .copied()
            .unwrap_or(requested);
        Some((requested, requested.max(floor)))
    }

    /// `(requested, effective)` score threshold for a camera. They differ
    /// only when the camera asks for less than a shared layer it uses
    /// (main, or E3 low-res) was built with at boot, which a restart
    /// fixes; effective is the higher of the two layers. `None` when the
    /// main layer is an ensemble.
    pub fn score_thresholds_for_camera(&self, cam: &CameraConfig) -> Option<(f32, f32)> {
        let (requested, mut effective) = self.thresholds_on(cam, &self.main_key(cam))?;
        if let Some((_, low)) = self
            .low_res_key(cam)
            .and_then(|k| self.thresholds_on(cam, &k))
        {
            effective = effective.max(low);
        }
        Some((requested, effective))
    }

    /// M_PERF_CROWD Phase E3 — low-res detector for a camera that
    /// opted into adaptive downscale. Returns `None` when the camera
    /// hasn't set both `detector_downscale_to_width` and
    /// `detector_downscale_to_height`, or when the low-res layer
    /// failed to build (a startup `warn!` already explained why). The
    /// supervisor uses this companion to `detector_for_camera` and
    /// picks between the two based on its per-camera
    /// `CrowdHysteresis` state.
    pub fn detector_for_camera_low_res(&self, cam: &CameraConfig) -> Option<Arc<dyn Detector>> {
        let key = self.low_res_key(cam)?;
        let detector = self.layers.get(&key)?.detector.clone();
        Some(self.with_camera_threshold(cam, &key, detector))
    }

    /// Default identity's pool, for back-compat with the existing
    /// `/api/v1/backends` endpoint.
    pub fn default_pool(&self) -> Option<Arc<DetectorPool>> {
        self.layers
            .get(&self.default_key)
            .and_then(|l| l.pool.clone())
    }

    /// Every (kind, pool) the router owns. Future expansion of the
    /// OPS API — today only `default_pool()` is surfaced. Returns the
    /// kind alone (not the composite identity) so the wire shape
    /// stays back-compat; two layers that share a kind both surface
    /// as `("yolo", _)`.
    pub fn pools(&self) -> Vec<(String, Arc<DetectorPool>)> {
        self.layers
            .iter()
            .filter_map(|(k, l)| l.pool.clone().map(|p| (k.kind.clone(), p)))
            .collect()
    }

    /// Every (kind, detector) — useful for fan-pushing per-camera config
    /// updates to the right detector at startup or hot reload. Returns
    /// the kind alone (not the composite identity); see [`layer_keys`]
    /// for the disambiguated form.
    pub fn detectors(&self) -> Vec<(String, Arc<dyn Detector>)> {
        self.layers
            .iter()
            .map(|(k, l)| (k.kind.clone(), l.detector.clone()))
            .collect()
    }

    /// Every layer's composite identity (`kind@WxH`) as a display
    /// string. Useful for diagnostics / `/api/v1/backends` extensions —
    /// callers that need to enumerate every distinct (kind, size)
    /// layer should consume this instead of [`detectors`].
    pub fn layer_keys(&self) -> Vec<String> {
        self.layers.keys().map(LayerKey::display).collect()
    }

    pub fn default_kind(&self) -> &str {
        &self.default_key.kind
    }

    /// SPEC-288 — the size the default detector runs, which is nano when
    /// this core could not run the one configured.
    pub fn default_size(&self) -> DetectorSize {
        self.size_running(&self.default_key)
    }

    /// SPEC-290 — the core's size as boot settled it, even when the chip did
    /// not open it: the one to save again, or one failed open would be kept.
    pub fn configured_size(&self) -> DetectorSize {
        self.host.model.size
    }

    /// SPEC-290 — the size a camera's own `yolo` model must have here: the
    /// core's on a Hailo chip, any elsewhere (`None`).
    pub fn camera_size(&self) -> Option<DetectorSize> {
        one_size(&self.host, "yolo").then_some(self.host.model.size)
    }

    /// SPEC-227 — why this core cannot run `model`'s detector size, checked
    /// before a config is saved so a refused one leaves the camera on the
    /// model it runs now. Size `s` on an ensemble member is always refused.
    pub fn refuse_unrunnable_size(&self, model: &ModelConfig) -> Result<(), String> {
        refuse_unrunnable_size(&derive_inference_cfg(&self.host, model))
    }

    /// SPEC-290 — [`Self::refuse_unrunnable_size`] for one camera's model:
    /// on a Hailo core it must also be the size the core runs.
    pub fn refuse_camera_size(&self, model: &ModelConfig) -> Result<(), String> {
        refuse_camera_size(&self.host, &derive_inference_cfg(&self.host, model))
    }

    /// SPEC-289 — whether this core can run the small closed-vocabulary
    /// detector at its default shape.
    pub fn can_run_small(&self) -> bool {
        self.refuse_unrunnable_size(&ModelConfig {
            kind: "yolo".to_owned(),
            size: DetectorSize::S,
            members: Vec::new(),
            ..self.host.model.clone()
        })
        .is_ok()
    }
}

fn to_nano(model: &mut ModelConfig) {
    model.size = DetectorSize::N;
    model.members.iter_mut().for_each(to_nano);
}

/// The closed-vocabulary ONNX for `size` at one shape, e.g. `yolo26s_512x288.onnx`.
pub(crate) fn closed_vocab_onnx(size: DetectorSize, w: u32, h: u32) -> String {
    format!("{}_{w}x{h}.onnx", size.yolo_stem())
}

/// The same for a Hailo chip, e.g. `yolo26s_512x288_hailo.hef`.
pub(crate) fn closed_vocab_hef(size: DetectorSize, w: u32, h: u32) -> String {
    format!("{}_{w}x{h}_hailo.hef", size.yolo_stem())
}

fn is_closed_vocab(kind: &str) -> bool {
    matches!(kind, "yolo" | "yolo26n" | "closed_vocab")
}

pub(crate) fn lists_backend(ep_priority: &[String], name: &str) -> bool {
    ep_priority
        .iter()
        .any(|ep| ep.trim().eq_ignore_ascii_case(name))
}

/// Whether every model of `kind` must have the core's size: the
/// closed-vocabulary ones, on a Hailo chip.
fn one_size(host: &InferenceConfig, kind: &str) -> bool {
    is_closed_vocab(kind) && lists_backend(&host.ep_priority, "hailo")
}

/// `npu` by name, or the `openvino` entry pointed at one through `OV_DEVICE`.
fn reaches_npu(ep_priority: &[String], ov_device: Option<&str>) -> bool {
    lists_backend(ep_priority, "npu")
        || (lists_backend(ep_priority, "openvino")
            && ov_device.is_some_and(|d| d.to_ascii_uppercase().contains("NPU")))
}

/// See [`InferenceRouter::refuse_unrunnable_size`]; `cfg` is the derived
/// per-layer config, so `pack_path` is already inherited from the host.
fn refuse_unrunnable_size(cfg: &InferenceConfig) -> Result<(), String> {
    fn any_small(m: &ModelConfig) -> bool {
        m.size != DetectorSize::N || m.members.iter().any(any_small)
    }
    let m = &cfg.model;
    // `LayerKey` does not carry member sizes, so a small member could share
    // a layer with a camera that asked for nano.
    if m.members.iter().any(any_small) {
        return Err(
            "detector size `s` is refused on an ensemble member: ensemble member sizes are not \
             supported; set `size` on a single `yolo` detector"
                .to_owned(),
        );
    }
    if m.size == DetectorSize::N {
        return Ok(());
    }
    if !is_closed_vocab(&m.kind) {
        return Err(format!(
            "detector size `s` applies only to the closed-vocabulary `yolo` detector, not `{}`",
            m.kind
        ));
    }
    let hailo = lists_backend(&cfg.ep_priority, "hailo");
    if !hailo && reaches_npu(&cfg.ep_priority, std::env::var("OV_DEVICE").ok().as_deref()) {
        if let Some(why) = crate::npu_small::refusal(m.input_width, m.input_height) {
            return Err(why);
        }
    }
    // On Hailo the ONNX file does not count: small would run on the CPU.
    let name = if hailo {
        closed_vocab_hef
    } else {
        closed_vocab_onnx
    };
    let file = name(m.size, m.input_width, m.input_height);
    match &m.pack_path {
        Some(pack) if pack.join(&file).is_file() => Ok(()),
        Some(pack) => Err(format!(
            "detector size `s` needs `{}`, which this core does not have",
            pack.join(&file).display()
        )),
        None => Err(format!(
            "detector size `s` needs `{file}`, and this core has no model pack configured"
        )),
    }
}

/// See [`InferenceRouter::refuse_camera_size`]; `cfg` is the camera's derived
/// config and `host` the core's, at the size it runs.
fn refuse_camera_size(host: &InferenceConfig, cfg: &InferenceConfig) -> Result<(), String> {
    /// The sizes `m` loads on the chip; an ensemble member is always nano.
    fn other_size(host: &InferenceConfig, m: &ModelConfig) -> Option<DetectorSize> {
        if one_size(host, &m.kind) {
            return (m.size != host.model.size).then_some(m.size);
        }
        m.members.iter().find_map(|m| other_size(host, m))
    }
    refuse_unrunnable_size(cfg)?;
    let name = |s| if s == DetectorSize::N { "n" } else { "s" };
    match other_size(host, &cfg.model) {
        None => Ok(()),
        Some(asked) => Err(format!(
            "detector size `{}` is refused: a Hailo chip runs one size for every camera, and \
             this core runs `{}`",
            name(asked),
            name(host.model.size)
        )),
    }
}

/// `model` as this host can run it, and why its size was changed when it was:
/// to the core's own size on Hailo, to nano elsewhere, at the same shape.
/// `None` when that has no file either, which leaves the core's default.
fn settle_size(
    host: &InferenceConfig,
    model: &ModelConfig,
) -> (Option<InferenceConfig>, Option<String>) {
    let mut cfg = derive_inference_cfg(host, model);
    let Err(why) = refuse_camera_size(host, &cfg) else {
        return (Some(cfg), None);
    };
    to_nano(&mut cfg.model);
    if one_size(host, &cfg.model.kind) {
        cfg.model.size = host.model.size;
    }
    let runs = refuse_camera_size(host, &cfg).is_ok();
    (runs.then_some(cfg), Some(why))
}

/// Build a per-kind [`InferenceConfig`] from the default by swapping the
/// `model` substruct for the camera's override. Backend strategy /
/// worker count / EP priority / fail-soft are inherited because they're
/// host-level decisions, not per-camera ones.
///
/// Within `model`, `pack_path` is the one field inherited when the
/// override leaves it `None`: it names where this host keeps its model
/// files, and the cloud's `normalize_detector_config` projection never
/// sends it, so a `None` there means "not stated", not "no pack" (#357).
/// Every other field is taken from the override as-is — in particular
/// `top_k` / `min_bbox_area_px` / `nms_spatial_bucket_size_px`, where
/// `None` is a meaningful "off" a camera may legitimately ask for.
pub(crate) fn derive_inference_cfg(
    default: &InferenceConfig,
    override_model: &ModelConfig,
) -> InferenceConfig {
    let mut derived = default.clone();
    derived.model = override_model.clone();
    if derived.model.pack_path.is_none() {
        derived.model.pack_path = default.model.pack_path.clone();
    }
    derived
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_config::{
        CameraConfig, InferenceBackendKind, InferenceConfig, ModelConfig, PoolWorkerKind,
    };
    use url::Url;

    fn cfg_with_kind(kind: &str) -> InferenceConfig {
        InferenceConfig {
            backend: InferenceBackendKind::InProcess,
            pool_worker_kind: PoolWorkerKind::Thread,
            workers: 1,
            restart_backoff_ms: 0,
            fail_soft: false,
            ep_priority: vec!["cpu".into()],
            ort_intra_threads: None,
            ort_allow_spinning: false,
            model: ModelConfig {
                kind: kind.into(),
                ..Default::default()
            },
        }
    }

    fn cam(id: i64, override_kind: Option<&str>) -> CameraConfig {
        CameraConfig {
            id,
            name: format!("cam-{id}"),
            ingest: nexus_config::CameraIngest {
                url: Url::parse("virtual://test").unwrap(),
                analysis_url: None,
                enabled: true,
                max_fps: 0,
                codec: None,
            },
            detector: nexus_config::CameraDetector {
                prompts: vec![],
                visual_prompts: vec![],
                model_override: override_kind.map(|k| ModelConfig {
                    kind: k.into(),
                    ..Default::default()
                }),
            },
            behavior: nexus_config::CameraBehavior {
                parking_lot_mode: false,
                anchor_ttl_secs: None,
                ..Default::default()
            },
            onvif: Default::default(),
            talk_down: Default::default(),
            zones: vec![],
        }
    }

    #[test]
    fn router_builds_only_default_when_no_overrides() {
        let cfg = cfg_with_kind("mock");
        let cams = vec![cam(1, None), cam(2, None)];
        let router = InferenceRouter::build(&cfg, &cams).unwrap();
        assert_eq!(router.default_kind(), "mock");
        assert_eq!(router.detectors().len(), 1);
    }

    #[test]
    fn router_builds_one_layer_per_unique_override_kind() {
        let cfg = cfg_with_kind("mock");
        let cams = vec![
            cam(1, None), // default
            cam(2, Some("classifier_ensemble")),
            cam(3, Some("classifier_ensemble")), // dedup
            cam(4, Some("open_vocab")),
        ];
        let router = InferenceRouter::build(&cfg, &cams).unwrap();
        let detectors = router.detectors();
        let kinds: Vec<&str> = detectors.iter().map(|(k, _)| k.as_str()).collect();
        assert!(kinds.contains(&"mock"));
        assert!(kinds.contains(&"classifier_ensemble"));
        assert!(kinds.contains(&"open_vocab"));
        assert_eq!(kinds.len(), 3);
    }

    #[test]
    fn router_picks_override_detector_for_camera() {
        let cfg = cfg_with_kind("mock");
        let cams = vec![cam(1, None), cam(2, Some("classifier_ensemble"))];
        let router = InferenceRouter::build(&cfg, &cams).unwrap();
        let d1 = router.detector_for_camera(&cams[0]);
        let d2 = router.detector_for_camera(&cams[1]);
        assert_eq!(d1.name(), "mock");
        // `classifier_ensemble` ships no model, so its layer degrades to
        // `unavailable` (see `detector_never_fabricates.rs`). That is
        // still the override's OWN layer: had the override failed to
        // build, the camera would fall through to the default and read
        // `mock`. Not feature-gated, so this holds with and without `ort`.
        assert_eq!(d2.name(), "unavailable");
    }

    /// M_PERF_CROWD Phase E3 — when a camera opts in to detector
    /// downscale, the router pre-builds a layer at the requested
    /// `(kind, low_w, low_h)` and `detector_for_camera_low_res`
    /// returns it. Cameras without the knobs get `None`.
    #[test]
    fn router_low_res_layer_for_camera_with_downscale_knobs() {
        let cfg = cfg_with_kind("mock");
        let mut c1 = cam(1, None);
        // Camera 1 opts in with default kind (mock) at 320x320.
        c1.behavior.detector_downscale_to_width = Some(320);
        c1.behavior.detector_downscale_to_height = Some(320);
        c1.behavior.detector_downscale_crowded_threshold = Some(15);
        c1.behavior.detector_downscale_sustained_secs = Some(60);
        let c2 = cam(2, None); // no opt-in
        let cams = vec![c1, c2];
        let router = InferenceRouter::build(&cfg, &cams).unwrap();
        assert!(
            router.detector_for_camera_low_res(&cams[0]).is_some(),
            "low-res layer should exist for camera 1"
        );
        assert!(
            router.detector_for_camera_low_res(&cams[1]).is_none(),
            "no low-res layer for camera without downscale knobs"
        );
        // The low-res layer's identity is distinct from the default
        // layer's identity (different input size).
        let high = router.detector_for_camera(&cams[0]);
        let low = router.detector_for_camera_low_res(&cams[0]).unwrap();
        assert!(!Arc::ptr_eq(&high, &low));
    }

    #[test]
    fn router_falls_back_to_default_for_unknown_override_kind() {
        let cfg = cfg_with_kind("mock");
        // "no_such_kind" still gets a layer (build_detector degrades to
        // an UnavailableDetector that reports zero detections and flags
        // engine health), but the contract here is that even an
        // explicitly-unknown override resolves to *some* detector and
        // the engine never panics on the hot path. Verify that with an
        // override the router didn't see at build time, the default kind
        // is what wins.
        let cams = vec![cam(1, Some("phantom_kind"))];
        let router = InferenceRouter::build(&cfg, &cams).unwrap();
        // Now spawn a camera that wasn't in the build set with an override
        // we never knew about → must still resolve to the default detector.
        let stray = cam(99, Some("never_seen"));
        let d = router.detector_for_camera(&stray);
        assert_eq!(d.name(), "mock");
    }

    /// `main_model` names the layer `detector_for_camera` runs: a built
    /// override's, the default for a camera without one, and the default for
    /// an override the router never built. Two built layers that differ only
    /// in input height are told apart; an unbuilt height runs on the default.
    #[test]
    fn main_model_names_the_layer_the_camera_really_runs_on() {
        let cfg = cfg_with_kind("mock");
        let sized = |id: i64, kind: &str, w: u32, h: u32| {
            let mut c = cam(id, Some(kind));
            if let Some(m) = c.detector.model_override.as_mut() {
                (m.input_width, m.input_height) = (w, h);
            }
            c
        };
        let built = sized(1, "classifier_ensemble", 1024, 288);
        let (tall, taller) = (sized(3, "mock", 512, 320), sized(4, "mock", 512, 384));
        let router =
            InferenceRouter::build(&cfg, &[built.clone(), tall.clone(), taller.clone()]).unwrap();
        let stray = sized(99, "never_seen", 1536, 288);
        let unbuilt_height = sized(5, "mock", 512, 448);
        assert_eq!(
            router.main_model(&built),
            ("classifier_ensemble".to_owned(), 1024, 288)
        );
        assert_eq!(
            router.main_model(&cam(2, None)),
            ("mock".to_owned(), 512, 288)
        );
        assert_eq!(router.main_model(&stray), ("mock".to_owned(), 512, 288));
        assert_eq!(router.detector_for_camera(&stray).name(), "mock");
        assert_eq!(router.main_model(&tall), ("mock".to_owned(), 512, 320));
        assert_eq!(router.main_model(&taller), ("mock".to_owned(), 512, 384));
        assert_eq!(
            router.main_model(&unbuilt_height),
            ("mock".to_owned(), 512, 288)
        );
    }

    #[test]
    fn router_default_pool_is_none_for_in_process_default() {
        let cfg = cfg_with_kind("mock");
        let router = InferenceRouter::build(&cfg, &[]).unwrap();
        assert!(router.default_pool().is_none());
    }

    #[test]
    fn router_builds_yoloe_visual_layer_with_visual_store() {
        // With ort off (CI default for `cargo test`), the yoloe_visual
        // arm falls back to MockDetector with a warn — but the router
        // MUST still register a layer keyed by the override kind so
        // `detector_for_camera` resolves it instead of bouncing to the
        // default. With ort on, the same arm builds the real detector
        // when pack_path is set; we don't exercise that here (needs
        // real ONNX) — the unit covers the routing shape only.
        use crate::visual_prompts::InMemoryVisualPromptStore;
        use std::sync::Arc;

        let cfg = cfg_with_kind("mock");
        let cams = vec![cam(1, None), cam(2, Some("yoloe_visual"))];
        let store: Arc<dyn crate::visual_prompts::VisualPromptStore> =
            Arc::new(InMemoryVisualPromptStore::new());
        let router =
            InferenceRouter::build_with_visual_store(&cfg, &cams, Some(store), Some(8)).unwrap();
        let kinds: Vec<String> = router.detectors().into_iter().map(|(k, _)| k).collect();
        assert!(kinds.contains(&"mock".to_string()));
        assert!(kinds.contains(&"yoloe_visual".to_string()));
    }

    /// M3.2 — a camera with `model_override.kind = "ensemble"` resolves
    /// to a real `EnsembleDetector` (`name() == "ensemble"`) that fans
    /// frames to its declared members. We don't run inference here —
    /// that's covered by ensemble unit tests — only the routing shape.
    #[test]
    fn router_builds_ensemble_layer_for_camera() {
        use url::Url;
        let cfg = cfg_with_kind("mock");
        let mut cam2 = cam(2, None);
        cam2.detector.model_override = Some(ModelConfig {
            kind: "ensemble".into(),
            members: vec![
                ModelConfig {
                    kind: "mock".into(),
                    ..Default::default()
                },
                ModelConfig {
                    kind: "mock".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
        let cams = vec![
            CameraConfig {
                id: 1,
                name: "default-cam".into(),
                ingest: nexus_config::CameraIngest {
                    url: Url::parse("virtual://test").unwrap(),
                    analysis_url: None,
                    enabled: true,
                    max_fps: 0,
                    codec: None,
                },
                detector: nexus_config::CameraDetector {
                    prompts: vec![],
                    visual_prompts: vec![],
                    model_override: None,
                },
                behavior: nexus_config::CameraBehavior {
                    parking_lot_mode: false,
                    anchor_ttl_secs: None,
                    ..Default::default()
                },
                onvif: Default::default(),
                talk_down: Default::default(),
                zones: vec![],
            },
            cam2.clone(),
        ];
        let router = InferenceRouter::build(&cfg, &cams).unwrap();
        let kinds: Vec<String> = router.detectors().into_iter().map(|(k, _)| k).collect();
        assert!(kinds.contains(&"ensemble".to_string()), "got {kinds:?}");
        let d = router.detector_for_camera(&cam2);
        assert_eq!(d.name(), "ensemble");
    }

    /// v0.1.19 — two cameras that share a kind but ask for different
    /// input sizes MUST get separate layers. Without per-size keying,
    /// the second camera would silently inherit the first one's size
    /// (and the first one to be processed would lock the size for
    /// every sibling). Verified via `layer_keys()`, which exposes
    /// the composite identity.
    #[test]
    fn router_dedups_by_kind_plus_input_size() {
        let cfg = cfg_with_kind("mock");
        let mut cam_640 = cam(1, None);
        cam_640.detector.model_override = Some(ModelConfig {
            kind: "mock".into(),
            input_width: 640,
            input_height: 640,
            ..Default::default()
        });
        let mut cam_960 = cam(2, None);
        cam_960.detector.model_override = Some(ModelConfig {
            kind: "mock".into(),
            input_width: 960,
            input_height: 960,
            ..Default::default()
        });
        let mut cam_1280 = cam(3, None);
        cam_1280.detector.model_override = Some(ModelConfig {
            kind: "mock".into(),
            input_width: 1280,
            input_height: 1280,
            ..Default::default()
        });
        // Duplicate of cam_960 to verify dedup still works at the new
        // composite-key level.
        let cam_960_dup = {
            let mut c = cam(4, None);
            c.detector.model_override = Some(ModelConfig {
                kind: "mock".into(),
                input_width: 960,
                input_height: 960,
                ..Default::default()
            });
            c
        };
        let cams = vec![cam_640.clone(), cam_960.clone(), cam_1280, cam_960_dup];
        let router = InferenceRouter::build(&cfg, &cams).unwrap();

        // Default cfg is 512×288 mock (the native-ladder default). The
        // three camera overrides (640, 960, 1280) are each their own
        // identity and none collides with the 512×288 default, while
        // cam_960_dup collides with cam_960 — so we see exactly four
        // distinct layers: mock@512x288 (default), mock@640x640,
        // mock@960x960, mock@1280x1280, with no duplicate 960 layer.
        let keys = router.layer_keys();
        assert!(keys.iter().any(|k| k == "mock@512x288"), "got {keys:?}");
        assert!(keys.iter().any(|k| k == "mock@640x640"), "got {keys:?}");
        assert!(keys.iter().any(|k| k == "mock@960x960"), "got {keys:?}");
        assert!(keys.iter().any(|k| k == "mock@1280x1280"), "got {keys:?}");
        // Exactly four distinct identities — no duplicate 960 layer.
        assert_eq!(keys.len(), 4, "got {keys:?}");
    }

    /// Issue #357 — the cloud's `normalize_detector_config` projection
    /// never sends `pack_path` in a per-camera `model_override`, so an
    /// override that only changes the shape must inherit the default's
    /// pack. Before the fix the whole `model` was replaced and every
    /// pack-based detector (`yolo`, `yoloe`, `yoloe_visual`) refused to
    /// load, leaving the camera on zero detections.
    #[test]
    fn derived_cfg_inherits_default_pack_path_for_shape_only_override() {
        let mut cfg = cfg_with_kind("yolo");
        cfg.model.pack_path = Some("/opt/nexus/current/share/models".into());
        let override_model = ModelConfig {
            kind: "yolo".into(),
            preset: "1536x864".into(),
            input_width: 1536,
            input_height: 864,
            ..Default::default()
        };
        assert_eq!(override_model.pack_path, None);

        let derived = derive_inference_cfg(&cfg, &override_model);

        assert_eq!(derived.model.pack_path, cfg.model.pack_path);
        assert_eq!(derived.model.preset, "1536x864");
        assert_eq!(derived.model.input_width, 1536);
        assert_eq!(derived.model.input_height, 864);
    }

    /// An override that names its own `pack_path` keeps it.
    #[test]
    fn derived_cfg_keeps_an_explicit_override_pack_path() {
        let mut cfg = cfg_with_kind("yolo");
        cfg.model.pack_path = Some("/default/pack".into());
        let override_model = ModelConfig {
            kind: "yolo".into(),
            pack_path: Some("/override/pack".into()),
            ..Default::default()
        };

        let derived = derive_inference_cfg(&cfg, &override_model);

        assert_eq!(
            derived.model.pack_path,
            Some(std::path::PathBuf::from("/override/pack"))
        );
    }

    /// A packless kind whose detector emits the mock body's one 0.92 box.
    /// Without `ort`, `open_vocab` is that body and also drops what is below
    /// its build threshold; with `ort`, a packless real kind degrades to
    /// `unavailable` and emits nothing, so only `mock` (no build threshold) can.
    #[cfg(not(feature = "ort"))]
    const EMITS: &str = "open_vocab";
    #[cfg(feature = "ort")]
    const EMITS: &str = "mock";

    fn override_cam(id: i64, threshold: f32, size: u32) -> CameraConfig {
        let mut c = cam(id, None);
        c.detector.model_override = Some(ModelConfig {
            kind: EMITS.into(),
            score_threshold: threshold,
            input_width: size,
            input_height: size,
            ..Default::default()
        });
        c
    }

    async fn detection_count(router: &InferenceRouter, cam: &CameraConfig) -> usize {
        let frame = nexus_types::Frame {
            camera_id: cam.id,
            frame_id: 1,
            captured_at: chrono::Utc::now(),
            captured_mono: std::time::Instant::now(),
            width: 64,
            height: 64,
            format: nexus_types::PixelFormat::Rgb24,
            data: Arc::new(vec![0u8; 64 * 64 * 3]),
            trace_id: "router-test".into(),
        };
        router
            .detector_for_camera(cam)
            .detect(&frame, &[])
            .await
            .unwrap()
            .len()
    }

    /// Two cameras share one `(kind, size)` layer but ask for different
    /// score thresholds. The mock body emits one 0.92 box, so the 0.95
    /// camera must see nothing and the 0.50 camera must see it, whichever
    /// camera the router met first.
    #[tokio::test]
    async fn shared_layer_applies_each_cameras_own_threshold_in_either_order() {
        let cfg = cfg_with_kind("mock");
        let strict = override_cam(1, 0.95, 640);
        let loose = override_cam(2, 0.50, 640);
        for cams in [
            vec![strict.clone(), loose.clone()],
            vec![loose.clone(), strict.clone()],
        ] {
            let router = InferenceRouter::build(&cfg, &cams).unwrap();
            assert_eq!(router.layer_keys().len(), 2, "one shared override layer");
            assert_eq!(detection_count(&router, &strict).await, 0);
            assert_eq!(detection_count(&router, &loose).await, 1);
            assert_eq!(
                router.score_thresholds_for_camera(&strict),
                Some((0.95, 0.95))
            );
            assert_eq!(
                router.score_thresholds_for_camera(&loose),
                Some((0.50, 0.50))
            );
        }
    }

    /// SPEC-227 — a small override the core cannot run shares the nano layer
    /// at its shape, so that layer is built at the lower of both cameras'
    /// thresholds whichever camera the router met first. `EMITS` is not the
    /// closed-vocabulary kind, so its `s` is refused and runs as nano.
    #[tokio::test]
    async fn a_refused_small_override_shares_the_nano_floor_in_either_order() {
        let cfg = cfg_with_kind("mock");
        let mut strict_small = override_cam(1, 0.95, 640);
        if let Some(m) = strict_small.detector.model_override.as_mut() {
            m.size = nexus_config::DetectorSize::S;
        }
        let loose = override_cam(2, 0.20, 640);
        for cams in [
            vec![strict_small.clone(), loose.clone()],
            vec![loose.clone(), strict_small.clone()],
        ] {
            let router = InferenceRouter::build(&cfg, &cams).unwrap();
            assert_eq!(router.layer_keys().len(), 2, "one shared nano layer");
            assert_eq!(detection_count(&router, &loose).await, 1);
            assert_eq!(detection_count(&router, &strict_small).await, 0);
            assert_eq!(
                router.score_thresholds_for_camera(&loose),
                Some((0.20, 0.20))
            );
        }
    }

    /// The other way round: the refused small override asks for less, so it
    /// lowers the shared nano floor and keeps what it asked for.
    #[tokio::test]
    async fn a_refused_small_override_lowers_the_nano_floor_in_either_order() {
        let cfg = cfg_with_kind("mock");
        let mut loose_small = override_cam(1, 0.20, 640);
        if let Some(m) = loose_small.detector.model_override.as_mut() {
            m.size = nexus_config::DetectorSize::S;
        }
        let strict = override_cam(2, 0.95, 640);
        for cams in [
            vec![loose_small.clone(), strict.clone()],
            vec![strict.clone(), loose_small.clone()],
        ] {
            let router = InferenceRouter::build(&cfg, &cams).unwrap();
            assert_eq!(detection_count(&router, &loose_small).await, 1);
            assert_eq!(detection_count(&router, &strict).await, 0);
            assert_eq!(
                router.score_thresholds_for_camera(&loose_small),
                Some((0.20, 0.20))
            );
        }
    }

    /// An override that resolves to the DEFAULT layer's identity still gets
    /// its own threshold, lower or higher than `inference.model`'s.
    #[tokio::test]
    async fn override_on_the_default_layer_keeps_its_own_threshold() {
        let mut cfg = cfg_with_kind(EMITS);
        cfg.model.score_threshold = 0.95;
        let plain = cam(1, None);
        let loose = override_cam(2, 0.50, 0);
        let mut loose = loose;
        if let Some(m) = loose.detector.model_override.as_mut() {
            m.input_width = cfg.model.input_width;
            m.input_height = cfg.model.input_height;
        }
        let cams = vec![plain.clone(), loose.clone()];
        let router = InferenceRouter::build(&cfg, &cams).unwrap();
        assert_eq!(router.layer_keys().len(), 1);
        assert_eq!(detection_count(&router, &plain).await, 0);
        assert_eq!(detection_count(&router, &loose).await, 1);
    }

    /// An ensemble's top-level threshold is ignored by its builder (members
    /// carry their own), so it must not be applied on top either, whether
    /// the ensemble is a camera's override or `inference.model` itself.
    #[tokio::test]
    async fn a_default_ensemble_is_not_filtered_by_the_top_level_threshold() {
        let mut cfg = cfg_with_kind("ensemble");
        cfg.model.score_threshold = 0.99;
        cfg.model.members = vec![ModelConfig {
            kind: "mock".into(),
            ..Default::default()
        }];
        let plain = cam(1, None);
        let router = InferenceRouter::build(&cfg, std::slice::from_ref(&plain)).unwrap();
        assert_eq!(router.score_thresholds_for_camera(&plain), None);
        assert_eq!(detection_count(&router, &plain).await, 1);
    }

    /// A threshold edited after boot is applied when it is at or above what
    /// the layer was built with, and reported as not effective when below:
    /// the layer already discarded those candidates.
    #[tokio::test]
    async fn threshold_edited_after_boot_reports_requested_and_effective() {
        let cfg = cfg_with_kind("mock");
        let boot = override_cam(1, 0.50, 640);
        let router = InferenceRouter::build(&cfg, std::slice::from_ref(&boot)).unwrap();

        let raised = override_cam(1, 0.95, 640);
        assert_eq!(
            router.score_thresholds_for_camera(&raised),
            Some((0.95, 0.95))
        );
        assert_eq!(detection_count(&router, &raised).await, 0);

        let lowered = override_cam(1, 0.20, 640);
        assert_eq!(
            router.score_thresholds_for_camera(&lowered),
            Some((0.20, 0.50))
        );
    }

    /// A camera whose ensemble override has no layer runs on the default
    /// layer, so it gets the default threshold even when another camera
    /// lowered that layer's floor.
    #[tokio::test]
    async fn an_ensemble_override_that_fell_back_gets_the_default_threshold() {
        let mut cfg = cfg_with_kind(EMITS);
        cfg.model.score_threshold = 0.95;
        let mut loose = override_cam(1, 0.50, cfg.model.input_width);
        if let Some(m) = loose.detector.model_override.as_mut() {
            m.input_height = cfg.model.input_height;
        }
        let router = InferenceRouter::build(&cfg, std::slice::from_ref(&loose)).unwrap();
        // Added after boot, so its override layer was never built.
        let mut fallen = cam(2, None);
        fallen.detector.model_override = Some(ModelConfig {
            kind: "ensemble".into(),
            score_threshold: 0.10,
            ..Default::default()
        });
        assert_eq!(
            router.score_thresholds_for_camera(&fallen),
            Some((0.95, 0.95))
        );
        assert_eq!(detection_count(&router, &fallen).await, 0);
        assert_eq!(detection_count(&router, &loose).await, 1);
    }

    /// The other way round: an override with no layer that falls back to a
    /// default ENSEMBLE is not filtered by its own threshold.
    #[tokio::test]
    async fn an_override_that_fell_back_to_a_default_ensemble_is_not_filtered() {
        let mut cfg = cfg_with_kind("ensemble");
        cfg.model.members = vec![ModelConfig {
            kind: "mock".into(),
            ..Default::default()
        }];
        let router = InferenceRouter::build(&cfg, &[]).unwrap();
        let fallen = override_cam(1, 0.99, 640);
        assert_eq!(router.score_thresholds_for_camera(&fallen), None);
        assert_eq!(detection_count(&router, &fallen).await, 1);
    }

    /// The low-res layer has its own floor. A post-boot edit below it is
    /// reported as not effective even when the main layer would allow it.
    #[test]
    fn effective_threshold_covers_the_low_res_layer_floor() {
        let cfg = cfg_with_kind("mock");
        let with_low_res = |threshold| {
            let mut c = override_cam(1, threshold, 640);
            c.behavior.detector_downscale_to_width = Some(320);
            c.behavior.detector_downscale_to_height = Some(320);
            c
        };
        let cams = [with_low_res(0.50), override_cam(2, 0.20, 640)];
        let router = InferenceRouter::build(&cfg, &cams).unwrap();
        assert!(router.detector_for_camera_low_res(&cams[0]).is_some());
        assert_eq!(
            router.score_thresholds_for_camera(&with_low_res(0.30)),
            Some((0.30, 0.50))
        );
    }

    /// `yolo` and its alias `yolo26n` build one model (one cached detector
    /// on Hailo), so a lower threshold under either name lowers both
    /// layers' floor.
    #[test]
    fn closed_vocab_aliases_share_one_threshold_floor() {
        let mut cfg = cfg_with_kind("yolo");
        cfg.model.score_threshold = 0.50;
        let mut alias = cam(1, None);
        alias.detector.model_override = Some(ModelConfig {
            kind: "yolo26n".into(),
            score_threshold: 0.20,
            input_width: cfg.model.input_width,
            input_height: cfg.model.input_height,
            ..Default::default()
        });
        let router = InferenceRouter::build(&cfg, std::slice::from_ref(&alias)).unwrap();
        let yolo = LayerKey::from_model(&cfg.model);
        assert_eq!(router.floors.get(&yolo), Some(&0.20));
        assert_eq!(
            router.score_thresholds_for_camera(&alias),
            Some((0.20, 0.20))
        );
        assert_eq!(
            router.score_thresholds_for_camera(&cam(2, None)),
            Some((0.50, 0.50))
        );
    }

    /// An ensemble member's threshold lowers the floor of the standalone
    /// layer for the same model (one cached detector on Hailo), and the
    /// member keeps its own threshold whatever the shared detector emits.
    #[tokio::test]
    async fn ensemble_members_lower_the_shared_floor_and_keep_their_own_threshold() {
        let mut cfg = cfg_with_kind(EMITS);
        cfg.model.score_threshold = 0.50;
        let member = |kind: &str, threshold| ModelConfig {
            kind: kind.into(),
            score_threshold: threshold,
            input_width: cfg.model.input_width,
            input_height: cfg.model.input_height,
            ..Default::default()
        };
        let mut ens = cam(1, None);
        ens.detector.model_override = Some(ModelConfig {
            kind: "ensemble".into(),
            members: vec![member(EMITS, 0.20), member("mock", 0.95)],
            ..Default::default()
        });
        let router = InferenceRouter::build(&cfg, std::slice::from_ref(&ens)).unwrap();
        assert_eq!(
            router.floors.get(&LayerKey::from_model(&cfg.model)),
            Some(&0.20)
        );
        assert_eq!(
            router.score_thresholds_for_camera(&cam(2, None)),
            Some((0.50, 0.50))
        );
        // Both members emit one 0.92 box: the 0.20 member's passes, the
        // 0.95 member's is filtered at its own threshold.
        assert_eq!(detection_count(&router, &ens).await, 1);
    }

    /// An ensemble member is built at the shared floor, not its own
    /// threshold, so a standalone camera on the same model asking for less
    /// is not capped by an ensemble that happened to be built first.
    #[test]
    fn ensemble_members_are_built_at_the_shared_floor() {
        let mut cfg = cfg_with_kind("ensemble");
        cfg.model.members = vec![ModelConfig {
            kind: "mock".into(),
            score_threshold: 0.50,
            ..Default::default()
        }];
        let asked = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let ctx = BuildContext {
            score_floor: Some(Arc::new({
                let asked = asked.clone();
                move |m: &ModelConfig| {
                    asked.lock().push(m.kind.clone());
                    0.20
                }
            })),
            ..Default::default()
        };
        build_with_context(&cfg, &ctx).unwrap();
        assert_eq!(*asked.lock(), vec!["mock".to_string()]);

        // The pool backend builds in this process too (thread workers and
        // the fail-soft fallback), so it asks as well.
        asked.lock().clear();
        cfg.backend = nexus_config::InferenceBackendKind::Pool;
        cfg.pool_worker_kind = nexus_config::PoolWorkerKind::Thread;
        cfg.workers = 1;
        build_with_context(&cfg, &ctx).unwrap();
        assert!(!asked.lock().is_empty());
    }

    /// Two members of one ensemble on the same model are built at the
    /// lower of their thresholds, with no router context (a process
    /// worker has none); a different model is left alone.
    #[test]
    fn sibling_ensemble_members_on_one_model_build_at_the_lower_threshold() {
        let m = |kind: &str, threshold| ModelConfig {
            kind: kind.into(),
            score_threshold: threshold,
            ..Default::default()
        };
        let members = [m("yolo", 0.50), m("yolo26n", 0.20), m("mock", 0.90)];
        let ctx = BuildContext::default();
        assert_eq!(
            crate::member_build_threshold(&members, &members[0], &ctx),
            0.20
        );
        assert_eq!(
            crate::member_build_threshold(&members, &members[2], &ctx),
            0.90
        );
    }

    /// SPEC-227 — a host on ONNX Runtime with `pack` as its model pack.
    fn yolo_host(pack: &std::path::Path, ep: &str) -> InferenceConfig {
        let mut cfg = cfg_with_kind("yolo");
        cfg.ep_priority = vec![ep.into(), "cpu".into()];
        cfg.model.pack_path = Some(pack.to_path_buf());
        cfg
    }

    fn small(width: u32, height: u32) -> ModelConfig {
        ModelConfig {
            kind: "yolo".into(),
            size: nexus_config::DetectorSize::S,
            input_width: width,
            input_height: height,
            preset: format!("{width}x{height}"),
            ..Default::default()
        }
    }

    #[cfg(not(feature = "ort"))]
    fn with_override(id: i64, model: ModelConfig) -> CameraConfig {
        let mut c = cam(id, None);
        c.detector.model_override = Some(model);
        c
    }

    /// The small model is refused, naming the file, until the pack holds it.
    #[test]
    fn small_size_needs_its_own_file_for_the_shape() {
        let pack = tempfile::tempdir().unwrap();
        let router = InferenceRouter::build(&yolo_host(pack.path(), "openvino"), &[]).unwrap();
        let why = router
            .refuse_unrunnable_size(&small(1024, 576))
            .unwrap_err();
        assert!(why.contains("yolo26s_1024x576.onnx"), "{why}");

        std::fs::write(pack.path().join("yolo26s_1024x576.onnx"), b"").unwrap();
        assert_eq!(router.refuse_unrunnable_size(&small(1024, 576)), Ok(()));
        let why = router.refuse_unrunnable_size(&small(512, 288)).unwrap_err();
        assert!(why.contains("yolo26s_512x288.onnx"), "{why}");
        assert_eq!(
            router.refuse_unrunnable_size(&ModelConfig::default()),
            Ok(())
        );
    }

    /// An NPU host runs small only where it passed (`npu_small`): refused
    /// with the reason, even when the ONNX file is present.
    #[test]
    fn small_size_is_refused_on_npu() {
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_512x288.onnx"), b"").unwrap();
        let router = InferenceRouter::build(&yolo_host(pack.path(), "NPU"), &[]).unwrap();
        let why = router.refuse_unrunnable_size(&small(512, 288)).unwrap_err();
        assert!(why.contains("npu"), "{why}");
        assert_eq!(
            router.refuse_unrunnable_size(&ModelConfig::default()),
            Ok(())
        );
    }

    /// SPEC-290 — a Hailo host needs the small Hailo file for the shape; the
    /// ONNX one does not count, or small would run on the CPU.
    #[test]
    fn small_size_on_hailo_needs_its_hailo_file() {
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_512x288.onnx"), b"").unwrap();
        let router = InferenceRouter::build(&yolo_host(pack.path(), " Hailo"), &[]).unwrap();
        let why = router.refuse_unrunnable_size(&small(512, 288)).unwrap_err();
        assert!(why.contains("yolo26s_512x288_hailo.hef"), "{why}");
        assert!(!router.can_run_small());

        std::fs::write(pack.path().join("yolo26s_512x288_hailo.hef"), b"").unwrap();
        assert_eq!(router.refuse_unrunnable_size(&small(512, 288)), Ok(()));
        assert!(router.can_run_small());
    }

    /// SPEC-290 — a Hailo chip holds one size: a camera asking for the other
    /// is refused both ways. Other hosts run both, and another kind has no size.
    #[test]
    fn a_camera_on_hailo_must_use_the_cores_size() {
        let pack = tempfile::tempdir().unwrap();
        for file in ["yolo26s_512x288_hailo.hef", "yolo26s_512x288.onnx"] {
            std::fs::write(pack.path().join(file), b"").unwrap();
        }
        let core = |ep: &str, size| {
            let mut host = yolo_host(pack.path(), ep);
            host.model.size = size;
            InferenceRouter::build(&host, &[]).unwrap()
        };
        let nano = ModelConfig::default();
        let world = ModelConfig {
            kind: "yolo_world".into(),
            ..Default::default()
        };

        let on_nano = core("hailo", DetectorSize::N);
        let why = on_nano.refuse_camera_size(&small(512, 288)).unwrap_err();
        assert!(why.contains("one size") && why.contains("`n`"), "{why}");
        assert_eq!(on_nano.refuse_camera_size(&nano), Ok(()));

        let on_small = core("hailo", DetectorSize::S);
        let why = on_small.refuse_camera_size(&nano).unwrap_err();
        assert!(why.contains("one size") && why.contains("`s`"), "{why}");
        assert_eq!(on_small.refuse_camera_size(&small(512, 288)), Ok(()));
        assert_eq!(on_small.refuse_camera_size(&world), Ok(()));
        // The core itself may still change size.
        assert_eq!(on_small.refuse_unrunnable_size(&nano), Ok(()));

        let openvino = core("openvino", DetectorSize::N);
        assert_eq!(openvino.refuse_camera_size(&small(512, 288)), Ok(()));
        assert_eq!(openvino.refuse_camera_size(&nano), Ok(()));
    }

    /// SPEC-290 — a saved override of the other size runs the core's size at
    /// its own shape, or the core's default where that has no file.
    // A `yolo` layer opens a real ONNX Runtime session under `ort`; without it, a mock.
    #[cfg(not(feature = "ort"))]
    #[test]
    fn a_hailo_core_boots_every_camera_on_its_own_size() {
        let pack = tempfile::tempdir().unwrap();
        for shape in ["512x288", "1024x576"] {
            std::fs::write(pack.path().join(format!("yolo26s_{shape}_hailo.hef")), b"").unwrap();
        }
        let nano = |w, h| ModelConfig {
            size: DetectorSize::N,
            ..small(w, h)
        };
        let mut low_res = with_override(4, nano(1024, 576));
        low_res.behavior.detector_downscale_to_width = Some(512);
        low_res.behavior.detector_downscale_to_height = Some(288);
        let cams = [
            with_override(1, nano(512, 288)),
            with_override(2, nano(1024, 576)),
            with_override(3, nano(1536, 864)),
            low_res,
        ];

        let mut host = yolo_host(pack.path(), "hailo");
        host.model.size = DetectorSize::S;
        let router = InferenceRouter::build(&host, &cams).unwrap();
        assert_eq!(router.layer_keys(), ["yolo:s@512x288", "yolo:s@1024x576"]);
        for (cam, width) in cams.iter().zip([512, 1024, 512, 1024]) {
            assert_eq!(router.main_size(cam), DetectorSize::S);
            assert_eq!(router.main_model(cam).1, width, "camera {}", cam.id);
        }
        assert!(router.detector_for_camera_low_res(&cams[3]).is_some());

        // The same way on a nano core, with the small file there.
        host.model.size = DetectorSize::N;
        let cams = [with_override(1, small(1024, 576))];
        let router = InferenceRouter::build(&host, &cams).unwrap();
        assert_eq!(router.layer_keys(), ["yolo@512x288", "yolo@1024x576"]);
        assert_eq!(router.main_size(&cams[0]), DetectorSize::N);
    }

    /// SPEC-290 — an ensemble's `yolo` member always builds as nano, a second
    /// size on a small Hailo core: refused on save, the core's default at boot.
    #[cfg(not(feature = "ort"))]
    #[test]
    fn a_small_hailo_core_refuses_an_ensemble_with_a_yolo_member() {
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_512x288_hailo.hef"), b"").unwrap();
        let ensemble = |kind: &str| ModelConfig {
            kind: "ensemble".into(),
            members: vec![ModelConfig {
                kind: kind.into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut host = yolo_host(pack.path(), "hailo");
        host.model.size = DetectorSize::S;
        let cams = [with_override(1, ensemble("closed_vocab"))];
        let router = InferenceRouter::build(&host, &cams).unwrap();
        assert_eq!(router.layer_keys(), ["yolo:s@512x288"]);
        let why = router.refuse_camera_size(&ensemble("yolo")).unwrap_err();
        assert!(why.contains("one size"), "{why}");
        assert_eq!(router.refuse_camera_size(&ensemble("mock")), Ok(()));

        host.model.size = DetectorSize::N;
        let router = InferenceRouter::build(&host, &[]).unwrap();
        assert_eq!(router.refuse_camera_size(&ensemble("yolo")), Ok(()));
    }

    /// SPEC-290 — another kind carries no size, so one saved with `s` runs its
    /// own layer on a small Hailo core, not the core's default.
    #[cfg(not(feature = "ort"))]
    #[test]
    fn another_kind_saved_with_a_size_keeps_its_own_layer_on_hailo() {
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_512x288_hailo.hef"), b"").unwrap();
        let mut host = yolo_host(pack.path(), "hailo");
        host.model.size = DetectorSize::S;
        let cam = with_override(
            1,
            ModelConfig {
                kind: "yolo_world".into(),
                ..small(512, 288)
            },
        );
        let router = InferenceRouter::build(&host, std::slice::from_ref(&cam)).unwrap();
        assert_eq!(router.main_model(&cam).0, "yolo_world");
    }

    /// SPEC-290 — when the chip could not open small, nano runs in its place
    /// and is the size reported. A worker process says so over its health
    /// message, after the layer is built.
    #[cfg(not(feature = "ort"))]
    #[test]
    fn a_replaced_small_detector_is_reported_as_nano() {
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_512x288_hailo.hef"), b"").unwrap();
        let mut host = yolo_host(pack.path(), "hailo");
        host.model.size = DetectorSize::S;
        let router = InferenceRouter::build(&host, &[]).unwrap();
        let camera = cam(1, None);
        let sizes = || (router.default_size(), router.main_size(&camera));
        assert_eq!(sizes(), (DetectorSize::S, DetectorSize::S));

        // What the worker builds from: the same config, over JSON.
        let sent = serde_json::to_string(&host).unwrap();
        let replaced = crate::health::replaced_by_nano(&serde_json::from_str(&sent).unwrap());
        let held = crate::health::register(replaced);
        assert_eq!(sizes(), (DetectorSize::N, DetectorSize::N));
        // Neither restarts the camera nor gets saved as the core's size.
        assert_eq!(router.layer_size(&camera), DetectorSize::S);
        assert_eq!(router.configured_size(), DetectorSize::S);
        drop(held);
        assert_eq!(sizes(), (DetectorSize::S, DetectorSize::S));
    }

    /// SPEC-290 — a camera moved onto the core's size asks that layer for its
    /// own threshold, so the shared layer is built low enough for it.
    #[cfg(not(feature = "ort"))]
    #[test]
    fn a_camera_moved_to_the_cores_size_keeps_its_threshold() {
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_512x288_hailo.hef"), b"").unwrap();
        let mut host = yolo_host(pack.path(), "hailo");
        host.model.size = DetectorSize::S;
        host.model.score_threshold = 0.5;
        // At the core's shape, and at one with no small file (so the default).
        for (w, h) in [(512, 288), (1536, 864)] {
            let cam = with_override(
                1,
                ModelConfig {
                    size: DetectorSize::N,
                    score_threshold: 0.25,
                    ..small(w, h)
                },
            );
            let router = InferenceRouter::build(&host, std::slice::from_ref(&cam)).unwrap();
            assert_eq!(
                router.score_thresholds_for_camera(&cam),
                Some((0.25, 0.25)),
                "{w}x{h}"
            );
        }
    }

    #[test]
    fn an_npu_is_found_by_name_or_through_ov_device() {
        let eps = |ep: &str| vec![ep.to_owned(), "cpu".to_owned()];
        assert!(reaches_npu(&eps("NPU"), None));
        assert!(reaches_npu(&eps("openvino"), Some("HETERO:npu,GPU")));
        assert!(!reaches_npu(&eps("openvino"), Some("GPU")));
        assert!(!reaches_npu(&eps("openvino"), None));
        assert!(
            !reaches_npu(&eps("gpu"), Some("NPU")),
            "`gpu` ignores OV_DEVICE"
        );
    }

    /// SPEC-289 — the heartbeat tag's answer: the size runs at the core's
    /// own default shape, whatever detector kind the core defaults to.
    #[test]
    fn can_run_small_needs_the_file_for_the_default_shape_and_a_cleared_backend() {
        let pack = tempfile::tempdir().unwrap();
        let can = |ep: &str, kind: &str| {
            let mut host = yolo_host(pack.path(), ep);
            host.model.kind = kind.into();
            (host.model.input_width, host.model.input_height) = (1024, 576);
            InferenceRouter::build(&host, &[]).unwrap().can_run_small()
        };
        std::fs::write(pack.path().join("yolo26s_512x288.onnx"), b"").unwrap();
        assert!(!can("openvino", "yolo"), "no file at the default shape");
        std::fs::write(pack.path().join("yolo26s_1024x576.onnx"), b"").unwrap();
        assert!(can("openvino", "yolo"));
        assert!(can("openvino", "mock"));
        assert!(!can("npu", "yolo"));
        assert!(!can("hailo", "yolo"));
    }

    /// `size` means a closed-vocabulary size: it is refused on another kind,
    /// and always refused on an ensemble member, nested ones included.
    #[test]
    fn small_size_is_refused_on_other_kinds_and_ensemble_members() {
        let pack = tempfile::tempdir().unwrap();
        let router = InferenceRouter::build(&yolo_host(pack.path(), "cpu"), &[]).unwrap();
        let mut world = small(512, 288);
        world.kind = "yolo_world".into();
        let why = router.refuse_unrunnable_size(&world).unwrap_err();
        assert!(why.contains("yolo_world"), "{why}");
        let ensemble = ModelConfig {
            kind: "ensemble".into(),
            members: vec![ModelConfig::default(), small(512, 288)],
            ..Default::default()
        };
        let why = router.refuse_unrunnable_size(&ensemble).unwrap_err();
        assert!(
            why.contains("ensemble member sizes are not supported"),
            "{why}"
        );
        // Refused even when the small file is present: the layer key does not
        // carry member sizes, so two cameras could share the wrong model.
        std::fs::write(pack.path().join("yolo26s_512x288.onnx"), b"").unwrap();
        let why = router.refuse_unrunnable_size(&ensemble).unwrap_err();
        assert!(
            why.contains("ensemble member sizes are not supported"),
            "{why}"
        );
        let default_members = ModelConfig {
            kind: "ensemble".into(),
            members: vec![ModelConfig::default(), ModelConfig::default()],
            ..Default::default()
        };
        assert_eq!(router.refuse_unrunnable_size(&default_members), Ok(()));
        let nested = ModelConfig {
            kind: "ensemble".into(),
            members: vec![ModelConfig::default(), ensemble],
            ..Default::default()
        };
        let why = router.refuse_unrunnable_size(&nested).unwrap_err();
        assert!(
            why.contains("ensemble member sizes are not supported"),
            "{why}"
        );
    }

    /// The same shape at two sizes is two layers.
    // A `yolo` layer opens a real ONNX Runtime session under `ort`; without it, a mock.
    #[cfg(not(feature = "ort"))]
    #[test]
    fn small_and_nano_at_one_shape_are_separate_layers() {
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_512x288.onnx"), b"").unwrap();
        let cams = [cam(1, None), with_override(2, small(512, 288))];
        let router = InferenceRouter::build(&yolo_host(pack.path(), "cpu"), &cams).unwrap();
        assert_eq!(router.layer_keys(), ["yolo@512x288", "yolo:s@512x288"]);
    }

    /// A saved small override whose file is gone by boot runs nano at its own
    /// shape, and a small default falls back to nano, rather than building a
    /// detector that reports nothing.
    // A `yolo` layer opens a real ONNX Runtime session under `ort`; without it, a mock.
    #[cfg(not(feature = "ort"))]
    #[test]
    fn small_without_its_file_at_boot_runs_the_nano_model() {
        let pack = tempfile::tempdir().unwrap();
        let mut host = yolo_host(pack.path(), "cpu");
        let cams = [
            with_override(1, small(512, 288)),
            with_override(2, small(1024, 576)),
        ];
        let router = InferenceRouter::build(&host, &cams).unwrap();
        assert_eq!(router.layer_keys(), ["yolo@512x288", "yolo@1024x576"]);
        assert_eq!(router.main_model(&cams[0]), ("yolo".into(), 512, 288));
        // Nano at the override's own shape, not the default's.
        assert_eq!(router.main_model(&cams[1]), ("yolo".into(), 1024, 576));

        host.model.size = nexus_config::DetectorSize::S;
        let router = InferenceRouter::build(&host, &[]).unwrap();
        assert_eq!(router.layer_keys(), ["yolo@512x288"]);
    }

    /// A small camera whose low-res shape has no small file keeps its
    /// adaptive downscale on the nano layer at that shape.
    // A `yolo` layer opens a real ONNX Runtime session under `ort`; without it, a mock.
    #[cfg(not(feature = "ort"))]
    #[test]
    fn small_low_res_without_its_file_uses_the_nano_layer_at_that_shape() {
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_1024x576.onnx"), b"").unwrap();
        let mut c = with_override(1, small(1024, 576));
        c.behavior.detector_downscale_to_width = Some(512);
        c.behavior.detector_downscale_to_height = Some(288);
        let router = InferenceRouter::build(&yolo_host(pack.path(), "cpu"), &[c.clone()]).unwrap();
        assert_eq!(router.main_size(&c), nexus_config::DetectorSize::S);
        assert!(router.detector_for_camera_low_res(&c).is_some());

        // A low-res shape no other camera uses gets its own nano layer.
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_1536x864.onnx"), b"").unwrap();
        let mut c = with_override(2, small(1536, 864));
        c.behavior.detector_downscale_to_width = Some(1024);
        c.behavior.detector_downscale_to_height = Some(576);
        let router = InferenceRouter::build(&yolo_host(pack.path(), "cpu"), &[c.clone()]).unwrap();
        assert_eq!(
            router.layer_keys(),
            ["yolo@512x288", "yolo@1024x576", "yolo:s@1536x864"]
        );
        assert!(router.detector_for_camera_low_res(&c).is_some());
    }
}
