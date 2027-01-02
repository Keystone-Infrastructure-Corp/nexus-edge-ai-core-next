//! Real ORT-backed YOLO detector.
//!
//! Mirrors the v1 `nexus-edge-ai-core` `YoloDetector` close enough that
//! the same models/yolo26n_<W>x<H>.onnx + same COCO→domain label table
//! produces equivalent detections — only the host language changes.
//!
//! Wiring (gated by the `ort` cargo feature):
//!
//!   * Construct: `YoloOrtDetector::open(model_path, input_w, input_h, threshold)?`
//!     loads the ONNX file with `Session::builder().commit_from_file(...)`.
//!     The session is held behind a `parking_lot::Mutex` because
//!     `ort::Session::run` takes `&mut self`. One detector instance per
//!     pool slot keeps lock contention to zero.
//!
//!   * Preprocess: plain bilinear resize of the input frame (currently
//!     RGB24 only) to (input_w × input_h), normalize 0..1, NCHW. v1 uses
//!     `cv::dnn::blobFromImage` which is the same path — no letterbox.
//!     Box coordinates therefore scale by the simple
//!     `(image_dim / input_dim)` factor.
//!
//!   * Postprocess: the output column count names the YOLO26 layout:
//!     - 6 cols  → end2end `output0`: `[x1, y1, x2, y2, score, class_id]`
//!     - 84 cols → pre-TopK `/model.23/Transpose_output_0`:
//!       `[x1, y1, x2, y2, c0..c79]` (post-sigmoid); the graph's
//!       two-stage top-300 selection tail runs on the CPU here (SPEC-118)
//!
//!     Any other count is an error. Neither layout needs NMS.
//!
//!   * Filtering: confidence threshold + COCO→domain label mapping. Every
//!     class id we don't have a domain label for is dropped (v1 does the
//!     same — `mapCocoToDomainLabel` returns "" for unknown ids).

#![cfg(feature = "ort")]
#![allow(unsafe_code)]

use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use ndarray::{s, Array2, Array4};
use nexus_config::{DetectorSize, InferenceConfig};
use nexus_types::{BBox, Detection, Frame};
use ort::value::TensorRef;
use parking_lot::Mutex;
use tracing::{debug, info, warn};

use crate::detectors::{Detector, InferenceError};
use crate::router::{closed_vocab_hef, lists_backend};
use crate::session_tuning::{self, OrtSession, SessionTuning};

/// Real ORT-backed YOLO detector.
pub struct YoloOrtDetector {
    session: Mutex<OrtSession>,
    input_w: u32,
    input_h: u32,
    score_threshold: f32,
    /// Cached for diagnostics; not used at inference time.
    _model_path: PathBuf,
}

impl YoloOrtDetector {
    /// Build from a resolved [`InferenceConfig`]. Picks the ONNX artifact
    /// inside `model.pack_path` by matching the configured
    /// `(input_width, input_height)` against the native-16:9 ladder
    /// files the engine ships:
    ///
    ///   * 512×288   → `yolo26n_512x288.onnx`
    ///   * 1024×576  → `yolo26n_1024x576.onnx`
    ///   * 1536×864  → `yolo26n_1536x864.onnx`
    ///
    /// Any other shape hard-fails unless the dev escape hatch
    /// `NEXUS_ALLOW_MODEL_SIZE_FALLBACK=1` is set (then it falls back to
    /// whichever ladder file exists). Returns `ModelLoad` if none of the
    /// candidates exist — we never silently fall back to mock under prod
    /// config.
    ///
    /// Note: static-shape ONNX is mandatory for the Intel NPU plugin
    /// (which otherwise silently routes every op to CPU, observed on
    /// k13 Lunar Lake under v0.1.18). Dynamic-shape fallback is the
    /// dev escape hatch, not a prod path.
    pub fn from_config(cfg: &InferenceConfig) -> Result<Self, InferenceError> {
        let pack = cfg.model.pack_path.as_ref().ok_or_else(|| {
            InferenceError::ModelLoad(
                "yolo detector needs inference.model.pack_path; \
                 point it at the directory holding the yolo26n_<W>x<H>.onnx files"
                    .into(),
            )
        })?;
        let path = resolve_yolo26_path(
            pack,
            cfg.model.size,
            cfg.model.input_width,
            cfg.model.input_height,
        )?;
        Self::open(
            &path,
            cfg.model.input_width,
            cfg.model.input_height,
            cfg.model.score_threshold,
            &cfg.ep_priority,
            SessionTuning::new(
                cfg.ort_intra_threads,
                cfg.ort_allow_spinning,
                cfg.ort_session_count(),
            ),
        )
    }

    /// Open a session against the given ONNX file. `ep_priority` is
    /// the operator-supplied EP list from `[inference]` in nexus.toml
    /// — see [`crate::execution_providers::selected_for_priority`]
    /// for how it gets translated to ORT dispatchers. Pass `&[]` for
    /// CPU-only (the default fallback path). `tuning` controls the
    /// session's thread pools — see [`crate::session_tuning`].
    pub fn open(
        model_path: &Path,
        input_w: u32,
        input_h: u32,
        score_threshold: f32,
        ep_priority: &[String],
        tuning: SessionTuning,
    ) -> Result<Self, InferenceError> {
        let built = session_tuning::build_session(model_path, ep_priority, &tuning)
            .map_err(InferenceError::ModelLoad)?;
        // ORT 2.0 silently skips an EP that fails to attach at runtime
        // (no .so / no device). `ep_registered` is the list we *asked*
        // the session builder to register; the actual runtime EP per
        // node isn't surfaced through the ort 2.0 Session API — if a
        // silent fallback is suspected, set `RUST_LOG=ort=debug`.
        info!(
            model = %model_path.display(),
            input_w, input_h, score_threshold,
            ep_requested = ?ep_priority,
            ep_registered = ?built.ep_names,
            intra_threads = built.intra_threads,
            "yolo ORT detector ready"
        );
        Ok(Self {
            session: Mutex::new(built.session),
            input_w,
            input_h,
            score_threshold,
            _model_path: model_path.to_path_buf(),
        })
    }
}

/// Pick the right `yolo26n_<W>x<H>.onnx` inside `pack` for the requested
/// input shape. **Strict by default**: only the exact-shape file matches.
///
/// Strategy:
///   1. Try the exact-shape file (`yolo26n_<W>x<H>.onnx`). This is the
///      only path that hits in production — the release tarball stages
///      every native-16:9 ladder rung (512x288 … 1536x864) from
///      `models/`, so every shipped default and every per-camera UI
///      override is satisfiable.
///   2. **Dev escape hatch only.** Cross-shape fallback (use 512x288
///      when 1024x576 was asked for, etc.) is gated behind
///      `NEXUS_ALLOW_MODEL_SIZE_FALLBACK=1`. The reason: when an
///      operator configures a camera at 1024x576 on Lunar Lake but
///      only the 512x288 file is staged, silently degrading either
///      (a) ships a lower-accuracy model the operator did NOT pick, or
///      (b) routes the model through a mismatched-shape pathway which
///      the Intel NPU plugin silently shunts to CPU (observed on Lunar
///      Lake k13 under v0.1.18–v0.1.20). Both are worse failure modes
///      than refusing to start with a clear error pointing at the
///      missing file.
///   3. With the escape hatch on, try every ladder rung in
///      512x288 / 1024x576 / 1536x864 order.
///
/// Returns `ModelLoad` if no candidate matches (or only an out-of-size
/// candidate exists with the escape hatch off). The selected path is
/// logged at INFO so operators can see exactly which ONNX served any
/// given camera identity.
///
/// SPEC-227: `size` picks the stem (`yolo26n_` or `yolo26s_`); fallback stays
/// within that size.
fn resolve_yolo26_path(
    pack: &Path,
    size: nexus_config::DetectorSize,
    input_w: u32,
    input_h: u32,
) -> Result<PathBuf, InferenceError> {
    let stem = size.yolo_stem();
    // Native 16:9 shapes — the shipped exports are 1×3×H×W on the
    // exact-16:9 ∩ stride-32 ladder. Pick the shape-matched file.
    let primary = pack.join(crate::router::closed_vocab_onnx(size, input_w, input_h));
    if primary.exists() {
        info!(
            requested_w = input_w,
            requested_h = input_h,
            chosen = %primary.display(),
            "yolo: picked shape-matched ONNX"
        );
        return Ok(primary);
    }

    // From here down: only reachable when the operator's pack is
    // missing the shape they asked for. That is a misconfiguration. Hard
    // fail unless the dev escape hatch is set.
    if !size_fallback_allowed() {
        let listing = list_pack_yolo26_files(pack, stem);
        return Err(InferenceError::ModelLoad(format!(
            "yolo: pack {pack} is missing the shape-matched ONNX \
             `{stem}_{input_w}x{input_h}.onnx`. Available in pack: [{listing}]. \
             Fix: regenerate the missing file with \
             `python tools/models/gen_yolo26n.py --size {size} --all-static` and \
             re-stage the model pack. For a dev escape hatch (NOT for \
             production — Intel NPU plugin silently CPU-falls-back on \
             dynamic shapes), set `NEXUS_ALLOW_MODEL_SIZE_FALLBACK=1`.",
            pack = pack.display(),
            input_w = input_w,
            input_h = input_h,
            listing = listing,
            size = match size {
                nexus_config::DetectorSize::N => "n",
                nexus_config::DetectorSize::S => "s",
            },
        )));
    }

    // Dev mode only. Try every ship-shape file.
    for (w, h) in [(512u32, 288u32), (1024, 576), (1536, 864)] {
        let candidate = pack.join(crate::router::closed_vocab_onnx(size, w, h));
        if candidate.exists() {
            warn!(
                requested_w = input_w,
                requested_h = input_h,
                fallback = %candidate.display(),
                "yolo: NEXUS_ALLOW_MODEL_SIZE_FALLBACK=1 — requested \
                 shape has no matching ONNX in pack; falling back to \
                 nearest available. This silently CPU-falls-back on \
                 Intel NPU — do not use in production."
            );
            return Ok(candidate);
        }
    }

    let listing = list_pack_yolo26_files(pack, stem);
    Err(InferenceError::ModelLoad(format!(
        "no {stem}_*.onnx in pack {}; expected {stem}_{input_w}x{input_h}.onnx \
         (or one of {stem}_{{512x288,1024x576,1536x864}}.onnx). Available: [{}]",
        pack.display(),
        listing
    )))
}

/// `true` iff the operator has explicitly enabled cross-size /
/// dynamic-shape fallback for development. Production must leave this
/// unset so a misconfigured pack fails the engine at boot rather than
/// silently degrading to CPU.
fn size_fallback_allowed() -> bool {
    matches!(
        std::env::var("NEXUS_ALLOW_MODEL_SIZE_FALLBACK").as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE") | Ok("yes")
    )
}

/// Enumerate the `<stem>_*.onnx` files actually present in a pack.
/// Used to make resolver error messages diagnose themselves —
/// operators can see at a glance what they DID stage when the engine
/// refuses to boot for a missing size.
fn list_pack_yolo26_files(pack: &Path, stem: &str) -> String {
    let mut found: Vec<String> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(pack) {
        for ent in entries.flatten() {
            if let Some(name) = ent.file_name().to_str() {
                if name.starts_with(stem) && name.ends_with(".onnx") {
                    found.push(name.to_string());
                }
            }
        }
    }
    found.sort();
    if found.is_empty() {
        "<none>".to_string()
    } else {
        found.join(", ")
    }
}

#[async_trait]
impl Detector for YoloOrtDetector {
    async fn detect(
        &self,
        frame: &Frame,
        _prompts: &[String],
    ) -> Result<Vec<Detection>, InferenceError> {
        // Take owned copies of everything we need across the runtime hop.
        let input_w = self.input_w;
        let input_h = self.input_h;
        let frame_w = frame.width;
        let frame_h = frame.height;
        let score_threshold = self.score_threshold;

        let rgb = frame_rgb(frame)?;

        // ort sessions are !Sync and `run` takes &mut self, so do the
        // work on a blocking thread and acquire the mutex there.
        let session_for_blocking: &Mutex<OrtSession> = &self.session;
        // SAFETY-equivalent: we hand the reference into a blocking task via
        // `tokio::task::block_in_place`, which keeps us on the same thread
        // (no Send required) — this is the cheapest way to call &mut from
        // async without restructuring the Detector trait.
        tokio::task::block_in_place(|| {
            let mut sess = session_for_blocking.lock();
            run_yolo(
                &mut sess,
                &rgb,
                frame_w,
                frame_h,
                input_w,
                input_h,
                score_threshold,
            )
        })
    }

    fn name(&self) -> &'static str {
        "yolo_ort"
    }
}

fn run_yolo(
    session: &mut OrtSession,
    rgb: &[u8],
    frame_w: u32,
    frame_h: u32,
    input_w: u32,
    input_h: u32,
    score_threshold: f32,
) -> Result<Vec<Detection>, InferenceError> {
    // Preprocess: bilinear resize → NCHW float32 / 255.0.
    let nchw = preprocess_nchw(rgb, frame_w, frame_h, input_w, input_h)?;
    let input = TensorRef::from_array_view(nchw.view())
        .map_err(|e| InferenceError::Failed(format!("tensor wrap: {e}")))?;

    let outputs = session
        .run(ort::inputs![input])
        .map_err(|e| InferenceError::Failed(format!("session run: {e}")))?;

    // First output only — yolo26n exports a single det tensor.
    let (_name, value) = outputs
        .iter()
        .next()
        .ok_or_else(|| InferenceError::Failed("no outputs".into()))?;
    let view = value
        .try_extract_array::<f32>()
        .map_err(|e| InferenceError::Failed(format!("extract array: {e}")))?;

    let shape: Vec<usize> = view.shape().to_vec();
    // Orient to [num_anchors, features] regardless of export
    // orientation (shape-dynamic — see `orient_pred_rows`).
    let pred: Array2<f32> = crate::detectors::orient_pred_rows(view).ok_or_else(|| {
        InferenceError::Failed(format!(
            "unexpected output shape {:?} (want 2-D or 3-D)",
            shape
        ))
    })?;

    decode_pred(&pred, frame_w, frame_h, input_w, input_h, score_threshold)
}

/// Turn the oriented `[rows, cols]` output into frame-pixel detections.
/// The column count names the YOLO26 layout: 6 is the end2end `output0`
/// (`x1,y1,x2,y2,score,class`), 84 the pre-TopK tensor whose selection
/// tail [`yolo26_select`] runs here on the CPU.
fn decode_pred(
    pred: &Array2<f32>,
    frame_w: u32,
    frame_h: u32,
    input_w: u32,
    input_h: u32,
    score_threshold: f32,
) -> Result<Vec<Detection>, InferenceError> {
    let (rows, cols) = pred.dim();
    let selected;
    let pred = match cols {
        6 => pred,
        84 => {
            selected = yolo26_select(pred);
            &selected
        }
        _ => {
            return Err(InferenceError::Failed(format!(
                "unexpected yolo output columns {cols} (want 6 or 84)"
            )))
        }
    };

    let x_scale = frame_w as f32 / input_w as f32;
    let y_scale = frame_h as f32 / input_h as f32;

    let mut out: Vec<Detection> = Vec::with_capacity(16);
    for row in pred.rows() {
        // [x1, y1, x2, y2, score, class_id] in input-image space.
        let score = row[4];
        // A NaN score (corrupt accelerator output) is dropped too.
        if score.is_nan() || score < score_threshold {
            continue;
        }
        let label = match map_coco_to_domain_label(row[5] as i32) {
            Some(l) => l,
            None => continue,
        };

        let bbox = BBox {
            x1: (row[0] * x_scale).max(0.0),
            y1: (row[1] * y_scale).max(0.0),
            x2: (row[2] * x_scale).min(frame_w as f32),
            y2: (row[3] * y_scale).min(frame_h as f32),
        };
        if bbox.width() <= 0.0 || bbox.height() <= 0.0 {
            continue;
        }

        out.push(Detection {
            label: label.into(),
            confidence: score.clamp(0.0, 1.0),
            bbox,
            attributes: Default::default(),
        });
    }

    debug!(out = out.len(), rows, cols, "yolo postprocess done");
    Ok(out)
}

/// The YOLO26 end2end selection tail, on the CPU (SPEC-118). From the
/// pre-TopK `[anchors, 4 + 80]` tensor (`x1,y1,x2,y2`, then post-sigmoid
/// class scores) build the `[k, 6]` rows the graph's `output0` holds,
/// highest score first: keep the top `MAX_DET` anchors by best class
/// score, then the top `MAX_DET` (anchor, class) pairs among them. Stable
/// sorts keep the lower index first on ties, as ONNX TopK does.
fn yolo26_select(pred: &Array2<f32>) -> Array2<f32> {
    const MAX_DET: usize = 300;
    let scores = pred.slice(s![.., 4..]);
    let nc = scores.ncols();

    let best: Vec<f32> = scores
        .rows()
        .into_iter()
        .map(|r| r.fold(f32::NEG_INFINITY, |m, &v| m.max(v)))
        .collect();
    // shortcut: full stable sorts (27k anchors at 1536x864); switch to a
    // partial select if operator step 3 shows the CPU cost matters.
    let mut anchors: Vec<usize> = (0..pred.nrows()).collect();
    anchors.sort_by(|&a, &b| best[b].total_cmp(&best[a]));
    anchors.truncate(MAX_DET);

    let mut pairs: Vec<(usize, usize)> = anchors
        .iter()
        .flat_map(|&a| (0..nc).map(move |c| (a, c)))
        .collect();
    // NaN ranks last, so corrupt output cannot take a slot from a real score
    // (stage 1 already ignores NaN: `f32::max` skips it).
    let key = |a: usize, c: usize| {
        let v = scores[[a, c]];
        if v.is_nan() {
            f32::NEG_INFINITY
        } else {
            v
        }
    };
    pairs.sort_by(|&(a1, c1), &(a2, c2)| key(a2, c2).total_cmp(&key(a1, c1)));
    pairs.truncate(MAX_DET);

    let mut out = Array2::<f32>::zeros((pairs.len(), 6));
    for (mut row, &(a, c)) in out.rows_mut().into_iter().zip(&pairs) {
        row.slice_mut(s![..4]).assign(&pred.slice(s![a, ..4]));
        row[4] = scores[[a, c]];
        row[5] = c as f32;
    }
    out
}

/// Bilinear resize RGB → NCHW float32 / 255.0. Shared by every ORT
/// detector and the image encoder. Hot path: the per-column source
/// offsets and weights are computed once per call, and the tensor is
/// written through its contiguous slice rather than by 4-D indexing.
/// Output is bit-identical to the original per-pixel form (same f32
/// expressions in the same order; see the reference test).
pub(crate) fn preprocess_nchw(
    rgb: &[u8],
    src_w: u32,
    src_h: u32,
    dst_w: u32,
    dst_h: u32,
) -> Result<Array4<f32>, InferenceError> {
    if rgb.len() != (src_w as usize) * (src_h as usize) * 3 {
        return Err(InferenceError::Failed(format!(
            "rgb buffer wrong size: got {} expected {}",
            rgb.len(),
            (src_w as usize) * (src_h as usize) * 3
        )));
    }

    let (dw, dh) = (dst_w as usize, dst_h as usize);
    let mut tensor = Array4::<f32>::zeros((1, 3, dh, dw));
    let inv_255 = 1.0f32 / 255.0;
    let sx = src_w as f32 / dst_w as f32;
    let sy = src_h as f32 / dst_h as f32;
    let stride = src_w as usize * 3;

    // Sample center-pixel: src_x = (x + 0.5) * sx - 0.5. Byte offsets of
    // the left/right source pixels plus the right-hand weight, per column.
    let cols: Vec<(usize, usize, f32)> = (0..dw)
        .map(|x| {
            let src_xf = ((x as f32) + 0.5) * sx - 0.5;
            let x0 = src_xf.floor().clamp(0.0, (src_w - 1) as f32) as usize;
            let x1 = (x0 + 1).min(src_w as usize - 1);
            let dx = (src_xf - x0 as f32).clamp(0.0, 1.0);
            (x0 * 3, x1 * 3, dx)
        })
        .collect();

    let plane = dw * dh;
    #[expect(
        clippy::expect_used,
        reason = "`tensor` was allocated just above as a standard-layout Array4, which is contiguous"
    )]
    let out = tensor
        .as_slice_mut()
        .expect("freshly allocated Array4 is contiguous");
    let (r_plane, gb) = out.split_at_mut(plane);
    let (g_plane, b_plane) = gb.split_at_mut(plane);

    for y in 0..dh {
        let src_yf = ((y as f32) + 0.5) * sy - 0.5;
        let y0 = src_yf.floor().clamp(0.0, (src_h - 1) as f32) as usize;
        let y1 = (y0 + 1).min(src_h as usize - 1);
        let dy = (src_yf - y0 as f32).clamp(0.0, 1.0);
        let row0 = &rgb[y0 * stride..(y0 + 1) * stride];
        let row1 = &rgb[y1 * stride..(y1 + 1) * stride];

        let span = y * dw..(y + 1) * dw;
        let r_row = &mut r_plane[span.clone()];
        let g_row = &mut g_plane[span.clone()];
        let b_row = &mut b_plane[span];
        let dst = r_row.iter_mut().zip(g_row).zip(b_row);
        for (&(o0, o1, dx), ((r, g), b)) in cols.iter().zip(dst) {
            let sample = |c: usize| {
                let v00 = row0[o0 + c] as f32;
                let v01 = row0[o1 + c] as f32;
                let v10 = row1[o0 + c] as f32;
                let v11 = row1[o1 + c] as f32;
                let v0 = v00 * (1.0 - dx) + v01 * dx;
                let v1 = v10 * (1.0 - dx) + v11 * dx;
                let v = v0 * (1.0 - dy) + v1 * dy;
                v * inv_255
            };
            *r = sample(0);
            *g = sample(1);
            *b = sample(2);
        }
    }

    Ok(tensor)
}

/// The frame's pixels as RGB ([`Frame::rgb24`]), with an unsupported
/// format mapped to [`InferenceError::UnsupportedFormat`] for every
/// detector. RGB24 (the supervisor frame contract, so the branch every
/// inferred frame takes) is borrowed straight from the frame's `Arc`
/// buffer; only BGR24 pays for a converted copy. Nothing downstream needs
/// ownership: `block_in_place` keeps the work on this thread, so the
/// borrow outlives it.
pub(crate) fn frame_rgb(frame: &Frame) -> Result<Cow<'_, [u8]>, InferenceError> {
    frame.rgb24().map_err(InferenceError::UnsupportedFormat)
}

/// COCO class id → Tier 1 domain label. Mirrors the table in
/// nexus-edge-ai-core/src/inference/pipeline_utils.cpp::mapCocoToDomainLabel.
/// Keep in sync with `models/labels.taxonomy.json` (and the v1 table); if
/// you change one, change both.
pub(crate) fn map_coco_to_domain_label(class_id: i32) -> Option<&'static str> {
    Some(match class_id {
        0 => "person",
        1 => "vehicle.bicycle",
        2 => "vehicle.car",
        3 => "vehicle.motorcycle",
        5 => "vehicle.bus",
        7 => "vehicle.truck",
        14 => "animal.bird",
        15 => "animal.cat",
        16 => "animal.dog",
        24 => "carried.backpack",
        26 => "carried.handbag",
        28 => "carried.suitcase",
        _ => return None,
    })
}

/// Holds an `Arc<dyn Detector>` so the `build` path can swap freely
/// between mock and real ORT impls without a typed cast at the call site.
///
/// M_HAILO_EP: if `inference.ep_priority` puts `"hailo"` first AND a
/// HEF for the size and shape (`yolo26n_<W>x<H>_hailo.hef`) exists in the model
/// pack, we dispatch to the Hailo-8 backed detector instead of the ORT
/// one. This keeps a single `kind = "yolo"` config entry working for
/// both x86_64 + Intel/AMD GPU boxes (ONNX) and Hailo-8 M.2 boxes (HEF)
/// — the operator just changes `ep_priority` in their tier toml.
pub fn build_detector_for_yolo(cfg: &InferenceConfig) -> Result<Arc<dyn Detector>, InferenceError> {
    #[cfg(feature = "ep-hailo")]
    {
        if let Some(hef) = resolve_hailo_hef(cfg) {
            info!(
                model = %hef.display(),
                ep_priority = ?cfg.ep_priority,
                "yolo dispatch: using Hailo-8 backend"
            );
            // If Hailo open fails, fall through to ORT/CPU chain instead of
            // using mock. This allows `ep_priority = ["hailo", "rocm", "cpu"]`
            // to degrade gracefully: try Hailo, then ROCm, then CPU.
            match crate::hailo_yolo::build_detector_for_hailo_yolo(cfg, &hef) {
                Ok(detector) => return Ok(detector),
                Err(e) => {
                    warn!("hailo backend failed: {e}, falling through to ORT chain");
                    // Continue to ORT path below
                }
            }
        }
    }
    // SPEC-290 — small never runs on a Hailo host's CPU: nano takes its place,
    // on the chip when that opens, and `/health` says so.
    if cfg.model.size != DetectorSize::N && lists_backend(&cfg.ep_priority, "hailo") {
        let mut nano = cfg.clone();
        nano.model.size = DetectorSize::N;
        let file = closed_vocab_hef(
            cfg.model.size,
            cfg.model.input_width,
            cfg.model.input_height,
        );
        return Ok(crate::health::substitute_detector(
            cfg,
            build_detector_for_yolo(&nano)?,
            format!("`{file}` did not open on the Hailo chip; running detector size `n` instead"),
        ));
    }
    match YoloOrtDetector::from_config(cfg) {
        Ok(d) => Ok(Arc::new(d)),
        Err(e) => Ok(crate::health::degraded_detector_for_config(cfg, e)),
    }
}

/// Look for the HEF of the configured size and shape next to the ONNX pack.
/// Returns `Some(path)` only when the operator opted in via
/// `ep_priority` AND a usable HEF exists on disk; otherwise falls
/// through to ONNX.
///
/// Resolution: `yolo26n_<W>x<H>_hailo.hef` (`yolo26s_…` for small) — exact match against
/// `(cfg.model.input_width, cfg.model.input_height)`, so a camera
/// configured at 1024×576 dispatches to that HEF and one at 512×288 to
/// its HEF on the same host. No cross-shape or legacy-square fallback:
/// a missing shape falls through to ONNX rather than silently running a
/// wrong-shape HEF.
///
/// Why the priority + file check: a host that ships the HEF in its
/// model pack but doesn't have a Hailo chip would otherwise silently
/// get the Hailo path and fail to open it. Requiring `ep_priority` to
/// mention "hailo" keeps the dispatcher under operator control.
#[cfg(feature = "ep-hailo")]
fn resolve_hailo_hef(cfg: &InferenceConfig) -> Option<PathBuf> {
    if !lists_backend(&cfg.ep_priority, "hailo") {
        return None;
    }
    let m = &cfg.model;
    let hef = (m.pack_path.as_ref()?).join(closed_vocab_hef(m.size, m.input_width, m.input_height));
    hef.exists().then_some(hef)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_types::PixelFormat;
    use std::fs;
    use tempfile::TempDir;

    /// SPEC-290 — small is never opened on a Hailo host's CPU: with its HEF
    /// unusable, nano is built in its place and health names the file.
    #[test]
    fn small_on_a_hailo_host_gives_way_to_nano_not_to_the_cpu() {
        let pack = TempDir::new().unwrap();
        fs::write(pack.path().join("yolo26s_512x288_hailo.hef"), b"not one").unwrap();
        let cfg = InferenceConfig {
            ep_priority: vec!["hailo".into(), "cpu".into()],
            model: nexus_config::ModelConfig {
                size: DetectorSize::S,
                input_width: 512,
                input_height: 288,
                pack_path: Some(pack.path().to_path_buf()),
                ..Default::default()
            },
            ..Default::default()
        };
        let _detector = build_detector_for_yolo(&cfg).unwrap();
        let mine: Vec<String> = crate::health::degradations()
            .into_iter()
            .map(|d| d.reason)
            .collect();
        assert!(
            mine.iter().any(|r| r.contains("yolo26s_512x288_hailo.hef")),
            "{mine:?}"
        );
        // Nano's own file is missing here, which shows nano was the one tried.
        assert!(
            mine.iter().any(|r| r.contains("yolo26n_512x288.onnx")),
            "{mine:?}"
        );
    }

    #[test]
    fn preprocess_basic_shape() {
        // 4x4 red image -> 2x2 NCHW
        let rgb: Vec<u8> = (0..(4 * 4)).flat_map(|_| [255u8, 0, 0]).collect();
        let t = preprocess_nchw(&rgb, 4, 4, 2, 2).unwrap();
        assert_eq!(t.shape(), &[1, 3, 2, 2]);
        // Channel 0 (R) should be ~1.0 everywhere.
        for y in 0..2 {
            for x in 0..2 {
                assert!((t[[0, 0, y, x]] - 1.0).abs() < 1e-3);
                assert!(t[[0, 1, y, x]].abs() < 1e-3);
                assert!(t[[0, 2, y, x]].abs() < 1e-3);
            }
        }
    }

    /// The per-pixel implementation every detector carried a copy of
    /// before they were collapsed onto [`preprocess_nchw`]. Kept verbatim
    /// as the reference the rewrite must match bit for bit.
    fn reference_preprocess_nchw(
        rgb: &[u8],
        src_w: u32,
        src_h: u32,
        dst_w: u32,
        dst_h: u32,
    ) -> Array4<f32> {
        let mut tensor = Array4::<f32>::zeros((1, 3, dst_h as usize, dst_w as usize));
        let inv_255 = 1.0f32 / 255.0;
        let sx = src_w as f32 / dst_w as f32;
        let sy = src_h as f32 / dst_h as f32;
        for y in 0..dst_h as usize {
            let src_yf = ((y as f32) + 0.5) * sy - 0.5;
            let y0 = src_yf.floor().clamp(0.0, (src_h - 1) as f32) as usize;
            let y1 = (y0 + 1).min(src_h as usize - 1);
            let dy = (src_yf - y0 as f32).clamp(0.0, 1.0);
            for x in 0..dst_w as usize {
                let src_xf = ((x as f32) + 0.5) * sx - 0.5;
                let x0 = src_xf.floor().clamp(0.0, (src_w - 1) as f32) as usize;
                let x1 = (x0 + 1).min(src_w as usize - 1);
                let dx = (src_xf - x0 as f32).clamp(0.0, 1.0);
                let stride = src_w as usize * 3;
                let i00 = y0 * stride + x0 * 3;
                let i01 = y0 * stride + x1 * 3;
                let i10 = y1 * stride + x0 * 3;
                let i11 = y1 * stride + x1 * 3;
                for c in 0..3 {
                    let v00 = rgb[i00 + c] as f32;
                    let v01 = rgb[i01 + c] as f32;
                    let v10 = rgb[i10 + c] as f32;
                    let v11 = rgb[i11 + c] as f32;
                    let v0 = v00 * (1.0 - dx) + v01 * dx;
                    let v1 = v10 * (1.0 - dx) + v11 * dx;
                    let v = v0 * (1.0 - dy) + v1 * dy;
                    tensor[[0, c, y, x]] = v * inv_255;
                }
            }
        }
        tensor
    }

    /// Deterministic, non-uniform pixels so every bilinear weight matters.
    fn noise_rgb(w: u32, h: u32) -> Vec<u8> {
        let mut s: u32 = 0x9e37_79b9 ^ (w.wrapping_mul(31) + h);
        (0..(w as usize * h as usize * 3))
            .map(|_| {
                s = s.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (s >> 24) as u8
            })
            .collect()
    }

    #[test]
    fn preprocess_is_bit_identical_to_the_per_pixel_reference() {
        // (src_w, src_h, dst_w, dst_h): the supervisor ladder into the
        // square and native model inputs, identity, upscale, non-integer
        // ratios, aspect-changing stretches, and degenerate 1-px edges.
        let cases = [
            (512, 288, 640, 640),
            (1024, 576, 640, 640),
            (1536, 864, 640, 640),
            (1024, 576, 1024, 576),
            (640, 640, 640, 640),
            (960, 540, 512, 288),
            (4, 4, 2, 2),
            (3, 5, 7, 11),
            (7, 3, 640, 352),
            (1, 1, 5, 3),
            (1, 9, 4, 4),
            (9, 1, 4, 4),
            (13, 17, 1, 1),
        ];
        for (sw, sh, dw, dh) in cases {
            let rgb = noise_rgb(sw, sh);
            let want = reference_preprocess_nchw(&rgb, sw, sh, dw, dh);
            let got = preprocess_nchw(&rgb, sw, sh, dw, dh).unwrap();
            assert_eq!(got.shape(), want.shape(), "{sw}x{sh}->{dw}x{dh}");
            let mismatch = got
                .iter()
                .zip(want.iter())
                .position(|(a, b)| a.to_bits() != b.to_bits());
            assert_eq!(mismatch, None, "{sw}x{sh}->{dw}x{dh} differs");
        }
    }

    /// Timing harness (no criterion in this workspace). Run with:
    /// `cargo test --release -p nexus-inference --features ort,ep-cpu --lib
    ///  bench_preprocess_nchw -- --ignored --nocapture`
    #[test]
    #[ignore = "timing harness, not a correctness gate"]
    fn bench_preprocess_nchw() {
        // Open-vocab / encoder models take 640x640; the closed-vocab
        // yolo26n model is exported per ladder rung, so src == dst there.
        let cases = [
            (512u32, 288u32, 640u32, 640u32),
            (1024, 576, 640, 640),
            (1536, 864, 640, 640),
            (1024, 576, 1024, 576),
            (1536, 864, 1536, 864),
        ];
        for (sw, sh, dw, dh) in cases {
            let rgb = noise_rgb(sw, sh);
            let mut samples: Vec<f64> = (0..60)
                .map(|_| {
                    let t = std::time::Instant::now();
                    let out = preprocess_nchw(&rgb, sw, sh, dw, dh).unwrap();
                    std::hint::black_box(&out);
                    t.elapsed().as_secs_f64() * 1e3
                })
                .collect();
            samples.sort_by(f64::total_cmp);
            println!(
                "preprocess_nchw {sw}x{sh}->{dw}x{dh}: median {:.3} ms, p10 {:.3} ms",
                samples[samples.len() / 2],
                samples[samples.len() / 10]
            );
        }
    }

    fn frame_of(format: PixelFormat, data: Vec<u8>) -> Frame {
        Frame {
            camera_id: 1,
            frame_id: 1,
            captured_at: chrono::Utc::now(),
            captured_mono: std::time::Instant::now(),
            width: 2,
            height: 1,
            format,
            data: Arc::new(data),
            trace_id: "yolo-test".into(),
        }
    }

    #[test]
    fn frame_rgb_maps_an_unsupported_format_to_inference_error() {
        // The conversion itself is tested on `Frame::rgb24`; this pins
        // the error every detector returns for a format it cannot read.
        let frame = frame_of(PixelFormat::Nv12, vec![0; 3]);
        assert!(matches!(
            frame_rgb(&frame),
            Err(InferenceError::UnsupportedFormat(PixelFormat::Nv12))
        ));
    }

    /// Decode `pred` for a 1024x576 frame through a 512x288 input (scale 2).
    fn decode(pred: Array2<f32>) -> Vec<Detection> {
        decode_pred(&pred, 1024, 576, 512, 288, 0.25).unwrap()
    }

    /// One anchor of a synthetic tensor: index, `x1,y1,x2,y2`, `(class, score)` pairs.
    type Anchor<'a> = (usize, [f32; 4], &'a [(usize, f32)]);

    /// A synthetic YOLO26 pre-TopK tensor `[anchors, 4 + 80]`.
    fn raw(anchors: usize, set: &[Anchor]) -> Array2<f32> {
        let mut pred = Array2::<f32>::zeros((anchors, 84));
        for (a, bbox, scores) in set {
            for (i, v) in bbox.iter().enumerate() {
                pred[[*a, i]] = *v;
            }
            for (c, s) in *scores {
                pred[[*a, 4 + c]] = *s;
            }
        }
        pred
    }

    #[test]
    fn raw_yolo26_box_is_x1y1x2y2_in_input_pixels() {
        let pred = raw(500, &[(7, [100.0, 50.0, 200.0, 150.0], &[(0, 0.9)])]);
        let dets = decode(pred);
        assert_eq!(dets.len(), 1);
        assert_eq!(dets[0].label, "person");
        assert_eq!(dets[0].confidence, 0.9);
        assert_eq!(
            dets[0].bbox,
            BBox {
                x1: 200.0,
                y1: 100.0,
                x2: 400.0,
                y2: 300.0
            }
        );
    }

    #[test]
    fn raw_yolo26_keeps_exactly_300_highest_first() {
        let boxes: Vec<[f32; 4]> = (0..400)
            .map(|i| [i as f32, 0.0, i as f32 + 10.0, 10.0])
            .collect();
        let scores: Vec<[(usize, f32); 1]> =
            (0..400).map(|i| [(0, 0.3 + i as f32 * 0.001)]).collect();
        let set: Vec<Anchor> = (0..400).map(|i| (i, boxes[i], &scores[i][..])).collect();
        let dets = decode(raw(400, &set));
        assert_eq!(dets.len(), 300);
        // Anchor 399 scores highest, and its box comes with it.
        assert_eq!(dets[0].bbox.x1, 798.0);
        assert!(dets.windows(2).all(|w| w[0].confidence > w[1].confidence));
        // The 100 lowest anchors (0..100) are the ones dropped.
        assert_eq!(dets[299].bbox.x1, 200.0);
    }

    #[test]
    fn raw_yolo26_keeps_two_classes_on_one_anchor() {
        let pred = raw(500, &[(3, [10.0, 10.0, 60.0, 60.0], &[(0, 0.9), (2, 0.6)])]);
        let dets = decode(pred);
        let got: Vec<(&str, f32)> = dets
            .iter()
            .map(|d| (d.label.as_str(), d.confidence))
            .collect();
        assert_eq!(got, [("person", 0.9), ("vehicle.car", 0.6)]);
        assert_eq!(dets[0].bbox, dets[1].bbox);
    }

    #[test]
    fn raw_yolo26_below_threshold_frame_is_empty() {
        let pred = raw(500, &[(0, [10.0, 10.0, 60.0, 60.0], &[(0, 0.1)])]);
        assert!(decode(pred).is_empty());
    }

    #[test]
    fn unknown_output_layout_is_an_error_not_an_empty_frame() {
        let pred = Array2::<f32>::zeros((10, 85));
        assert!(decode_pred(&pred, 1024, 576, 512, 288, 0.25).is_err());
    }

    #[test]
    fn raw_yolo26_nan_score_is_dropped() {
        let pred = raw(
            500,
            &[(5, [10.0, 10.0, 60.0, 60.0], &[(0, f32::NAN), (2, 0.1)])],
        );
        assert!(decode(pred).is_empty());
    }

    #[test]
    fn raw_yolo26_nan_pair_does_not_take_a_top_300_slot() {
        // Anchor 0 holds a NaN and a 0.9; anchors 1..=300 hold a 0.5, so
        // 300 valid pairs survive stage 1 and must all be kept.
        let nan_anchor = [(0, f32::NAN), (2, 0.9)];
        let score = [(0, 0.5)];
        let mut set: Vec<Anchor> = vec![(0, [0.0, 0.0, 10.0, 10.0], &nan_anchor[..])];
        set.extend((1..=300).map(|i| (i, [0.0, 0.0, 10.0, 10.0], &score[..])));
        assert_eq!(decode(raw(301, &set)).len(), 300);
    }

    #[test]
    fn raw_yolo26_ties_keep_the_lower_anchor_first() {
        let boxes: Vec<[f32; 4]> = (0..301)
            .map(|i| [i as f32, 0.0, i as f32 + 10.0, 10.0])
            .collect();
        let score = [(0, 0.5)];
        let set: Vec<Anchor> = (0..301).map(|i| (i, boxes[i], &score[..])).collect();
        let dets = decode(raw(301, &set));
        // Anchor 300 is the one dropped; the rest keep anchor order.
        assert_eq!(dets.len(), 300);
        assert_eq!(dets[0].bbox.x1, 0.0);
        assert_eq!(dets[299].bbox.x1, 598.0);
    }

    #[test]
    fn end2end_output0_decodes_scaled_boxes_and_drops_unmapped_or_low_rows() {
        let pred = ndarray::arr2(&[
            [10.0, 20.0, 110.0, 220.0, 0.9, 0.0],
            [0.0, 0.0, 50.0, 50.0, 0.1, 0.0],  // below threshold
            [0.0, 0.0, 50.0, 50.0, 0.8, 99.0], // no domain label
            [500.0, 280.0, 600.0, 300.0, 0.5, 2.0],
        ]);
        let dets = decode(pred);
        assert_eq!(dets.len(), 2);
        assert_eq!(dets[0].label, "person");
        assert_eq!(
            dets[0].bbox,
            BBox {
                x1: 20.0,
                y1: 40.0,
                x2: 220.0,
                y2: 440.0
            }
        );
        assert_eq!(dets[1].label, "vehicle.car");
        // Clamped to the 1024x576 frame.
        assert_eq!(
            dets[1].bbox,
            BBox {
                x1: 1000.0,
                y1: 560.0,
                x2: 1024.0,
                y2: 576.0
            }
        );
    }

    #[test]
    fn coco_table_known_ids() {
        assert_eq!(map_coco_to_domain_label(0), Some("person"));
        assert_eq!(map_coco_to_domain_label(2), Some("vehicle.car"));
        assert_eq!(map_coco_to_domain_label(99), None);
    }

    /// Guard the env var so tests don't leak `NEXUS_ALLOW_MODEL_SIZE_FALLBACK`
    /// into each other when run by `cargo test` (which interleaves tests
    /// on the same process). Stores the prior value and restores it on
    /// Drop. Tests using the guard MUST acquire `ENV_LOCK` first.
    struct EnvVarGuard {
        key: &'static str,
        prior: Option<String>,
    }
    impl EnvVarGuard {
        fn set(key: &'static str, val: &str) -> Self {
            let prior = std::env::var(key).ok();
            // SAFETY: Single-threaded under ENV_LOCK; env mutation is
            // benign at process scope.
            unsafe {
                std::env::set_var(key, val);
            }
            Self { key, prior }
        }
        fn unset(key: &'static str) -> Self {
            let prior = std::env::var(key).ok();
            unsafe {
                std::env::remove_var(key);
            }
            Self { key, prior }
        }
    }
    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            unsafe {
                match &self.prior {
                    Some(v) => std::env::set_var(self.key, v),
                    None => std::env::remove_var(self.key),
                }
            }
        }
    }

    // Single global lock around tests that touch the
    // NEXUS_ALLOW_MODEL_SIZE_FALLBACK env var. Avoids cross-test
    // pollution since cargo test runs in one process by default.
    static ENV_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

    fn touch(dir: &Path, name: &str) {
        fs::write(dir.join(name), b"fake-onnx").unwrap();
    }

    #[test]
    fn resolver_picks_exact_shape_match() {
        let _g = ENV_LOCK.lock();
        let _strict = EnvVarGuard::unset("NEXUS_ALLOW_MODEL_SIZE_FALLBACK");
        let tmp = TempDir::new().unwrap();
        let pack = tmp.path();
        touch(pack, "yolo26n_512x288.onnx");
        touch(pack, "yolo26n_1024x576.onnx");
        touch(pack, "yolo26n_1536x864.onnx");

        let p = resolve_yolo26_path(pack, nexus_config::DetectorSize::N, 1024, 576).unwrap();
        assert_eq!(p, pack.join("yolo26n_1024x576.onnx"));
    }

    #[test]
    fn resolver_strict_refuses_cross_shape_fallback() {
        let _g = ENV_LOCK.lock();
        let _strict = EnvVarGuard::unset("NEXUS_ALLOW_MODEL_SIZE_FALLBACK");
        let tmp = TempDir::new().unwrap();
        let pack = tmp.path();
        // Pack only has 512x288 but operator asks for 1024x576.
        touch(pack, "yolo26n_512x288.onnx");

        let err = resolve_yolo26_path(pack, nexus_config::DetectorSize::N, 1024, 576).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("yolo26n_1024x576.onnx"),
            "error should name the missing file: {msg}"
        );
        assert!(
            msg.contains("yolo26n_512x288.onnx"),
            "error should list what IS staged so operators can self-diagnose: {msg}"
        );
        assert!(
            msg.contains("NEXUS_ALLOW_MODEL_SIZE_FALLBACK"),
            "error should mention the dev escape hatch: {msg}"
        );
    }

    #[test]
    fn resolver_dev_escape_hatch_allows_cross_shape_fallback() {
        let _g = ENV_LOCK.lock();
        let _on = EnvVarGuard::set("NEXUS_ALLOW_MODEL_SIZE_FALLBACK", "1");
        let tmp = TempDir::new().unwrap();
        let pack = tmp.path();
        touch(pack, "yolo26n_512x288.onnx");

        // With escape hatch on, asking for 1024x576 falls back to the
        // nearest available ladder rung (512x288).
        let p = resolve_yolo26_path(pack, nexus_config::DetectorSize::N, 1024, 576).unwrap();
        assert_eq!(p, pack.join("yolo26n_512x288.onnx"));
    }

    #[test]
    fn resolver_hard_fails_on_empty_pack_even_with_escape_hatch() {
        let _g = ENV_LOCK.lock();
        let _on = EnvVarGuard::set("NEXUS_ALLOW_MODEL_SIZE_FALLBACK", "1");
        let tmp = TempDir::new().unwrap();
        let pack = tmp.path();
        // No files staged at all.
        let err = resolve_yolo26_path(pack, nexus_config::DetectorSize::N, 512, 288).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("no yolo26n_*.onnx in pack"), "{msg}");
    }

    /// SPEC-227 — the small size loads its own file and never the nano one.
    #[test]
    fn resolver_picks_the_small_file_for_size_s() {
        let _g = ENV_LOCK.lock();
        let _on = EnvVarGuard::set("NEXUS_ALLOW_MODEL_SIZE_FALLBACK", "1");
        let tmp = TempDir::new().unwrap();
        let pack = tmp.path();
        touch(pack, "yolo26n_512x288.onnx");
        let err = resolve_yolo26_path(pack, nexus_config::DetectorSize::S, 512, 288).unwrap_err();
        assert!(format!("{err}").contains("yolo26s_512x288.onnx"), "{err}");

        touch(pack, "yolo26s_512x288.onnx");
        let p = resolve_yolo26_path(pack, nexus_config::DetectorSize::S, 512, 288).unwrap();
        assert_eq!(p, pack.join("yolo26s_512x288.onnx"));
    }
}
