//! ORT-backed appearance embedding extractor: DINOv2-S, or any model with
//! the same contract (one ImageNet-normalised NCHW input, one embedding
//! per image), such as OSNet-AIN x1.0.
//!
//! Compiled only with `--features ort`. The session is opened once
//! at construction time and reused across calls behind a
//! [`parking_lot::Mutex`] — ORT sessions are not `Sync` so the
//! mutex is mandatory, but ORT also blocks the OS thread on
//! `session.run()` so we wrap the call in
//! [`tokio::task::block_in_place`] to keep the runtime healthy.
//!
//! **No model file ships with this crate.** The ONNX comes from the
//! engine's model pack or an operator path. [`DinoV2Extractor::open`]
//! returns [`ExtractorError::ModelLoad`] when the file is missing or when
//! the model does not have the input size and dimension it was told.

// Same opt-in as `nexus_inference::yoloe` — `ort::inputs!` expands
// to unsafe blocks. Nothing in this module touches `unsafe` directly.
#![allow(unsafe_code)]

use std::path::{Path, PathBuf};
use std::sync::mpsc::{sync_channel, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use ndarray::Array4;
use nexus_inference::session_tuning::{self, OrtSession, SessionTuning};
use nexus_types::{BBox, Frame};
use ort::value::TensorRef;
use parking_lot::Mutex;
use tracing::{debug, info};

use crate::{
    apply_imagenet_normalize, crop_and_resize, frame_to_rgb_borrowed_or_owned, l2_normalise_mut,
    Embedding, Extractor, ExtractorError,
};

/// Appearance-embedding extractor. Named for its first model, DINOv2-S;
/// the input size and dimension come from [`DinoV2Extractor::open`].
///
/// Input shape: `[1, 3, input_h, input_w]` float32 (ImageNet mean/std
/// normalised). Output shape: `[1, dim]` float32, `[1, 384]` (CLS token)
/// for DINOv2-S. The output is L2-normalised in postprocessing so callers
/// can use plain dot product as cosine similarity.
pub struct DinoV2Extractor {
    session: Mutex<OrtSession>,
    model_id: String,
    input_w: u32,
    input_h: u32,
    expected_dim: usize,
    _model_path: PathBuf,
}

impl DinoV2Extractor {
    /// Open an ORT session and run one blank image through it, so a model
    /// that does not match `input_w`, `input_h` and `expected_dim` is
    /// refused here with [`ExtractorError::ModelLoad`]. That run is given
    /// [`session_tuning::ACCELERATED_BUILD_TIMEOUT`], like the session
    /// build, so a hung accelerator cannot stop the engine's boot.
    ///
    /// * `model_path` — path to the ONNX, normally
    ///   `models/dinov2_s_224.onnx` resolved from the engine config.
    /// * `model_id` — wire id of the model (carried into every
    ///   [`Embedding::model_id`]), e.g. `"dinov2-s-v1"`.
    /// * `input_w`, `input_h` — input size in pixels, 224x224 for
    ///   DINOv2-S.
    /// * `expected_dim` — embedding length, 384 for DINOv2-S.
    /// * `ep_priority` — execution-provider priority list, same
    ///   semantics as the nexus-inference detectors. Pass `&[]` for
    ///   CPU-only.
    /// * `tuning` — ORT thread-pool policy. DINOv2-S is a ViT, so on
    ///   the CPU EP it is *far* more thread-hungry than the CNN
    ///   detector; getting this wrong is what pegs a box. Callers
    ///   should count the detector's sessions too — see
    ///   `nexus_config::InferenceConfig::ort_session_count`.
    pub fn open(
        model_path: &Path,
        model_id: impl Into<String>,
        input_w: u32,
        input_h: u32,
        expected_dim: usize,
        ep_priority: &[String],
        tuning: SessionTuning,
    ) -> Result<Self, ExtractorError> {
        let mut built = session_tuning::build_session(model_path, ep_priority, &tuning)
            .map_err(ExtractorError::ModelLoad)?;
        let blank = Array4::<f32>::zeros((1, 3, input_h as usize, input_w as usize));
        let (built, ran) = run_within(session_tuning::ACCELERATED_BUILD_TIMEOUT, move || {
            let ran = run_dinov2(&mut built.session, &blank, expected_dim);
            (built, ran)
        })
        .map_err(|why| ExtractorError::ModelLoad(format!("{}: {why}", model_path.display())))?;
        ran.map_err(|e| {
            ExtractorError::ModelLoad(format!(
                "{} does not take {input_w}x{input_h} input and return {expected_dim} values: {e}",
                model_path.display()
            ))
        })?;
        let model_id = model_id.into();
        info!(
            model = %model_path.display(),
            model_id = %model_id,
            input_w,
            input_h,
            dim = expected_dim,
            ep_requested = ?ep_priority,
            ep_registered = ?built.ep_names,
            intra_threads = built.intra_threads,
            "reid ORT extractor ready"
        );
        Ok(Self {
            session: Mutex::new(built.session),
            model_id,
            input_w,
            input_h,
            expected_dim,
            _model_path: model_path.to_path_buf(),
        })
    }
}

/// Run `f` on its own thread and give up after `timeout`. The thread is
/// abandoned, not cancelled: a provider stuck in an FFI call cannot be
/// interrupted.
fn run_within<T: Send + 'static>(
    timeout: Duration,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let (tx, rx) = sync_channel(1);
    std::thread::Builder::new()
        .name("reid-first-run".to_owned())
        .spawn(move || {
            let _ = tx.send(f());
        })
        .map_err(|e| format!("could not start the first inference: {e}"))?;
    rx.recv_timeout(timeout).map_err(|e| match e {
        RecvTimeoutError::Timeout => format!(
            "the first inference did not finish within {}s",
            timeout.as_secs()
        ),
        RecvTimeoutError::Disconnected => "the first inference panicked".to_owned(),
    })
}

#[async_trait]
impl Extractor for DinoV2Extractor {
    fn model_id(&self) -> &str {
        &self.model_id
    }

    fn dim(&self) -> usize {
        self.expected_dim
    }

    async fn extract(&self, frame: &Frame, bbox: &BBox) -> Result<Embedding, ExtractorError> {
        let rgb = frame_to_rgb_borrowed_or_owned(frame)?;
        let crop = crop_and_resize(
            rgb.as_slice(),
            frame.width,
            frame.height,
            bbox,
            self.input_w,
            self.input_h,
        )?;
        let mut nchw_flat = vec![0f32; 3 * (self.input_w as usize) * (self.input_h as usize)];
        apply_imagenet_normalize(&crop, self.input_w, self.input_h, &mut nchw_flat);
        let nchw = Array4::<f32>::from_shape_vec(
            (1, 3, self.input_h as usize, self.input_w as usize),
            nchw_flat,
        )
        .map_err(|e| ExtractorError::InferenceFailed(format!("shape into ndarray: {e}")))?;

        let model_id = self.model_id.clone();
        let expected_dim = self.expected_dim;
        let session_for_blocking: &Mutex<OrtSession> = &self.session;
        let result = tokio::task::block_in_place(|| -> Result<Vec<f32>, ExtractorError> {
            let mut sess = session_for_blocking.lock();
            run_dinov2(&mut sess, &nchw, expected_dim)
        })?;

        debug!(model_id = %model_id, dim = result.len(), "reid embedding emitted");
        let mut vec = result;
        l2_normalise_mut(&mut vec);
        Ok(Embedding {
            model_id,
            dim: vec.len(),
            vec,
        })
    }

    /// M_PERF_CROWD B4 — multi-crop extraction. Coalesces the input
    /// crops into one `(B, 3, H, W)` tensor and embeds them under
    /// a single session-lock acquisition. The shipped DINOv2-S ONNX
    /// pins its batch axis to a static `1`, so [`run_dinov2_batch`]
    /// decomposes that tensor into `B` sequential single-image ORT
    /// runs internally rather than one `B > 1` call (which the model
    /// rejects with `Got invalid dimensions for input: pixel_values`).
    ///
    /// Per-item preprocessing errors (unsupported pixel format,
    /// invalid bbox, frame buffer size mismatch) do NOT poison the
    /// rest of the batch — they're reported in the slot
    /// corresponding to the failing input and the surviving items
    /// proceed to the batched ORT call. A whole-batch ORT
    /// failure (session-run error) is propagated to every survivor
    /// slot (preprocess-failed slots keep their original error).
    async fn extract_batch(
        &self,
        items: &[(Arc<Frame>, BBox)],
    ) -> Vec<Result<Embedding, ExtractorError>> {
        if items.is_empty() {
            return Vec::new();
        }
        // Phase 1 — per-item preprocess. We keep `Vec<f32>` for
        // successes and the original error for failures so the
        // result order matches `items` exactly.
        let per_item_floats: usize = 3 * (self.input_w as usize) * (self.input_h as usize);
        let mut prep: Vec<Result<Vec<f32>, ExtractorError>> = Vec::with_capacity(items.len());
        for (frame, bbox) in items {
            let r = (|| -> Result<Vec<f32>, ExtractorError> {
                let rgb = frame_to_rgb_borrowed_or_owned(frame)?;
                let crop = crop_and_resize(
                    rgb.as_slice(),
                    frame.width,
                    frame.height,
                    bbox,
                    self.input_w,
                    self.input_h,
                )?;
                let mut nchw_flat = vec![0f32; per_item_floats];
                apply_imagenet_normalize(&crop, self.input_w, self.input_h, &mut nchw_flat);
                Ok(nchw_flat)
            })();
            prep.push(r);
        }

        // Phase 2 — gather survivors into a single (B, 3, H, W)
        // tensor. `survivor_idx[k]` = original item index of the
        // k-th batched input.
        let mut survivor_idx: Vec<usize> = Vec::with_capacity(prep.len());
        let mut survivor_data: Vec<f32> = Vec::with_capacity(prep.len() * per_item_floats);
        for (i, slot) in prep.iter().enumerate() {
            if let Ok(v) = slot {
                survivor_idx.push(i);
                survivor_data.extend_from_slice(v);
            }
        }

        // Short-circuit: no preprocess survivors — just map prep
        // errors out (no ORT call needed).
        if survivor_idx.is_empty() {
            return prep
                .into_iter()
                .map(|p| match p {
                    Err(e) => Err(e),
                    Ok(_) => unreachable!("survivor_idx empty implies all prep errored"),
                })
                .collect();
        }

        // Phase 3 — batched ORT call (decomposed to per-image runs
        // inside run_dinov2_batch; see its docs).
        let batch = survivor_idx.len();
        let nchw = match Array4::<f32>::from_shape_vec(
            (batch, 3, self.input_h as usize, self.input_w as usize),
            survivor_data,
        ) {
            Ok(a) => a,
            Err(e) => {
                let msg = format!("shape into ndarray (batched): {e}");
                return splice_batch_error(prep, &survivor_idx, &msg);
            }
        };
        let model_id = self.model_id.clone();
        let expected_dim = self.expected_dim;
        let session_for_blocking: &Mutex<OrtSession> = &self.session;
        let batched_result =
            tokio::task::block_in_place(|| -> Result<Vec<Vec<f32>>, ExtractorError> {
                let mut sess = session_for_blocking.lock();
                run_dinov2_batch(&mut sess, &nchw, expected_dim)
            });
        let survivors = match batched_result {
            Ok(v) => v,
            Err(e) => {
                let msg = e.to_string();
                return splice_batch_error(prep, &survivor_idx, &msg);
            }
        };

        debug!(
            model_id = %model_id,
            batch = batch,
            dim = expected_dim,
            "reid embeddings batched"
        );

        // Phase 4 — stitch results back into the original input
        // order. Survivor slots get L2-normalised embeddings; prep
        // failure slots keep their original error.
        debug_assert_eq!(survivors.len(), batch);
        let mut survivor_iter = survivors.into_iter();
        let mut out: Vec<Result<Embedding, ExtractorError>> = Vec::with_capacity(prep.len());
        for slot in prep.into_iter() {
            match slot {
                Err(e) => out.push(Err(e)),
                Ok(_) => {
                    #[expect(
                        clippy::expect_used,
                        reason = "one survivor embedding is produced per Ok prep slot (survivors.len() == the Ok slot count)"
                    )]
                    let mut vec = survivor_iter
                        .next()
                        .expect("survivor_iter must match survivor_idx len");
                    l2_normalise_mut(&mut vec);
                    out.push(Ok(Embedding {
                        model_id: model_id.clone(),
                        dim: vec.len(),
                        vec,
                    }));
                }
            }
        }
        out
    }

    fn expected_crop_dims(&self) -> (u32, u32) {
        (self.input_w, self.input_h)
    }

    /// M_PERF_CROWD D2 — fast path for RGB buffers already cropped to
    /// [`expected_crop_dims`](Extractor::expected_crop_dims).
    /// Identical to [`extract`] minus the
    /// [`frame_to_rgb_borrowed_or_owned`] + [`crop_and_resize`]
    /// preprocess that the supervisor has already done inline.
    async fn extract_crop(
        &self,
        crop: &[u8],
        crop_w: u32,
        crop_h: u32,
    ) -> Result<Embedding, ExtractorError> {
        if crop_w != self.input_w || crop_h != self.input_h {
            return Err(ExtractorError::InferenceFailed(format!(
                "extract_crop dims ({crop_w}x{crop_h}) do not match extractor input ({}x{})",
                self.input_w, self.input_h
            )));
        }
        let expected = (crop_w as usize) * (crop_h as usize) * 3;
        if crop.len() != expected {
            return Err(ExtractorError::FrameBufferSize {
                got: crop.len(),
                expected,
                width: crop_w,
                height: crop_h,
                format: nexus_types::PixelFormat::Rgb24,
            });
        }
        let mut nchw_flat = vec![0f32; 3 * (self.input_w as usize) * (self.input_h as usize)];
        apply_imagenet_normalize(crop, self.input_w, self.input_h, &mut nchw_flat);
        let nchw = Array4::<f32>::from_shape_vec(
            (1, 3, self.input_h as usize, self.input_w as usize),
            nchw_flat,
        )
        .map_err(|e| ExtractorError::InferenceFailed(format!("shape into ndarray: {e}")))?;

        let model_id = self.model_id.clone();
        let expected_dim = self.expected_dim;
        let session_for_blocking: &Mutex<OrtSession> = &self.session;
        let result = tokio::task::block_in_place(|| -> Result<Vec<f32>, ExtractorError> {
            let mut sess = session_for_blocking.lock();
            run_dinov2(&mut sess, &nchw, expected_dim)
        })?;

        debug!(model_id = %model_id, dim = result.len(), "reid embedding emitted (D2 fast path)");
        let mut vec = result;
        l2_normalise_mut(&mut vec);
        Ok(Embedding {
            model_id,
            dim: vec.len(),
            vec,
        })
    }

    /// M_PERF_CROWD D2 — batched fast path. Skips the per-item
    /// `crop_and_resize` and stacks the pre-normalised crops into
    /// a single `(B, 3, H, W)` tensor. Per-item dim / buffer-size
    /// mismatches do NOT poison the batch: they're reported in the
    /// matching result slot while the surviving items proceed to
    /// the batched ORT call (same semantics as
    /// [`extract_batch`]).
    async fn extract_crop_batch(
        &self,
        items: &[(Arc<Vec<u8>>, u32, u32)],
    ) -> Vec<Result<Embedding, ExtractorError>> {
        if items.is_empty() {
            return Vec::new();
        }
        let per_item_floats: usize = 3 * (self.input_w as usize) * (self.input_h as usize);
        let per_item_bytes: usize = (self.input_w as usize) * (self.input_h as usize) * 3;
        let mut prep: Vec<Result<Vec<f32>, ExtractorError>> = Vec::with_capacity(items.len());
        for (crop, w, h) in items {
            let r = (|| -> Result<Vec<f32>, ExtractorError> {
                if *w != self.input_w || *h != self.input_h {
                    return Err(ExtractorError::InferenceFailed(format!(
                        "extract_crop_batch dims ({w}x{h}) do not match extractor input ({}x{})",
                        self.input_w, self.input_h
                    )));
                }
                if crop.len() != per_item_bytes {
                    return Err(ExtractorError::FrameBufferSize {
                        got: crop.len(),
                        expected: per_item_bytes,
                        width: *w,
                        height: *h,
                        format: nexus_types::PixelFormat::Rgb24,
                    });
                }
                let mut nchw_flat = vec![0f32; per_item_floats];
                apply_imagenet_normalize(
                    crop.as_slice(),
                    self.input_w,
                    self.input_h,
                    &mut nchw_flat,
                );
                Ok(nchw_flat)
            })();
            prep.push(r);
        }

        let mut survivor_idx: Vec<usize> = Vec::with_capacity(prep.len());
        let mut survivor_data: Vec<f32> = Vec::with_capacity(prep.len() * per_item_floats);
        for (i, slot) in prep.iter().enumerate() {
            if let Ok(v) = slot {
                survivor_idx.push(i);
                survivor_data.extend_from_slice(v);
            }
        }
        if survivor_idx.is_empty() {
            return prep
                .into_iter()
                .map(|p| match p {
                    Err(e) => Err(e),
                    Ok(_) => unreachable!("survivor_idx empty implies all prep errored"),
                })
                .collect();
        }

        let batch = survivor_idx.len();
        let nchw = match Array4::<f32>::from_shape_vec(
            (batch, 3, self.input_h as usize, self.input_w as usize),
            survivor_data,
        ) {
            Ok(a) => a,
            Err(e) => {
                let msg = format!("shape into ndarray (batched, D2): {e}");
                return splice_batch_error(prep, &survivor_idx, &msg);
            }
        };
        let model_id = self.model_id.clone();
        let expected_dim = self.expected_dim;
        let session_for_blocking: &Mutex<OrtSession> = &self.session;
        let batched_result =
            tokio::task::block_in_place(|| -> Result<Vec<Vec<f32>>, ExtractorError> {
                let mut sess = session_for_blocking.lock();
                run_dinov2_batch(&mut sess, &nchw, expected_dim)
            });
        let survivors = match batched_result {
            Ok(v) => v,
            Err(e) => {
                let msg = e.to_string();
                return splice_batch_error(prep, &survivor_idx, &msg);
            }
        };

        debug!(
            model_id = %model_id,
            batch = batch,
            dim = expected_dim,
            "reid embeddings batched (D2 fast path)"
        );

        debug_assert_eq!(survivors.len(), batch);
        let mut survivor_iter = survivors.into_iter();
        let mut out: Vec<Result<Embedding, ExtractorError>> = Vec::with_capacity(prep.len());
        for slot in prep.into_iter() {
            match slot {
                Err(e) => out.push(Err(e)),
                Ok(_) => {
                    #[expect(
                        clippy::expect_used,
                        reason = "one survivor embedding is produced per Ok prep slot (survivors.len() == the Ok slot count)"
                    )]
                    let mut vec = survivor_iter
                        .next()
                        .expect("survivor_iter must match survivor_idx len");
                    l2_normalise_mut(&mut vec);
                    out.push(Ok(Embedding {
                        model_id: model_id.clone(),
                        dim: vec.len(),
                        vec,
                    }));
                }
            }
        }
        out
    }
}

/// Replace each survivor's slot with a freshly-constructed
/// `InferenceFailed(msg)` while leaving preprocess-failure slots
/// untouched. Used when the batched ORT call (or its shape-build
/// precondition) fails as a whole.
fn splice_batch_error(
    prep: Vec<Result<Vec<f32>, ExtractorError>>,
    survivor_idx: &[usize],
    msg: &str,
) -> Vec<Result<Embedding, ExtractorError>> {
    let survivor_set: std::collections::HashSet<usize> = survivor_idx.iter().copied().collect();
    prep.into_iter()
        .enumerate()
        .map(|(i, slot)| match slot {
            Err(e) => Err(e),
            Ok(_) => {
                debug_assert!(survivor_set.contains(&i));
                Err(ExtractorError::InferenceFailed(msg.to_string()))
            }
        })
        .collect()
}

/// M_PERF_CROWD B4 — multi-crop inference. Accepts a
/// `(B, 3, H, W)` tensor and returns `B` raw (not yet
/// L2-normalised) embeddings in input order. Caller normalises.
///
/// The shipped DINOv2-S ONNX pins its batch axis to a static `1`
/// (`tools/models/gen_dinov2.py` exports with `dynamic_axes=None`) so
/// the Intel NPU / OpenVINO blob cache stays valid and the Hailo
/// `.hef` — which can only compile a fixed batch — remains loadable.
/// Issuing a single `(B, 3, 224, 224)` run against that model fails
/// with `Got invalid dimensions for input: pixel_values` for any
/// `B > 1`. We therefore decompose the batch into `B` sequential
/// single-image runs under the one session lock the caller already
/// holds. This keeps the extractor correct on every execution
/// provider (NPU, OpenVINO GPU, CUDA, TensorRT, ROCm, Vulkan, CPU)
/// without a per-EP-revalidated dynamic-axis model re-export; at the
/// re-id emit cadence the per-call overhead is negligible.
pub fn run_dinov2_batch(
    session: &mut OrtSession,
    nchw: &Array4<f32>,
    expected_dim: usize,
) -> Result<Vec<Vec<f32>>, ExtractorError> {
    let batch = nchw.shape()[0];
    let mut out: Vec<Vec<f32>> = Vec::with_capacity(batch);
    for i in 0..batch {
        // Contiguous outermost-axis slice → a standard-layout
        // `(1, 3, H, W)` owned array that satisfies DINOv2-S's
        // static batch=1 input contract.
        let single = nchw.slice(ndarray::s![i..i + 1, .., .., ..]).to_owned();
        out.push(run_dinov2(session, &single, expected_dim)?);
    }
    Ok(out)
}

/// Single inference step. Public for the integration tests that ship
/// alongside the model in 5.6 4c.
pub fn run_dinov2(
    session: &mut OrtSession,
    nchw: &Array4<f32>,
    expected_dim: usize,
) -> Result<Vec<f32>, ExtractorError> {
    let input = TensorRef::from_array_view(nchw.view())
        .map_err(|e| ExtractorError::InferenceFailed(format!("tensor wrap: {e}")))?;
    let outputs = session
        .run(ort::inputs![input])
        .map_err(|e| ExtractorError::InferenceFailed(format!("session run: {e}")))?;

    // DINOv2-S exports a single output named "cls_token" (or
    // "last_hidden_state" depending on export config) of shape [1, 384];
    // OSNet-AIN exports one [1, 512] feature vector.
    let (_name, value) = outputs
        .iter()
        .next()
        .ok_or_else(|| ExtractorError::InferenceFailed("no outputs".into()))?;
    let view = value
        .try_extract_array::<f32>()
        .map_err(|e| ExtractorError::InferenceFailed(format!("extract array: {e}")))?;
    let shape: Vec<usize> = view.shape().to_vec();

    // Acceptable output shapes:
    //   [1, dim]                       — bare embedding (preferred)
    //   [1, N, dim] where N=patch_count — ViT last_hidden_state; CLS is index 0
    let v: Vec<f32> = match shape.as_slice() {
        [1, d] if *d == expected_dim => view.iter().copied().collect(),
        [1, _patches, d] if *d == expected_dim => {
            // Grab CLS token (first patch slot).
            view.iter().take(expected_dim).copied().collect()
        }
        other => {
            return Err(ExtractorError::UnexpectedDim {
                got: other.iter().product(),
                expected: expected_dim,
            });
        }
    };

    if v.len() != expected_dim {
        return Err(ExtractorError::UnexpectedDim {
            got: v.len(),
            expected: expected_dim,
        });
    }
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    /// An accelerator that never returns from its first run must not hold up
    /// the engine's boot.
    #[test]
    fn a_first_run_that_hangs_is_abandoned_at_the_deadline() {
        let started = std::time::Instant::now();
        let got = run_within(std::time::Duration::from_millis(100), || {
            std::thread::sleep(std::time::Duration::from_secs(20));
        });
        assert!(got.is_err(), "the hung run was waited for");
        assert!(started.elapsed() < std::time::Duration::from_secs(10));

        assert_eq!(
            run_within(std::time::Duration::from_secs(30), || 7u8),
            Ok(7)
        );
    }

    #[test]
    fn open_missing_model_returns_model_load_error_not_panic() {
        let bogus = PathBuf::from("/tmp/__nexus_reid_does_not_exist__.onnx");
        let result = DinoV2Extractor::open(
            &bogus,
            "dinov2_s_224",
            224,
            224,
            384,
            &[],
            SessionTuning::default(),
        );
        match result {
            Err(ExtractorError::ModelLoad(msg)) => {
                assert!(
                    msg.contains("__nexus_reid_does_not_exist__"),
                    "error msg should reference path: {msg}"
                );
            }
            Err(other) => panic!("expected ModelLoad, got {other:?}"),
            Ok(_) => panic!("expected ModelLoad error, got Ok"),
        }
    }
}
