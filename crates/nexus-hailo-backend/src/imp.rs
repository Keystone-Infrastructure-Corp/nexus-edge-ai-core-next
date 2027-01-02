//! Real HailoRT-backed implementation. Linux + `linked` feature only.
//!
//! Owns the full lifetime of a single-model inference session:
//!   `InferSession { device, hef, network_group, input_vstream,
//!    output_vstream }` — fields are declared in reverse-construction
//!   order so `Drop` releases them in the order the C API requires.
//!
//! The session is synchronous per-frame. yolo26n at 640×640 takes
//! ~6 ms wall-clock on Hailo-8 (per Model Zoo profiler), so a single
//! session can drive ~150 fps total or ~6 fps × 24 cameras with room
//! to spare. If multi-stream throughput becomes the bottleneck we
//! upgrade to the async InferModel API; for the initial M_HAILO_EP
//! shipment, blocking write+read keeps the wire path obvious.

use std::ffi::CString;
use std::fs;
use std::path::Path;
use std::ptr;
use std::time::{Duration, Instant};

use tracing::{debug, info, warn};

use crate::decode::build_yolo26_scales;
use crate::error::Error;
use crate::ffi::{self, *};
use crate::{OutputLayout, OutputStreamInfo};

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize)]
pub struct DeviceInfo {
    pub board_name: String,
    pub serial: String,
    pub fw_version: (u32, u32, u32),
    #[serde(rename = "part_number")]
    pub device_id: String,
    pub product_name: String,
}

/// Live telemetry snapshot of every physical Hailo chip backing an
/// `InferSession`. Returned by [`InferSession::telemetry`] for the
/// System tab in the local admin UI; cheap enough (3 FFI calls per
/// device, all read-only) to call on a 1–2 s poll cadence.
#[derive(Debug, Clone)]
pub struct Telemetry {
    pub devices: Vec<DeviceTelemetry>,
    /// Inferences per second observed since the previous `telemetry()`
    /// call on this session. The first call after `open()` returns 0.0
    /// (no prior sample to delta against). Session-level because the
    /// driver does not expose a per-physical-device utilization counter
    /// in HailoRT 4.x — this is the next-best operator signal.
    pub inferences_per_sec: f32,
    /// Total inferences served by this session since `open()`. Useful
    /// for the UI to render an absolute count alongside the rate.
    pub frames_total: u64,
    /// Fraction of wall-clock time the session spent inside
    /// `infer_blocking` (the write+read FFI pair) between the previous
    /// and current `telemetry()` calls, expressed as 0–100. The real
    /// HailoRT 4.x driver exposes no per-chip utilization counter, so
    /// this busy-time ratio is the next-best operator signal — it is
    /// what the System tab renders as the big "utilization" tile to
    /// match the NPU and GPU cards. 0.0 on the first poll after open
    /// (no prior sample to delta against).
    pub utilization_pct: f32,
}

/// Per-chip telemetry: stable identity + live temperature + live power.
/// Either of the live readings may be `None` if the underlying FFI call
/// failed (e.g. a firmware that doesn't support the dvm); identity
/// fields come from `hailo_identify` and are always populated when the
/// device handle is valid.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DeviceTelemetry {
    pub board_name: String,
    pub serial: String,
    pub fw_version: (u32, u32, u32),
    pub part_number: String,
    pub product_name: String,
    /// Hotter of the two on-die sensors, in degrees Celsius. `None`
    /// when `hailo_get_chip_temperature` fails (sample_count == 0
    /// before the first internal sample is taken, etc.).
    pub temperature_c: Option<f32>,
    /// Instantaneous power draw in watts, from
    /// `hailo_power_measurement(dvm=AUTO, type=AUTO)`. `None` on FFI
    /// error.
    pub power_w: Option<f32>,
}

pub struct InferSession {
    // Drop order matters: vstreams first, then network group, then HEF,
    // then vdevice. Rust drops fields top-to-bottom, so we list them in
    // *destruction* order (outputs+input at the top, vdevice at the bottom).
    outputs: Vec<OwnedOutputVStream>,
    input: OwnedInputVStream,
    _network_group: OwnedNetworkGroup,
    _hef: OwnedHef,
    _device: OwnedVDevice,

    input_shape: (u32, u32, u32),
    input_frame_size: usize,
    output_infos: Vec<OutputStreamInfo>,
    /// Per-output preallocated read buffers. Reused across `infer_blocking` calls.
    output_buffers: Vec<Vec<u8>>,
    output_layout: OutputLayout,

    /// Total successful `infer_blocking` calls since open.
    frames_total: u64,
    /// Cumulative wall-clock time spent inside `infer_blocking` (the
    /// write+read FFI pair) since open. `telemetry()` deltas this
    /// against the previous sample to produce a busy% utilization.
    infer_busy_total: Duration,
    /// `(wall_clock_at_last_telemetry, frames_total_at_last_telemetry,
    /// infer_busy_total_at_last_telemetry)` — used to compute
    /// inferences-per-second and busy% utilization as deltas between
    /// consecutive `telemetry()` calls.
    prev_telemetry_sample: (Instant, u64, Duration),
}

// ---------------------------------------------------------------------------
// Owned handle wrappers (each owns one HailoRT object + releases in Drop)
// ---------------------------------------------------------------------------

struct OwnedVDevice(hailo_vdevice);
impl Drop for OwnedVDevice {
    fn drop(&mut self) {
        unsafe { ffi::hailo_release_vdevice(self.0) };
    }
}
unsafe impl Send for OwnedVDevice {}

struct OwnedHef(hailo_hef);
impl Drop for OwnedHef {
    fn drop(&mut self) {
        unsafe { ffi::hailo_release_hef(self.0) };
    }
}
unsafe impl Send for OwnedHef {}

/// Network group handles do not have an individual release — they're
/// owned by the vdevice and freed when the vdevice is released. We keep
/// the handle pointer for lookup only.
struct OwnedNetworkGroup(hailo_configured_network_group);
unsafe impl Send for OwnedNetworkGroup {}

struct OwnedInputVStream(hailo_input_vstream);
impl Drop for OwnedInputVStream {
    fn drop(&mut self) {
        unsafe { ffi::hailo_release_input_vstreams(&self.0, 1) };
    }
}
unsafe impl Send for OwnedInputVStream {}

struct OwnedOutputVStream(hailo_output_vstream);
impl Drop for OwnedOutputVStream {
    fn drop(&mut self) {
        unsafe { ffi::hailo_release_output_vstreams(&self.0, 1) };
    }
}
unsafe impl Send for OwnedOutputVStream {}

// ---------------------------------------------------------------------------
// InferSession::open + getters + infer_blocking
// ---------------------------------------------------------------------------

impl InferSession {
    /// Open a single-network HEF file and create one input + one output
    /// vstream against it. Sets the on-chip NMS score / IoU thresholds
    /// if provided.
    ///
    /// Both `score_threshold` (default ~0.001 on yolo26n.hef) and
    /// `iou_threshold` (default ~0.7) are model-baked. Override sparingly
    /// — operator-facing `inference.score_threshold` is also applied
    /// post-hoc by the detector to retain wire-format compatibility with
    /// the ORT path.
    pub fn open(
        hef_path: &Path,
        score_threshold: Option<f32>,
        iou_threshold: Option<f32>,
    ) -> Result<Self, Error> {
        // dlopen libhailort.so.4 on first use. Returns NotAvailable to
        // the caller (which then falls back to ONNX) if the .deb was
        // never installed.
        ffi::ensure_loaded()?;

        // Stat first for a clean error if the file is missing — the C
        // API otherwise returns HAILO_OPEN_FILE_FAILURE which loses the path.
        let _ = fs::metadata(hef_path)?;

        let path_cstr = CString::new(hef_path.as_os_str().to_string_lossy().as_bytes())
            .map_err(|e| Error::InvalidPath(format!("{e}")))?;

        // 1) VDevice (default params = single physical Hailo-8)
        let mut device: hailo_vdevice = ptr::null_mut();
        check(
            unsafe { ffi::hailo_create_vdevice(ptr::null(), &mut device) },
            "hailo_create_vdevice",
        )?;
        let device = OwnedVDevice(device);

        // 2) HEF
        let mut hef: hailo_hef = ptr::null_mut();
        check(
            unsafe { ffi::hailo_create_hef_file(&mut hef, path_cstr.as_ptr()) },
            "hailo_create_hef_file",
        )?;
        let hef = OwnedHef(hef);

        // 3) Configure — NULL params (HailoRT picks defaults).
        //    Up to HAILO_MAX_NETWORK_GROUPS network groups; yolo26n has one.
        let mut network_groups: [hailo_configured_network_group; HAILO_MAX_NETWORK_GROUPS] =
            [ptr::null_mut(); HAILO_MAX_NETWORK_GROUPS];
        let mut ng_count: usize = HAILO_MAX_NETWORK_GROUPS;
        check(
            unsafe {
                ffi::hailo_configure_vdevice(
                    device.0,
                    hef.0,
                    ptr::null_mut(),
                    network_groups.as_mut_ptr(),
                    &mut ng_count,
                )
            },
            "hailo_configure_vdevice",
        )?;
        if ng_count == 0 {
            return Err(Error::LayoutMismatch(
                "HEF contains no network groups".into(),
            ));
        }
        if ng_count > 1 {
            warn!(
                "HEF contains {ng_count} network groups; using only the first ({})",
                "yolo backend supports single-network HEFs"
            );
        }
        let network_group = OwnedNetworkGroup(network_groups[0]);

        // 4) Make input vstream params (FLOAT32 input would force quant
        //    in the host, which is slow). We pick UINT8 to keep the input
        //    on the device's native quantization grid — the HEF embeds
        //    the qp_zp/qp_scale and the on-chip preproc handles it.
        let inputs_params = make_input_params(network_group.0, HAILO_FORMAT_TYPE_UINT8)?;
        if inputs_params.len() != 1 {
            return Err(Error::LayoutMismatch(format!(
                "expected single-input network, got {}",
                inputs_params.len()
            )));
        }
        let mut input_vs: hailo_input_vstream = ptr::null_mut();
        check(
            unsafe {
                ffi::hailo_create_input_vstreams(
                    network_group.0,
                    inputs_params.as_ptr(),
                    1,
                    &mut input_vs,
                )
            },
            "hailo_create_input_vstreams",
        )?;
        let input = OwnedInputVStream(input_vs);

        // 5) Make output vstream params (FLOAT32 — HailoRT will
        //    de-quantize for us). Force NHWC ordering on every output
        //    so the raw-YOLO decoder doesn't have to translate FCR.
        let mut outputs_params = make_output_params(network_group.0, HAILO_FORMAT_TYPE_FLOAT32)?;
        for op in outputs_params.iter_mut() {
            // Override the auto-selected order. For NMS outputs the
            // runtime keeps the NMS layout (NHWC has no meaning there);
            // for tensor outputs this forces FCR→NHWC reordering inside
            // the read pipeline.
            if op.params.user_buffer_format.order != HAILO_FORMAT_ORDER_HAILO_NMS_BY_CLASS
                && op.params.user_buffer_format.order != HAILO_FORMAT_ORDER_HAILO_NMS_BY_SCORE
            {
                op.params.user_buffer_format.order = HAILO_FORMAT_ORDER_NHWC;
            }
        }
        if outputs_params.is_empty() {
            return Err(Error::LayoutMismatch("HEF has 0 output vstreams".into()));
        }
        let num_outputs = outputs_params.len();
        // Create one vstream at a time so each gets its own owning
        // wrapper. The C API's create_output_vstreams can take an
        // array, but releasing N at once via release_output_vstreams(arr,N)
        // complicates Drop semantics — single-stream wrappers are simpler.
        let mut outputs: Vec<OwnedOutputVStream> = Vec::with_capacity(num_outputs);
        for op in &outputs_params {
            let mut handle: hailo_output_vstream = ptr::null_mut();
            check(
                unsafe { ffi::hailo_create_output_vstreams(network_group.0, op, 1, &mut handle) },
                "hailo_create_output_vstreams",
            )?;
            outputs.push(OwnedOutputVStream(handle));
        }

        // 6) Optional threshold overrides — only meaningful for the
        // single-output NMS-fused HEFs. Apply to the first output and
        // ignore errors on multi-output HEFs (the call will fail with
        // "not an NMS stream").
        if outputs.len() == 1 {
            if let Some(t) = score_threshold {
                check(
                    unsafe { ffi::hailo_vstream_set_nms_score_threshold(outputs[0].0, t) },
                    "hailo_vstream_set_nms_score_threshold",
                )?;
            }
            if let Some(t) = iou_threshold {
                check(
                    unsafe { ffi::hailo_vstream_set_nms_iou_threshold(outputs[0].0, t) },
                    "hailo_vstream_set_nms_iou_threshold",
                )?;
            }
        } else {
            if score_threshold.is_some() || iou_threshold.is_some() {
                debug!(
                    "score/iou threshold overrides ignored on multi-output HEF \
                     ({num_outputs} outputs) -- thresholds are applied in the \
                     CPU postprocessor instead"
                );
            }
        }

        // 7) Read input shape + sizes
        let in_info = get_input_info(input.0)?;
        let mut input_frame_size: usize = 0;
        check(
            unsafe { ffi::hailo_get_input_vstream_frame_size(input.0, &mut input_frame_size) },
            "hailo_get_input_vstream_frame_size",
        )?;

        // Input shape lives in the union as `hailo_3d_image_shape_t`
        // when format.order != NMS. yolo26n input is NHWC RGB (order=1).
        if in_info.format.order != HAILO_FORMAT_ORDER_NHWC {
            return Err(Error::LayoutMismatch(format!(
                "expected NHWC input (order=1), got order={}",
                in_info.format.order
            )));
        }
        let in_shape = unsafe { in_info.shape_union.shape };
        let input_shape = (in_shape.height, in_shape.width, in_shape.features);

        // 8) Per-output metadata + preallocated read buffers
        let mut output_infos: Vec<OutputStreamInfo> = Vec::with_capacity(num_outputs);
        let mut output_buffers: Vec<Vec<u8>> = Vec::with_capacity(num_outputs);
        for out in &outputs {
            let info = get_output_info(out.0)?;
            let mut frame_size: usize = 0;
            check(
                unsafe { ffi::hailo_get_output_vstream_frame_size(out.0, &mut frame_size) },
                "hailo_get_output_vstream_frame_size",
            )?;
            let order = info.format.order;
            let (h, w, c) = if order == HAILO_FORMAT_ORDER_HAILO_NMS_BY_CLASS
                || order == HAILO_FORMAT_ORDER_HAILO_NMS_BY_SCORE
                || order == HAILO_FORMAT_ORDER_HAILO_NMS_ON_CHIP
                || order == HAILO_FORMAT_ORDER_HAILO_NMS_WITH_BYTE_MASK
            {
                // NMS variants use a different shape union arm; not
                // relevant for our raw-YOLO pairing.
                (0, 0, 0)
            } else {
                // FCR, NHWC, NCHW, F8CR, NHCW, ... all populate
                // shape_union.shape with (h, w, features) of the
                // device-side tensor. We forced NHWC at vstream-open
                // time for non-NMS outputs, so the runtime data laid
                // down in the read buffer is NHWC regardless of the
                // declared HEF order reported here.
                let s = unsafe { info.shape_union.shape };
                (s.height, s.width, s.features)
            };
            let name = c_array_to_string(
                &info.name,
                info.name
                    .iter()
                    .position(|&c| c == 0)
                    .unwrap_or(info.name.len()),
            );
            output_buffers.push(vec![0u8; frame_size]);
            output_infos.push(OutputStreamInfo {
                name,
                h,
                w,
                c,
                frame_size,
                qp_zp: info.quant_info.qp_zp,
                qp_scale: info.quant_info.qp_scale,
                limvals_min: info.quant_info.limvals_min,
                limvals_max: info.quant_info.limvals_max,
            });
        }

        // 9) Output layout dispatch. First output's format.order picks
        // the family; multi-output HEFs are always RawYolo26 (no NMS).
        let first_order = {
            let info = get_output_info(outputs[0].0)?;
            info.format.order
        };
        let output_layout =
            if num_outputs == 1 && first_order == HAILO_FORMAT_ORDER_HAILO_NMS_BY_CLASS {
                let info = get_output_info(outputs[0].0)?;
                let nms = unsafe { info.shape_union.nms_shape };
                OutputLayout::NmsByClass {
                    num_classes: nms.number_of_classes,
                    max_bboxes_per_class: nms.max_bboxes_per_class,
                }
            } else if num_outputs == 1 && first_order == HAILO_FORMAT_ORDER_HAILO_NMS_BY_SCORE {
                let info = get_output_info(outputs[0].0)?;
                let nms = unsafe { info.shape_union.nms_shape };
                OutputLayout::NmsByScore {
                    max_bboxes_total: nms.max_bboxes_total,
                }
            } else {
                // Multi-output: pair box (c=4) and score (c=num_classes,
                // usually 80) tensors by spatial shape. Each pair becomes
                // one scale; stride = input_w / cell_w.
                match build_yolo26_scales(&output_infos, input_shape.1) {
                    Ok((num_classes, scales)) => OutputLayout::RawYolo26 {
                        num_classes,
                        scales,
                    },
                    Err(e) => {
                        warn!(
                            "Hailo HEF outputs do not match yolo26-style anchor-free \
                         layout: {e}; falling through to OutputLayout::Other"
                        );
                        OutputLayout::Other
                    }
                }
            };

        info!(
            target: "hailo",
            hef = %hef_path.display(),
            input_shape = ?input_shape,
            input_frame_size,
            num_outputs,
            output_layout = ?output_layout,
            "hailo InferSession opened",
        );

        Ok(InferSession {
            outputs,
            input,
            _network_group: network_group,
            _hef: hef,
            _device: device,
            input_shape,
            input_frame_size,
            output_infos,
            output_buffers,
            output_layout,
            frames_total: 0,
            infer_busy_total: Duration::ZERO,
            prev_telemetry_sample: (Instant::now(), 0, Duration::ZERO),
        })
    }

    pub fn input_shape(&self) -> (u32, u32, u32) {
        self.input_shape
    }
    pub fn input_frame_size(&self) -> usize {
        self.input_frame_size
    }
    pub fn output_infos(&self) -> &[OutputStreamInfo] {
        &self.output_infos
    }
    pub fn output_layout(&self) -> &OutputLayout {
        &self.output_layout
    }
    /// Total bytes of the first output stream. Provided for back-compat
    /// with single-output HEFs; on multi-output HEFs prefer
    /// `output_infos()[i].frame_size`.
    pub fn output_frame_size(&self) -> usize {
        self.output_infos.first().map(|i| i.frame_size).unwrap_or(0)
    }

    /// Blocking write input + read every output vstream. Returns slices
    /// of the internally-owned per-output buffers (one per output
    /// vstream, in HEF declaration order). The slices are valid until
    /// the next call to `infer_blocking` on the same session.
    pub fn infer_blocking(&mut self, input: &[u8]) -> Result<&[Vec<u8>], Error> {
        if input.len() != self.input_frame_size {
            return Err(Error::LayoutMismatch(format!(
                "input buffer is {} bytes; device expects {}",
                input.len(),
                self.input_frame_size
            )));
        }
        let started = Instant::now();
        check(
            unsafe {
                ffi::hailo_vstream_write_raw_buffer(
                    self.input.0,
                    input.as_ptr() as *const _,
                    input.len(),
                )
            },
            "hailo_vstream_write_raw_buffer",
        )?;
        for (i, out) in self.outputs.iter().enumerate() {
            let buf = &mut self.output_buffers[i];
            check(
                unsafe {
                    ffi::hailo_vstream_read_raw_buffer(out.0, buf.as_mut_ptr() as *mut _, buf.len())
                },
                "hailo_vstream_read_raw_buffer",
            )?;
        }
        self.frames_total = self.frames_total.saturating_add(1);
        self.infer_busy_total = self.infer_busy_total.saturating_add(started.elapsed());
        Ok(&self.output_buffers)
    }

    /// Enumerate physical devices on this host (one entry per Hailo
    /// chip). Currently allocates a transient VDevice for the
    /// enumeration — fine for the probe binary, don't call per-frame.
    pub fn devices() -> Result<Vec<DeviceInfo>, Error> {
        ffi::ensure_loaded()?;

        let mut vdev: hailo_vdevice = ptr::null_mut();
        check(
            unsafe { ffi::hailo_create_vdevice(ptr::null(), &mut vdev) },
            "hailo_create_vdevice",
        )?;
        let _guard = OwnedVDevice(vdev);
        Self::device_infos_for(vdev)
    }

    /// Static identity from the owning session; no sensor reads or sampling updates.
    pub fn device_infos(&self) -> Result<Vec<DeviceInfo>, Error> {
        Self::device_infos_for(self._device.0)
    }

    fn device_infos_for(vdev: hailo_vdevice) -> Result<Vec<DeviceInfo>, Error> {
        // Up to 8 physical devices per vdevice (HailoRT internal max).
        let mut handles: [hailo_device; 8] = [ptr::null_mut(); 8];
        let mut count: usize = 8;
        check(
            unsafe { ffi::hailo_get_physical_devices(vdev, handles.as_mut_ptr(), &mut count) },
            "hailo_get_physical_devices",
        )?;

        let mut out = Vec::with_capacity(count);
        for &dev in &handles[..count] {
            let mut id: hailo_device_identity_t = unsafe { std::mem::zeroed() };
            if let Err(e) = check(
                unsafe { ffi::hailo_identify(dev, &mut id) },
                "hailo_identify",
            ) {
                debug!("hailo_identify failed: {e}");
                continue;
            }
            out.push(DeviceInfo {
                board_name: c_array_to_string(&id.board_name, id.board_name_length as usize),
                serial: c_array_to_string(&id.serial_number, id.serial_number_length as usize),
                fw_version: (
                    id.fw_version.major,
                    id.fw_version.minor,
                    id.fw_version.revision,
                ),
                device_id: c_array_to_string(&id.part_number, id.part_number_length as usize),
                product_name: c_array_to_string(&id.product_name, id.product_name_length as usize),
            });
        }
        Ok(out)
    }

    /// Read live identity + temperature + power for every physical
    /// device backing this session. Pulled by `nexus-engine`'s System
    /// tab handler at the dashboard's 1–2 s poll cadence.
    ///
    /// Re-uses the session's existing `hailo_vdevice` — does NOT open
    /// a second vdevice (a second `hailo_create_vdevice` on the same
    /// chip returns `HAILO_OUT_OF_PHYSICAL_DEVICES`, see PR #66).
    /// `hailo_get_physical_devices` just hands back the device handles
    /// the vdevice was built on, and the per-device telemetry functions
    /// are read-only from the driver's perspective.
    pub fn telemetry(&mut self) -> Result<Telemetry, Error> {
        // Up to 8 physical devices per vdevice (HailoRT internal max);
        // Hailo-8 M.2 is always exactly 1.
        let mut handles: [hailo_device; 8] = [ptr::null_mut(); 8];
        let mut count: usize = 8;
        check(
            unsafe {
                ffi::hailo_get_physical_devices(self._device.0, handles.as_mut_ptr(), &mut count)
            },
            "hailo_get_physical_devices",
        )?;

        let mut devices = Vec::with_capacity(count);
        for &dev in &handles[..count] {
            let mut id: hailo_device_identity_t = unsafe { std::mem::zeroed() };
            if let Err(e) = check(
                unsafe { ffi::hailo_identify(dev, &mut id) },
                "hailo_identify",
            ) {
                debug!("hailo_identify failed during telemetry: {e}");
                continue;
            }

            let temperature_c = {
                let mut info: hailo_chip_temperature_info_t = Default::default();
                match check(
                    unsafe { ffi::hailo_get_chip_temperature(dev, &mut info) },
                    "hailo_get_chip_temperature",
                ) {
                    Ok(()) => {
                        // Hottest of the two on-die sensors is the
                        // operator-relevant number (thermal headroom).
                        Some(info.ts0_temperature.max(info.ts1_temperature))
                    }
                    Err(e) => {
                        debug!("hailo_get_chip_temperature failed: {e}");
                        None
                    }
                }
            };

            let power_w = {
                let mut watts: f32 = 0.0;
                match check(
                    unsafe {
                        ffi::hailo_power_measurement(
                            dev,
                            HAILO_DVM_OPTIONS_AUTO,
                            HAILO_POWER_MEASUREMENT_TYPES_AUTO,
                            &mut watts,
                        )
                    },
                    "hailo_power_measurement",
                ) {
                    Ok(()) => Some(watts),
                    Err(e) => {
                        debug!("hailo_power_measurement failed: {e}");
                        None
                    }
                }
            };

            devices.push(DeviceTelemetry {
                board_name: c_array_to_string(&id.board_name, id.board_name_length as usize),
                serial: c_array_to_string(&id.serial_number, id.serial_number_length as usize),
                fw_version: (
                    id.fw_version.major,
                    id.fw_version.minor,
                    id.fw_version.revision,
                ),
                part_number: c_array_to_string(&id.part_number, id.part_number_length as usize),
                product_name: c_array_to_string(&id.product_name, id.product_name_length as usize),
                temperature_c,
                power_w,
            });
        }

        // Inferences/sec and busy% utilization over the window since
        // the last telemetry() call. First call after open returns 0
        // for both (no prior sample to delta against). Busy% is the
        // fraction of wall-clock time spent inside `infer_blocking`'s
        // FFI pair — clamped to 100 to absorb any sub-ms scheduling
        // jitter between the `Instant::now()` calls.
        let now = Instant::now();
        let (prev_at, prev_frames, prev_busy) = self.prev_telemetry_sample;
        let dt = now.duration_since(prev_at);
        let dt_secs = dt.as_secs_f32();
        let inferences_per_sec = if dt_secs > 0.001 && self.frames_total >= prev_frames {
            (self.frames_total - prev_frames) as f32 / dt_secs
        } else {
            0.0
        };
        let utilization_pct = if dt_secs > 0.001 && self.infer_busy_total >= prev_busy {
            let busy_delta = (self.infer_busy_total - prev_busy).as_secs_f32();
            (busy_delta / dt_secs * 100.0).clamp(0.0, 100.0)
        } else {
            0.0
        };
        self.prev_telemetry_sample = (now, self.frames_total, self.infer_busy_total);

        Ok(Telemetry {
            devices,
            inferences_per_sec,
            frames_total: self.frames_total,
            utilization_pct,
        })
    }
}

// ---------------------------------------------------------------------------
// Decoder: HEF output buffers → flat Vec<Detection>

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

fn check(code: i32, call: &'static str) -> Result<(), Error> {
    if code == HAILO_SUCCESS {
        Ok(())
    } else {
        Err(Error::Status {
            call,
            status: code,
            status_name: status_name(code),
        })
    }
}

fn make_input_params(
    ng: hailo_configured_network_group,
    format_type: u32,
) -> Result<Vec<hailo_input_vstream_params_by_name_t>, Error> {
    // HailoRT does NOT support NULL+count-only discovery here — the
    // header is silent but `CHECK_ARG_NOT_NULL` fires on a NULL
    // input_params even when count is 0. Preallocate the API ceiling
    // (HAILO_MAX_STREAMS_COUNT = 40), let the runtime fill in the
    // actual count, then truncate. yolo26n.hef has 1 input vstream
    // so this is ~600 KiB of stack-bound copying, no real overhead.
    let mut count: usize = HAILO_MAX_STREAMS_COUNT;
    let mut buf: Vec<hailo_input_vstream_params_by_name_t> =
        vec![unsafe { std::mem::zeroed() }; count];
    check(
        unsafe {
            ffi::hailo_make_input_vstream_params(
                ng,
                false,
                format_type,
                buf.as_mut_ptr(),
                &mut count,
            )
        },
        "hailo_make_input_vstream_params",
    )?;
    if count == 0 {
        return Err(Error::LayoutMismatch("network has 0 input vstreams".into()));
    }
    buf.truncate(count);
    Ok(buf)
}

fn make_output_params(
    ng: hailo_configured_network_group,
    format_type: u32,
) -> Result<Vec<hailo_output_vstream_params_by_name_t>, Error> {
    // Same NULL-rejection issue as make_input_params — preallocate.
    let mut count: usize = HAILO_MAX_STREAMS_COUNT;
    let mut buf: Vec<hailo_output_vstream_params_by_name_t> =
        vec![unsafe { std::mem::zeroed() }; count];
    check(
        unsafe {
            ffi::hailo_make_output_vstream_params(
                ng,
                false,
                format_type,
                buf.as_mut_ptr(),
                &mut count,
            )
        },
        "hailo_make_output_vstream_params",
    )?;
    if count == 0 {
        return Err(Error::LayoutMismatch(
            "network has 0 output vstreams".into(),
        ));
    }
    buf.truncate(count);
    Ok(buf)
}

fn get_input_info(vs: hailo_input_vstream) -> Result<hailo_vstream_info_t, Error> {
    let mut info: hailo_vstream_info_t = unsafe { std::mem::zeroed() };
    check(
        unsafe { ffi::hailo_get_input_vstream_info(vs, &mut info) },
        "hailo_get_input_vstream_info",
    )?;
    Ok(info)
}

fn get_output_info(vs: hailo_output_vstream) -> Result<hailo_vstream_info_t, Error> {
    let mut info: hailo_vstream_info_t = unsafe { std::mem::zeroed() };
    check(
        unsafe { ffi::hailo_get_output_vstream_info(vs, &mut info) },
        "hailo_get_output_vstream_info",
    )?;
    Ok(info)
}

fn c_array_to_string(buf: &[std::os::raw::c_char], len: usize) -> String {
    // `c_char` is i8 on x86_64 and u8 on arm64, where `as u8` is a needless cast to clippy.
    let bytes: Vec<u8> = buf.iter().flat_map(|c| c.to_ne_bytes()).collect();
    crate::ident::fixed_field_to_string(&bytes, len)
}
