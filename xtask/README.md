# xtask — repo maintenance tools

`cargo xtask <subcommand>` runs ad-hoc tools that don't belong in any
runtime crate. The `xtask = "run --package xtask --bin xtask --"`
alias in [`../.cargo/config.toml`](../.cargo/config.toml) keeps the
invocation short.

## `cargo xtask check-models`

Validates [`../models/models-manifest.json`](../models/models-manifest.json)
against the model-license + product-invariant rules recorded in
[`../AGENTS.md`](../AGENTS.md) rule 2:

| Rule | Behavior |
| --- | --- |
| Face-recognition denylist substrings in model `id` or artifact `path` (`AdaFace`, `ArcFace`, `InsightFace`, `Buffalo`, `FaceNet`, `SphereFace`, `CosFace`, `MagFace`) | **Hard error.** These never ship at the edge in v1. |
| `license` not exactly one of `Apache-2.0`, `MIT`, `BSD-3-Clause`, `Apache-2.0 WITH LLVM-exception`, `AGPL-3.0`, `GPL-3.0` | **Hard error.** Exact match. |
| `weights_dataset_license` deny values (`non-commercial`, `nc-4.0`, `cc-by-nc`, `research`, `research-only`, `academic`, `unknown`, `proprietary`) | **Hard error.** Case-insensitive substring match. The only way through is an exact `id` and value pair in `CLEARED_DATASETS`, added in code after the owner clears those weights and an ADR records it; a manifest field cannot do it. |
| Missing `license` or `weights_dataset_license` on any entry | **Warning** by default; **error** under `--strict`. |
| A file under the models directory that no artifact `path` names (exempt: `models-manifest.json`, `.gitkeep`, `<artifact>.sha256` sidecars of listed artifacts); every file name is also checked against the face-recognition denylist | **Hard error.** The directory is the manifest's own by default; `--models-dir <path>` points the scan at downloaded weights. |

There is no exemption for generator intermediates. `tools/models/gen_dinov2_hailo.py`
writes the build-only `models/dinov2_s_224_hailo_src.onnx` (gitignored, not
shipped), and a default run over a developer's `models/` will name it as unlisted:
delete it, or audit a release pack with `--models-dir`. The scan cannot tell a
developer's folder from a pack, and a pack that carries an unlisted ONNX is the
accident the rule catches. The `shipping_manifest_is_clean` unit test audits the
manifest and the git-tracked contents of `models/` only, so local files never
decide `cargo test`.

Exits non-zero on any error (or warning under `--strict`).

### CI integration

```yaml
- name: check models
  run: cargo xtask check-models
```

CI does not run `--strict` yet. The `yolo_world_v2_s` and `yoloe26_s` entries
carry `license: AGPL-3.0` (Ultralytics' published checkpoints) but no
`weights_dataset_license`: their training-data terms await a separate decision.
So they produce missing-field warnings, which `--strict` would turn into
failures. Every other rule fails without `--strict`. Switch CI to `--strict`
once those entries carry a `weights_dataset_license`. The
`system-libs` job adds `--models-dir <path>` to audit the downloaded weights.

## `cargo xtask check-span-cardinality`

Scans `crates/**/*.rs` for forbidden field keys inside `tracing` event and
span macros (`trace!` .. `error!`, `event!`, `span!`, `*_span!`) and inside
`#[instrument(fields(...))]`. Spans reach the cloud through the `TraceLayer`
and the OTLP exporter, and [`../AGENTS.md`](../AGENTS.md) rule 6 keeps camera
credentials and RTSP / sink locations on the box, so these keys are blocked at
the source.

| Key | Why |
| --- | --- |
| `password`, `secret`, `token`, `api_key`, `credential`, `credentials` | Credential leak. Same names the engine's diagnostics redactor treats as secret. |
| `url`, `endpoint` | A camera's `ingest.url` is stored with `user:pass@` userinfo and was being logged under `url`; ONVIF and sink `endpoint`s are customer infrastructure. |
| `request_id`, `frame_id`, `trace_id` | One fresh value per request or frame: unbounded cardinality as an exported span attribute. |

Matched forms: `key = expr`, `key = %expr`, `key = ?expr`, `"key" = expr`,
and the shorthand `key,`. Dotted keys match on the last segment. An event
macro may also take its fields as a braced group before the message
(`info!({token = %t}, "msg")`, `event!(Level::INFO, {token = %t}, "msg")`);
the group is split into fields and checked like bare ones (span macros do not
accept that form). In an event macro everything after the first string literal
is the message and is not inspected; in a span macro that string is the span
name and fields follow it.

A value rule backs the key list: the camera URL can come back under another key
(`rtsp_url = %cam.ingest.url`) or as a message argument
(`info!("connecting to {}", cam.ingest.url)`). Inside the same macro forms, any
argument whose expression contains `ingest.url` is flagged under the key
`ingest.url` (field values, message format arguments, and nested non-tracing
macros such as `format!`; text in string literals and comments is ignored).

Limits: the gate matches names and that one value shape, not secrets. Another
secret logged under a key that is not in the table above is not caught, nor is
a credential bound to a local and logged as `x = %local`. Suffix matching was
rejected on purpose, because it would flag `profile_token` (an ONVIF profile
name). Also not covered: `Span::record("key", ..)` and the implicit argument
capture of a bare `#[instrument]`.

Prints `file:line:key` for each violation and exits non-zero. To allow a
site, put a comment containing `allow: span-cardinality <key>` and a specific
reason on the violation's line or the line directly above it. The marker must
name the key it excuses (`ingest.url` for the value rule); a bare marker, or a
marker for a different key, suppresses nothing:

```rust
// allow: span-cardinality trace_id (root frame.lifecycle span only)
trace_id = %trace_id,
```

### CI integration

```yaml
- name: check span cardinality
  run: cargo xtask check-span-cardinality
```

## `cargo xtask detector-eval`

Runs the engine's closed-vocabulary detector session (`YoloOrtDetector`, the
`yolo26<size>_<W>x<H>.onnx` for `--shape` and `--size`, `n` by default or `s`
for the small model of SPEC-227) over a labelled frame set and prints
precision and recall per label (SPEC-226). The frame set is private: pass it by
path and never commit it.

```sh
ORT_DYLIB_PATH=/path/to/libonnxruntime.so \
  cargo xtask detector-eval --dataset /path/to/frames --shape 512x288 \
  [--size n|s] [--rule-threshold 0.6] [--models models] [--report out.json]
```

`<dataset>/annotations.json` is COCO: `images` (`id`, `file_name` relative to
the dataset; JPEG or PNG; optional `width` and `height`, which must match the
decoded frame), `categories` (`id`, `name`) and `annotations`
(`image_id`, `category_id`, `bbox` as `[x, y, width, height]` in the frame's
pixels). Category names are the engine's domain labels (`person`,
`vehicle.car`, `vehicle.truck`, ...); any other name gets a row with no
matches. Frames must be 16:9, as the supervisor frames the detector sees in
the engine are; another shape is refused rather than squashed.

- A detection matches the unmatched label of the same group with the highest
  intersection over union, at least 0.5, highest score first. Every
  `vehicle.*` label is one group for matching, and figures stay per label: a
  `vehicle.car` detection on a `vehicle.truck` label is a hit in both rows. A
  second detection on a matched label is a false box.
- Figures are given at the detector's own threshold and at `--rule-threshold`
  (between the detector threshold and 1), and again for boxes under 32 pixels high: small recall over small labels,
  small precision over small detections.
- The same figures go to `--report` (default
  `<dataset>/detector-eval-<W>x<H>.json`, `-s.json` for `--size s`); the
  report names the `model` it ran.

The command rebuilds xtask in release mode with its `ort` feature, which stays off by default
so workspace builds never pull in ONNX Runtime. Tests run the matching and the
arithmetic over the synthetic fixture in `tests/fixtures/detector-eval/`
(hand-written boxes and detections, no frames).

## `cargo xtask detector-compare`

Runs the same frames through the engine's detector on an accelerator and on the
CPU, compares every detection, then times the accelerator (SPEC-289). It decides
whether a backend may run a model, so it refuses to guess: no part of the model
may fall back to the CPU, and a run that compared nothing fails.

```sh
ORT_DYLIB_PATH=/path/to/libonnxruntime.so \
  cargo run --release --locked -p xtask --features openvino -- detector-compare \
  --frames /path/to/frames --shape 512x288 --size s --device npu \
  [--models models] [--seconds 20] [--report out.json]
```

- `--frames` is a private directory of 16:9 JPEG or PNG files; the output names
  none of them.
- A CPU detection and a device detection pair when their labels are equal.
  Partners within both limits pair first, highest scores down; the rest pair by
  overlap. Every pair needs scores within 0.05 and an overlap of at least
  0.9, and every detection at the detector threshold or above needs a partner.
  Both sides run 0.05 below the threshold, so one that slips just under it on one
  side is judged by its score. A pass needs at least 50 pairs.
  The report lists the first 50 differences.
- The timing covers the whole `detect` call, preprocessing and decoding included:
  median, 95th percentile and frames a second back to back. On an Intel NPU
  it also reads the driver's busy time, and a run that left the NPU idle fails.
- The report lists the kernel and the runtime and driver libraries that were
  loaded, whose file names carry their versions. Record the NPU driver package
  version beside it.
- The exit code is non-zero when the comparison fails. Add a shape to `PASSED` in
  `crates/nexus-inference/src/npu_small.rs` only after a pass on that NPU
  generation, with the report recorded in SPEC-289.
