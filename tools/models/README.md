# `tools/models/` — model generators (M3+)

Reproducible exports for every ONNX artifact the engine loads. The
artifacts themselves are gitignored (they're large binary blobs); the
scripts here are the source of truth and run inside the dedicated
`.venv-modelgen` virtualenv.

## Setup (one-time)

The model-gen toolchain is heavy (torch, ultralytics, transformers
sometimes). It lives in its own Python venv so it never collides with
the runtime Python (or with the OS Homebrew Python and PEP 668).

```bash
# Python 3.11 — torch + ultralytics ship full wheels for it; 3.14 is too new.
/opt/homebrew/opt/python@3.11/bin/python3.11 -m venv .venv-modelgen
source .venv-modelgen/bin/activate
pip install -r tools/models/requirements.txt
```

If you keep a single venv at the workspace root, that's fine — every
script in this directory is `cd`-independent and writes into the
repo's `models/` directory by absolute path.

## Generators

| Script | Output | Used by |
|---|---|---|
| `gen_yolo26n.py` | `models/yolo26n_{512x288,1024x576,1536x864}.onnx` (~10 MB each) | M1 closed-vocab detector (`YoloOrtDetector`); ships the native 16:9 ladder (M_NATIVE_ASPECT, exact 16:9 &cap; stride-32). `--all-static` is the release path. |
| `gen_yolo26n.py --size s` | `models/yolo26s_{512x288,1024x576,1536x864}.onnx` (~37 MB each) | SPEC-227 small closed-vocab detector, selected with `size = "s"` in a detector config. Same ladder, cut and parity check as nano. A core with an Intel NPU refuses the selection at a shape that has not passed `cargo xtask detector-compare`, and a Hailo core until its pack holds the small HEF. |
| `gen_yolo_world.py` | `models/yolo_world_v2_s_{512x288,1024x576,1536x864}.onnx` (~50&nbsp;MB each) | M3 open-vocab detector (`YoloWorldDetector`). Embeds the text encoder into the graph and bakes the operator-supplied prompt vocabulary as fixed text inputs. Ships the full native 16:9 ladder; `--all-static` is the release path. |
| `gen_yoloe.py` | `models/yoloe26_s_{512x288,1024x576,1536x864}.onnx` (~42&nbsp;MB each) | M3.1 text-mode YOLOE detector (`YoloeDetector`). Mirrors `gen_yolo_world.py` against the upstream `ultralytics.YOLOE` checkpoint; native 16:9 ladder, `--all-static`. |
| `gen_yoloe_visual.py` | `models/yoloe26_s_image_encoder.onnx` (~15–20 MB) | M3.1 visual-prompt encoder for `YoloeVisualDetector`. Run AFTER `gen_yoloe.py`; produces the standalone image-embedding ONNX the engine's admin upload path uses to encode reference crops. |
| `gen_yolo26n_hailo.py` | `models/yolo26n_{512x288,1024x576,1536x864}_hailo.hef` (~6&ndash;20&nbsp;MB each), or `yolo26s_*` with `--size s` | M_HAILO_EP + M_NATIVE_ASPECT — Hailo-8 quantized build of yolo26n, and of yolo26s (SPEC-290). No rectangular shape has a public Hailo Model Zoo prebuild, so **every** shape is a local DFC compile from the per-shape ONNX. |
| `gen_yolo_world_hailo.py` | `models/yolo_world_v2_s_{512x288,1024x576,1536x864}_hailo.hef` | M_HAILO_EP — Hailo-8 quantized open-vocab. Prompts must already be baked into the ONNX (see `gen_yolo_world.py`); changing the vocab requires re-running both generators. |
| `gen_yoloe_hailo.py` | `models/yoloe26_s_{512x288,1024x576,1536x864}_hailo.hef` | M_HAILO_EP — Hailo-8 quantized YOLOE. Same prompt-baking caveat as YOLO-World. |
| `gen_osnet.py` | `models/osnet_ain_x1_0_256x128.onnx` (~9 MB) | OSNet-AIN re-id model (`osnet-ain-x1.0-v1`), off by default. You supply the checkpoint and the model code to regenerate it. |
| `gen_dinov2_hailo.py` | `models/dinov2_s_224_hailo.hef` (~25&nbsp;MB) | M_HAILO_EP \u2014 Hailo-8 quantized appearance backbone. Calibrated on ImageNet-val. Re-tune the cloud linker's `COSINE_MAX` if switching the appearance pipeline to this HEF in production (int8 quant may shift cosine distances by <1%). |

Run them from the repo root with the venv active:

```bash
python tools/models/gen_yolo26n.py
python tools/models/gen_yolo_world.py --prompts models/yolo_world_default_prompts.txt
python tools/models/gen_yoloe.py --prompts tools/models/yoloe_default_prompts.txt
python tools/models/gen_yoloe_visual.py
```

Both scripts:

* are idempotent — re-running with the same args produces the same
  artifact (modulo any non-deterministic export choice in ultralytics
  itself, which we slim away with `onnxslim`),
* refresh `models/models-manifest.json` with the new sha256 so the
  engine's manifest loader (W-DETECT D5) catches a stale download,
* exit non-zero on any error so CI can wire them up later (NOT in M3
  scope — the artifacts stay gitignored and operator-built, but the
  exit-code contract is in place).

## Detector size: nano and small (SPEC-227)

The export script's helper tests are a manual check (no CI job runs them):
`python3 -m unittest tools/models/test_gen_yolo26n.py`.

`size = "s"` in a detector config loads `yolo26s_<W>x<H>.onnx` instead of
`yolo26n_<W>x<H>.onnx`. A core refuses the config, naming the file, when its
pack lacks the small file for the shape (on Hailo, `yolo26s_<W>x<H>_hailo.hef`),
and on an Intel NPU where that shape has not passed; the camera keeps its current
model either way. A Hailo chip runs one size for every camera, so a camera asking
for another is refused, and one saved earlier runs the core's size. `size` on an
ensemble member is refused: set it on a single `yolo` detector. A saved size
runs at once when boot built that size's layer at the camera's shape (the
camera restarts onto it), otherwise at the next engine restart; camera stats
report the size the camera runs as `long_distance.effective_detector_size`.

Measured inference cost on the reference Intel box (13th Gen Core i5-1340P,
integrated GPU, engine 0.1.245, model pack v9), 2026-12-25:

| Shape | Nano ms per frame (median / p95) | Small ms per frame (median / p95) | Small / Nano | Per-camera ceiling with three cameras, nano / small |
| --- | --- | --- | --- | --- |
| 512x288 | 5.1 / 9.1 | 9.0 / 14.3 | 1.8x | 65.8 / 37.2 fps |
| 1024x576 | 13.7 / 20.6 | 31.3 / 39.3 | 2.3x | 24.3 / 10.7 fps |
| 1536x864 | 34.0 / 42.5 | 96.8 / 114.7 | 2.8x | 9.8 / 3.4 fps |

How it was taken, and what it does not show:

* Each model ran on the GPU for 20 seconds after 30 warm-up runs, one
  synchronous request at a time, with the engine's own OpenVINO 2025.4.1
  libraries. The engine reaches the same libraries through ONNX Runtime's
  OpenVINO provider, which this run did not go through.
* It is inference only: no decode, scaling or tracking.
* The engine kept running its seven cameras during the run. A repeat of the
  first model at the end gave the same median (5.07 ms, then 5.06 ms).
* The three-camera column is derived, not measured through the pipeline:
  cameras share one detector session, so each of three gets at most a third
  of `1000 / median`. A camera's own `max_fps` caps it below that.
* Not yet measured: the frame rate three cameras sustain through the whole
  pipeline, the CPU provider, and precision and recall per label from
  `cargo xtask detector-eval --size n|s` (needs the labelled frame set).

## Why a separate venv?

* The runtime engine doesn't ship Python.
* The model-gen deps (torch ~2 GB, ultralytics, onnxslim) are
  developer-only and would dominate any prod image.
* Pinning Python 3.11 is the only way to get torch CPU wheels on
  macOS Apple Silicon today; Homebrew defaults to Python 3.14 which
  has no torch wheels.

## Hailo HEF compilation (M_HAILO_EP)

The `gen_*_hailo.py` generators produce Hailo-8 HEF (Hailo Executable
Format) artifacts the engine's Hailo backend (`nexus-hailo-backend`)
loads via the per-size dispatcher in
`crates/nexus-inference/src/yolo.rs::resolve_hailo_hef`. HEFs are
**operator-built artifacts** &mdash; the engine ships without them, and
hosts that don't have a Hailo-8 chip silently fall back to the ONNX
path.

### Toolchain prerequisites

| Tool | Purpose | Where to get it |
|---|---|---|
| Hailo Dataflow Compiler (DFC) | Quantize + compile ONNX &rarr; HEF. Linux x86_64 only (Ubuntu 22.04 / 24.04 LTS verified). ~5 GB install. | Free [Hailo Dev Zone account](https://hailo.ai/developer-zone/) &rarr; "Hailo AI Software Suite" / Dataflow Compiler wheel (v3.34.0 verified for the native pack; installs on Python 3.12). The `hailo_sdk_client` Python module is the entry point our scripts call. |
| `hailomz` CLI (optional) | Hailo Model Zoo wrapper with prebuilt recipes for yolo26n. | Installed alongside DFC. |
| Calibration data | int8 PTQ needs ~1024 representative samples. | COCO val2017 auto-downloaded by `gen_hailo_common.py::ensure_calibration_set`; ImageNet-val operator-provisioned at `$NEXUS_IMAGENET_VAL_DIR` (or `~/datasets/imagenet/val/`). |

**The Hailo DFC is NOT redistributable** &mdash; it requires accepting
Hailo's EULA per developer. Treat its install the same way we treat
`yolo26n.pt` (the upstream ultralytics weight): operator-only.

### Per-model compile commands

Activate the same venv used for ONNX generation, then:

```bash
# Native 16:9 ladder — no public Model Zoo prebuild at any rectangular shape,
# so every shape DFC-compiles from its per-shape ONNX. --all does 4 shapes.
python tools/models/gen_yolo26n_hailo.py --all
python tools/models/gen_yolo26n_hailo.py --size s --shape 512x288

# yolo_world: all shapes DFC-compile from the pre-baked ONNX. Re-run
# gen_yolo_world.py first if the vocab changed.
python tools/models/gen_yolo_world_hailo.py --all

# yoloe: all shapes DFC-compile. Same prompt-baking constraint as yolo_world.
python tools/models/gen_yoloe_hailo.py --all

# dinov2: 224 ViT. Uses ImageNet-val calibration.
python tools/models/gen_dinov2_hailo.py
```

Each script:

* refreshes `models/models-manifest.json` in-place: replaces the
  `PENDING_COMPILE` sentinel sha256 with the real one and drops the
  `requires_compile: true` flag,
* leaves the `_compile` metadata block intact so the recipe is
  reproducible,
* exits non-zero on any DFC error so a partial pack never gets
  uploaded.

### Per-pack release flow

After all required HEFs are built:

```bash
# Upload to the matching models-vN GitHub release.
gh release upload models-v5 \
  models/*_hailo.hef \
  models/models-manifest.json \
  --clobber
```

The engine's `release.yml` workflow tolerates missing HEFs &mdash; the
required-files check covers ONNX only &mdash; so a partial roll-out
(say, only yolo26n HEFs uploaded while the rest stay PENDING) ships a
working pack for Hailo hosts running detector-only workloads.

### Accuracy / throughput notes

* **`compiler_optimization_level`**: the shipped `.alls` files pin
  `compiler_optimization_level=max`. That runs an exhaustive multi-context
  placement search that can STALL indefinitely on a modest (e.g. 4-core)
  compile host — if "Finding the best partition to contexts..." hangs for
  many minutes, lower it to `1` (or `0`); the allocation then finishes in
  seconds. Per M_NATIVE_ASPECT D2 fps does not gate the pack, so a lower
  level is acceptable. Also stop any local `nexus-engine` first (`sudo
  systemctl stop nexus-engine`) — it can hog ~4 GB and starve the DFC into
  swap-thrash. The v5 pack was compiled at `optimization_level=2` (QAT) +
  `compiler_optimization_level=1`.
* **native 16:9 ladder** (512x288 / 1024x576 / 1536x864): all
  local DFC builds — no public Model Zoo prebuild exists at any rectangular
  shape. Most shapes exceed one Hailo-8 context and compile Multi-Context
  ("Single context flow failed: Recoverable" is normal). Per-shape fps on a
  real Hailo-8 board is TBD — fill in `M_NATIVE_ASPECT.md` "Phase 0 results"
  after `hailortcli run` on the card box.
* **yolo_world / yoloe**: open-vocab heads with ~44-class baked
  output. Throughput tracks yolo26n at the same shape.
* **dinov2-s 224 ViT**: partial Hailo-8 op coverage on transformers
  means some attention layers may fall back to CPU inside the chip
  preroll. Validate end-to-end with
  `nexus-hailo-probe --hef dinov2_s_224_hailo.hef` after compile.

### Why this is operator-only

* DFC EULA prevents redistribution. We can't bake it into CI.
* Compile is CPU-bound and slow (~5 min for the smallest shape to ~2 h
  for the biggest at `optimization_level=2` QAT); not
  GitHub-Actions-friendly even if the binary were redistributable.
* HEFs are tied to a specific DFC version; bumping requires a
  re-compile pass anyway. Pinning to operator-run keeps the release
  tooling simple.

## Plate reading (SPEC-251)

These tools measure how well a plate localiser and a plate text recogniser read plates on our
own footage, and train the candidates to compare. They are developer tools: nothing here is
linked into the engine, and Slice 0 changes no engine code.

Candidates and everything the tools produce live in a private data folder (`<data>`) and a
private output folder (`<private>`), both outside every checkout, and never go into `models/`.
`cargo xtask check-models` fails on any file in `models/` that no manifest entry names, and
Slice 0 adds no manifest entry. A winner is added to the manifest and a `models-vN` release in
Slice 1, as every shipped model is. Footage, frames, crops, labels and reports are never
committed.

### Setup

Same environment as above, plus the plate recogniser package (pinned, with its `onnx` and
`train` extras):

```bash
pip install -r tools/models/requirements.txt -r tools/models/requirements-plate.txt
```

The labelling steps use `tools/plate-labeler/requirements.txt` as that README says.

### Private data layout

The scripts here read and write these files in `<data>`; the full column table is in
`tools/plate-labeler/README.md`.

| File | Read or written by |
|---|---|
| `clips/<site>/<camera>/...` | read by `plate_harvest.py` and `plate_eval.py` (people put the clips there) |
| `crops.csv`, `crops/`, `frames/` | written by `plate_harvest.py`; `train_plate_cct.py` and `train_plate_yolo26n.py` read the `part` = `train` rows |
| `passes.csv` | read by `plate_eval.py` (only the rows of the part scored); the training scripts read it only for the split check |
| `frozen.json` | written by `plate_eval.py --freeze`, read by the test run |
| `scorings.csv` | appended to by each test run |

The training scripts write under their `--out` folder (`<private>/...`), `plate_eval.py` writes
its JSON report to `--report`, and the scripts that write refuse a path inside the checkout.

### Scripts

Plate localiser export, from the repository root. `--no-manifest` writes only the ONNX file and
needs `--output` outside the repository:

```bash
python tools/models/gen_yoloe.py --prompts tools/models/yoloe_plate_prompts.txt \
    --shape 1536x864 --no-manifest --output <private>/yoloe26_s_plate.onnx
```

Harvest training crops: finds plates in the clips under `<data>/clips/<subfolder>` at one frame
per second, keeps boxes at least 80 px wide, and adds rows to `crops.csv`. A rerun adds none.

```bash
python tools/models/plate_harvest.py --data <data> --localiser <onnx> --clips <subfolder>
```

Train the recogniser from random weights (`fast-plate-ocr`, no published weights are loaded) and
export `best.onnx` and `train_run.json` under `--out`:

```bash
python tools/models/train_plate_cct.py --data <data> --out <private>/cct [--device <name>]
```

Train the one-class localiser from the published `yolo26n` checkpoint and export a static
1536x864 ONNX (end-to-end head, not cut) and `train_run.json`:

```bash
python tools/models/train_plate_yolo26n.py --data <data> --out <private>/yolo [--device <name>]
```

Score a localiser and recogniser on the development part. `--freeze` also writes
`<data>/frozen.json`; `--yardstick` marks a run of the published weights so the report does not
count toward the exit (it cannot be frozen):

```bash
python tools/models/plate_eval.py --data <data> --part dev --localiser <onnx> \
    --recogniser <onnx> --recogniser-config <yaml> --threshold-px <100..128> \
    --min-confidence <0..1> --fps <n> --report <private>/dev.json [--freeze | --yardstick]
```

Score the test part, only from the frozen file:

```bash
python tools/models/plate_eval.py --data <data> --part test --frozen <data>/frozen.json \
    --localiser <onnx> --recogniser <onnx> --recogniser-config <yaml> --report <private>/test.json
```

Replay of the plate pipeline on the passes (SPEC-252). `frames` cuts each pass of the part at
`--fps`, fits each frame into the 1536x864 analysis frame and writes `<dir>/<pass_id>/<n>.png`,
the layout the replay tool reads. `score` joins the replay tool's reads CSV to `passes.csv` and
prints the exact share by day and by night, the confident wrong share over eligible passes and the
difference in points from the Slice 0 line of `<data>/scorings.csv`; it takes its confidence
threshold from `<data>/frozen.json`. A `--part test` scoring appends one line to `scorings.csv`
(marked `replay` in the localiser column) and a second one needs `--reason`. The replay tool also
runs a plate-list gate with an empty list beside each pass and appends `decision_kind`
(`read`, `hold_expired` or `track_end`), `decision_text`, `decision_ms` and `final_text` to
`reads.csv`; with them `score` adds the wrong-read share at a list decision (the P-05 number, at
most 2 %), the shares that ended without a read or whose decision text differs from the final one,
and the largest `decision_ms` with the share at or under 2,000. Such a `--part test` scoring is
marked `slice-4-exit` and has its own once-only rule; an older `reads.csv` scores as before. The data folder is
private and lives outside the repository, and so does every path given:

```bash
python tools/models/plate_replay.py frames --data <data> --part dev --fps <n> --out <private>/frames
python tools/models/plate_replay.py score --data <data> --part dev --reads <private>/reads.csv \
    --report <private>/replay.json
```

CPU cost of one run of a model (one recogniser run is one plate read; a pass costs this times
its reads). It needs only `numpy` and `onnxruntime`, so the file can be copied alone to the
machine to measure. One thread, random input shaped like the model's first input (dynamic
dimensions taken as 1), 30 warm-up runs and then 20 seconds; prints the median and 95th
percentile in milliseconds, the number of runs, the `onnxruntime` version and the CPU name:

```bash
python tools/models/plate_bench.py --model <onnx>
```

### Order

1. Record clips into `<data>/clips/` and list the passes in `passes.csv` (see
   `tools/plate-labeler/README.md`).
2. Label the passes in the review page.
3. `plates.py split`, then the blind second answers (`review.py blind`).
4. Export the plate localiser with `gen_yoloe.py --no-manifest`.
5. `plate_harvest.py` over the clips to find training crops.
6. `propose.py`, then the sample check and the crop review (plate-labeler).
7. `plates.py split` again with the same arguments, then `plates.py check-split` and
   `plates.py stats`, after any relabelling and before training.
8. `train_plate_cct.py` and `train_plate_yolo26n.py`. Both refuse to start while `check-split`
   reports a problem.
9. `plate_eval.py --part dev` (also a `--yardstick` run with the published weights), then the
   same with `--freeze` once the threshold and floor are chosen.
10. `plate_eval.py --part test --frozen ...`.
11. `plate_bench.py` on the recogniser, on the box whose cost is wanted.

### Rules the harness enforces

- The width threshold is between 100 and 128 px.
- The test part is scored only from the frozen file, and only if the localiser, recogniser and
  config files hash the same as when frozen.
- Each test scoring appends one line to `<data>/scorings.csv`.
- A read of a pass becomes final by `consensus` in `plate_eval.py`: only the reads of the most
  common text length are kept (a tie goes to the length with the higher summed confidence);
  each kept read casts its confidence for its character at each position; a position's winner is
  the character with the highest summed confidence, and its winning share is that sum divided by
  the number of kept reads. The read is final when the mean winning share over the positions
  reaches the `--min-confidence` floor frozen with the threshold.

### Not verified by automated tests

- Anything on real footage: the harvest, the scoring and the figures.
- The training calls of the one-class localiser (`train_plate_yolo26n.py`).
- The yardstick run with the published weights.

### Tests

```bash
python3 -m unittest tools/models/test_plate_models.py tools/models/test_plate_eval.py \
    tools/models/test_gen_yoloe.py tools/models/test_train_plate_cct.py \
    tools/models/test_train_plate_yolo26n.py
```
