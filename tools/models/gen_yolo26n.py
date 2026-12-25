#!/usr/bin/env python3
"""
Generate the closed-vocab YOLO26 ONNX detectors that power M1's
`YoloOrtDetector`: nano (`--size n`, the default) or small (`--size s`,
SPEC-227, selected per config with `ModelConfig.size`). The engine ships STATIC-shape exports on the native
16:9 ladder — `yolo26n_512x288.onnx`, `yolo26n_1024x576.onnx`,
`yolo26n_1536x864.onnx` — one per supported
input shape (matched to per-profile defaults and the per-camera shape
override). Every shape is exact 16:9 with both dimensions multiples of
32 (W=512k, H=288k), so the detector no longer stretches the 16:9
supervisor frame into a square tensor. See
`docs/edge-core/M_NATIVE_ASPECT.md` in the cloud-console repo.

Static shapes are mandatory for the Intel NPU plugin (which silently
falls back to CPU on dynamic-shape models) and let the OpenVINO blob
cache hit on every subsequent boot. The legacy `yolo26n_dynamic.onnx`
dynamic export is retired.

Run from the workspace root with the model-gen venv active:

    source .venv-modelgen/bin/activate
    # Generate all three static models in one ultralytics session
    # (saves ~30s of import + checkpoint-load overhead vs. 4 invocations):
    python tools/models/gen_yolo26n.py --all-static
    # …or one at a time:
    python tools/models/gen_yolo26n.py --static --shape 512x288
    python tools/models/gen_yolo26n.py --static --shape 1024x576
    python tools/models/gen_yolo26n.py --static --shape 1536x864
    # The small model, same ladder, same parity check:
    python tools/models/gen_yolo26n.py --size s --all-static

Each invocation patches the matching `artifacts[].sha256` entry in
`models/models-manifest.json` so the engine's load-time checksum
verification (when wired) sees fresh values.

Each export is cut before the YOLO26 selection tail (TopK, Div, Mod,
Gather) so the engine runs that tail on the CPU (SPEC-118, SPEC-119). The
script writes a cut file only after it has checked the output shape and
proved parity with the uncut graph on public sample images.

Outputs:
    models/yolo26n_512x288.onnx    (1×3×288×512, image input → [1,A,84])
    models/yolo26n_1024x576.onnx
    models/yolo26n_1536x864.onnx
    models/yolo26s_<W>x<H>.onnx    (--size s, same three shapes)

where A = W/8·H/8 + W/16·H/16 + W/32·H/32 anchors and each row is
x1,y1,x2,y2 in input pixels followed by 80 post-sigmoid class scores.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
MODELS_DIR = REPO_ROOT / "models"
# Pre-TopK tensor [1, A, 4 + 80]: the input of the YOLO26 selection tail.
CUT_TENSOR = "/model.23/Transpose_output_0"
MAX_DET = 300
PARITY_ATOL = 1e-5
# Native 16:9 ladder: exact 16:9 ∩ stride-32 (W=512k, H=288k). The only
# family that satisfies both YOLO's multiple-of-32 rule and exact 16:9.
STATIC_SHAPES = ((512, 288), (1024, 576), (1536, 864))


def parse_shape(text: str) -> tuple[int, int]:
    """Parse a `WxH` shape string (e.g. "512x288") into `(w, h)`."""

    try:
        w_str, h_str = text.lower().split("x", 1)
        return int(w_str), int(h_str)
    except (ValueError, AttributeError):
        raise argparse.ArgumentTypeError(
            f"invalid --shape {text!r}; expected WxH like 512x288"
        )


def static_output_for(size: str, w: int, h: int) -> Path:
    """Where the static-mode export writes the per-shape ONNX."""

    return MODELS_DIR / static_artifact_path(size, w, h)


def static_artifact_path(size: str, w: int, h: int) -> str:
    """The `path` field in `models-manifest.json` for this size and shape."""

    return f"yolo26{size}_{w}x{h}.onnx"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def update_manifest_sha(model_id: str, artifact_path: str, new_sha: str) -> None:
    """Patch the on-disk sha256 for one artifact in `models-manifest.json`.

    Idempotent — leaves the file untouched (and the file's mtime intact)
    if the sha already matches what we just computed.
    """

    manifest_path = MODELS_DIR / "models-manifest.json"
    if not manifest_path.exists():
        print(f"[gen_yolo26n] no manifest at {manifest_path}, skipping sha update")
        return
    manifest = json.loads(manifest_path.read_text())
    for model in manifest.get("models", []):
        if model.get("id") != model_id:
            continue
        for art in model.get("artifacts", []):
            if art.get("path") != artifact_path:
                continue
            if art.get("sha256") == new_sha:
                print(f"[gen_yolo26n] manifest sha already current ({new_sha[:12]}…)")
                return
            art["sha256"] = new_sha
            manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
            print(f"[gen_yolo26n] manifest sha updated → {new_sha[:12]}…")
            return
    print(f"[gen_yolo26n] no manifest entry matched (id={model_id} path={artifact_path})")


def anchor_count(w: int, h: int) -> int:
    """Anchors over the stride 8/16/32 grids."""

    return sum((w // s) * (h // s) for s in (8, 16, 32))


def cut_graph(src: Path, dst: Path, tensor: str = CUT_TENSOR) -> None:
    """Keep the graph input, take `tensor` as the only output."""

    import onnx  # type: ignore
    from onnx.utils import extract_model  # type: ignore

    inputs = [i.name for i in onnx.load(str(src)).graph.input]
    extract_model(str(src), str(dst), inputs, [tensor])
    onnx.checker.check_model(str(dst))
    print(f"[gen_yolo26n] onnx.checker ok: {dst.name}")


def numpy_tail(pre):
    """The YOLO26 selection tail on one image's [A, 4 + nc] tensor → [MAX_DET, 6].

    Mirrors the end2end graph: top anchors by max class score, then top
    anchor×class pairs among them, then each pair's box.
    """

    import numpy as np  # type: ignore

    boxes, scores = pre[:, :4], pre[:, 4:]
    nc = scores.shape[1]
    anchors = np.argsort(-scores.max(axis=1), kind="stable")[:MAX_DET]
    flat = scores[anchors].ravel()
    pairs = np.argsort(-flat, kind="stable")[:MAX_DET]
    picked = anchors[pairs // nc]
    return np.concatenate(
        [boxes[picked], flat[pairs, None], (pairs % nc)[:, None].astype(np.float32)],
        axis=1,
    )


def sample_images(w: int, h: int):
    """Public sample images bundled with ultralytics, as 1×3×H×W RGB in [0, 1]."""

    import cv2  # type: ignore
    import numpy as np  # type: ignore
    from ultralytics.utils import ASSETS  # type: ignore

    for name in ("bus.jpg", "zidane.jpg"):
        bgr = cv2.imread(str(ASSETS / name))
        if bgr is None:
            raise FileNotFoundError(ASSETS / name)
        rgb = cv2.cvtColor(cv2.resize(bgr, (w, h)), cv2.COLOR_BGR2RGB)
        yield name, (rgb.transpose(2, 0, 1)[None].astype(np.float32) / 255.0)


def verify_cut(uncut: Path, cut: Path, *, w: int, h: int, tail=numpy_tail) -> str | None:
    """Return an error unless the cut output is [1, A, 84] and `tail` of it equals
    the uncut `output0` within PARITY_ATOL on every sample image."""

    import numpy as np  # type: ignore
    import onnxruntime as ort  # type: ignore

    want = (1, anchor_count(w, h), 84)
    providers = ["CPUExecutionProvider"]
    full = ort.InferenceSession(str(uncut), providers=providers)
    part = ort.InferenceSession(str(cut), providers=providers)
    in_name = full.get_inputs()[0].name
    for name, x in sample_images(w, h):
        ref = full.run(["output0"], {in_name: x})[0][0]
        pre = part.run(None, {in_name: x})[0]
        if pre.shape != want:
            return f"{w}x{h} cut output shape {pre.shape}, expected {want}"
        diff = float(np.abs(tail(pre[0]) - ref).max())
        print(f"[gen_yolo26n] {w}x{h} anchors={want[1]} {name} parity max|Δ|={diff:.3g}")
        if not diff <= PARITY_ATOL:
            return f"{w}x{h} parity failed on {name}: max|Δ|={diff:.3g} > {PARITY_ATOL}"
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description="Export yolo26n/yolo26s ONNX (static shapes)")
    parser.add_argument(
        "--size",
        choices=("n", "s"),
        default="n",
        help="Model size: n (nano, default) or s (small, SPEC-227).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help=(
            "Override the output ONNX path. Default: "
            "models/yolo26<size>_<W>x<H>.onnx."
        ),
    )
    parser.add_argument(
        "--shape",
        type=parse_shape,
        default=(512, 288),
        help="Input shape as WxH (default 512x288). Static mode pins to this. "
        "Must be a native-16:9 ladder rung: 512x288 | 1024x576 | 1536x864.",
    )
    parser.add_argument(
        "--opset",
        type=int,
        default=12,
        help="ONNX opset version (default 12, matches the v1 ORT 1.18 pin).",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--static",
        action="store_true",
        help="Export a single static-shape ONNX (1x3xHxW). Required for "
        "the Intel NPU plugin and for OpenVINO blob caching to hit.",
    )
    mode.add_argument(
        "--all-static",
        action="store_true",
        help="Generate all four static-shape ONNXs in one ultralytics session: "
        + ", ".join(f"{w}x{h}" for w, h in STATIC_SHAPES)
        + ". Saves the import + checkpoint load overhead vs. four separate invocations.",
    )
    args = parser.parse_args()

    # Default mode if none requested: --all-static. Matches what the release
    # workflow expects to find uploaded against a tag.
    if not (args.static or args.all_static):
        args.all_static = True

    try:
        from ultralytics import YOLO  # type: ignore
    except ImportError:
        print("[gen_yolo26n] ultralytics not installed.")
        print("[gen_yolo26n]   pip install -r tools/models/requirements.txt")
        return 1

    stem = f"yolo26{args.size}"
    print(f"[gen_yolo26n] loading {stem} checkpoint")
    try:
        model = YOLO(f"{stem}.pt")
    except Exception as ex:  # noqa: BLE001
        print(f"[gen_yolo26n] ERROR: checkpoint load failed: {ex}")
        return 1

    shapes: list[tuple[int, int]]
    if args.all_static:
        shapes = list(STATIC_SHAPES)
    else:  # args.static
        shapes = [args.shape]

    for w, h in shapes:
        output = args.output if (args.output and not args.all_static) else static_output_for(args.size, w, h)
        rc = export_one(
            model,
            stem=stem,
            w=w,
            h=h,
            opset=args.opset,
            output=output,
            manifest_artifact=static_artifact_path(args.size, w, h),
        )
        if rc != 0:
            return rc

    return 0


def export_one(
    model,
    *,
    stem: str,
    w: int,
    h: int,
    opset: int,
    output: Path,
    manifest_artifact: str,
) -> int:
    """Run one ultralytics export → cut → verify → replace `output` → patch manifest sha."""

    output.parent.mkdir(parents=True, exist_ok=True)
    shape = f"1x3x{h}x{w}"
    print(f"[gen_yolo26n] exporting ({shape}, opset={opset}) → {output}")

    try:
        # ultralytics takes imgsz as [height, width] — height first.
        model.export(
            format="onnx",
            dynamic=False,
            opset=opset,
            imgsz=[h, w],
            # The NMS-free end2end head (`output0` [1, MAX_DET, 6]) is the parity
            # reference; later ultralytics 8.4 releases export the raw head and
            # 1000 detections unless asked. Both values were the old defaults.
            nms=False,
            max_det=MAX_DET,
        )
    except Exception as ex:  # noqa: BLE001
        print(f"[gen_yolo26n] ERROR: export failed: {ex}")
        return 1

    # ultralytics writes `<stem>.onnx` to the current working directory
    # (or next to the source .pt). Sweep both spots.
    candidates = [
        Path.cwd() / f"{stem}.onnx",
        REPO_ROOT / f"{stem}.onnx",
        MODELS_DIR / f"{stem}.onnx",
    ]
    src = next((p for p in candidates if p.is_file()), None)
    if src is None:
        print(f"[gen_yolo26n] ERROR: exported file not found in {candidates}")
        return 1
    # The uncut export is only the parity reference; the cut file replaces
    # `output` only after both checks pass.
    tmp = output.with_name(output.stem + ".cut.tmp.onnx")
    try:
        cut_graph(src, tmp)
        error = verify_cut(src, tmp, w=w, h=h)
        if error:
            print(f"[gen_yolo26n] ERROR: {error}")
            return 1
        os.replace(tmp, output)
    finally:
        for p in (src, tmp):
            if p.resolve() != output.resolve():  # `--output <stem>.onnx` names the export itself
                p.unlink(missing_ok=True)
    print(f"[gen_yolo26n] wrote cut graph {output}")

    sha = sha256_file(output)
    print(f"[gen_yolo26n] sha256 {sha}")
    print(f"[gen_yolo26n] size   {output.stat().st_size / (1024 * 1024):.2f} MB")
    update_manifest_sha(stem, manifest_artifact, sha)
    print(f"[gen_yolo26n] success: {output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
