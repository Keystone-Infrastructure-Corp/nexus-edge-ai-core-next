#!/usr/bin/env python3
"""
Generate the OSNet-AIN x1.0 256x128 re-id ONNX that `nexus-reid` loads for
model id `osnet-ain-x1.0-v1`.

The weights are NOT in this repo, its releases or its model packs, and there is
no manifest entry: they were trained on a research-only dataset. You supply the
checkpoint and the two torchreid model files yourself, and the output is for the
core you copy it to.

    source .venv-modelgen/bin/activate
    python tools/models/gen_osnet.py \\
        --torchreid <dir with osnet.py and osnet_ain.py> \\
        --weights <dir with the osnet_ain_x1_0_msmt17* checkpoint>

osnet_ain.py is executed: take it from a source you trust, and read it first.

Output:
    models/osnet_ain_x1_0_256x128.onnx         (git-ignored, FP32)
    models/osnet_ain_x1_0_256x128.onnx.sha256

The batch axis is static at 1, as in gen_dinov2.py: the engine submits one crop
at a time, and the Intel NPU plugin needs a static shape.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "tools" / "reid-eval"))
import export_osnet as E  # noqa: E402  (the allowlisted checkpoint loader lives there)

DEFAULT_OUTPUT = REPO_ROOT / "models" / "osnet_ain_x1_0_256x128.onnx"
INPUT_SHAPE = (1, 3, 256, 128)
OUTPUT_SHAPE = (1, 512)


def main() -> int:
    ap = argparse.ArgumentParser(description="Export OSNet-AIN x1.0 256x128 ONNX for nexus-reid")
    ap.add_argument("--torchreid", required=True, type=Path, help="folder with osnet.py and osnet_ain.py")
    ap.add_argument("--weights", required=True, type=Path, help="folder with the osnet_ain_x1_0_msmt17* checkpoint")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUTPUT)
    args = ap.parse_args()

    checkpoint = E.pick_checkpoint(args.weights, "osnet_ain_x1_0", "osnet_ain_x1_0_msmt17*")
    if checkpoint is None:
        raise SystemExit(f"no osnet_ain_x1_0_msmt17* checkpoint in {args.weights}")

    import numpy as np
    import onnx
    import onnxruntime as ort
    import torch

    model = E.load_mod(args.torchreid, "osnet_ain").osnet_ain_x1_0(num_classes=1, pretrained=False, loss="softmax")
    ck = torch.load(checkpoint, map_location="cpu", weights_only=False, pickle_module=E.SAFE)
    state = {k.removeprefix("module."): v for k, v in ck.get("state_dict", ck).items() if "classifier" not in k}
    missing, unexpected = model.load_state_dict(state, strict=False)
    if unexpected or any("classifier" not in k for k in missing):
        raise SystemExit(f"checkpoint does not fit the model: missing {missing}, unexpected {unexpected}")
    model.eval()

    x = torch.randn(*INPUT_SHAPE)
    with torch.no_grad():
        want = model(x).numpy()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    part = args.out.with_name(args.out.name + ".part")  # renamed only once it passes the checks
    torch.onnx.export(model, x, str(part), input_names=["images"], output_names=["embedding"],
                      opset_version=17, dynamo=False)
    onnx.checker.check_model(onnx.load(str(part)))

    session = ort.InferenceSession(str(part), providers=["CPUExecutionProvider"])
    shape = tuple(session.get_inputs()[0].shape)
    got = session.run(None, {"images": x.numpy()})[0]
    if shape != INPUT_SHAPE or got.shape != OUTPUT_SHAPE or not np.allclose(got, want, atol=1e-3):
        part.unlink()
        raise SystemExit(f"export check failed: input {shape}, output {got.shape}, "
                         f"largest difference {np.abs(got - want).max() if got.shape == want.shape else 'n/a'}")

    part.replace(args.out)
    sha = hashlib.sha256(args.out.read_bytes()).hexdigest()
    args.out.with_name(args.out.name + ".sha256").write_text(f"{sha}  {args.out.name}\n")
    print(f"wrote {args.out} ({args.out.stat().st_size / 1e6:.1f} MB), sha256 {sha}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
