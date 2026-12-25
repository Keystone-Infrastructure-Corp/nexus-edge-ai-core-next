"""Train the CCT plate text recogniser for SPEC-251 from random weights and export it to ONNX.

Reads `<data>/crops.csv` rows with `part` = `train` and a plate (never passes.csv), cuts each
crop from its analysis frame and sends a tenth of the folded plates to validation. Writes the
crops, train.csv, val.csv, the plate and model configs, the run folder of `fast-plate-ocr train`,
the exported ONNX and train_run.json under `--out`. Training and export are the CLI of
`fast-plate-ocr` 1.1.0 (requirements-plate.txt) on the Keras `torch` backend; no published
weights are loaded.
"""

import argparse
import csv
import hashlib
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

import cv2

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plate-labeler"))
import plates  # noqa: E402
import plate_models  # noqa: E402

SLOTS = 9
PAD = "_"
PLATE_CONFIG = {
    "max_plate_slots": SLOTS,
    "alphabet": "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ" + PAD,
    "pad_char": PAD,
    "img_height": 64,
    "img_width": 128,
    "keep_aspect_ratio": False,
    "interpolation": "linear",
    "image_color_mode": "rgb",
}
# Architecture of the fast-plate-ocr project's published small CCT model config (v2), checked against 1.1.0.
MODEL_CONFIG = {
    "model": "cct",
    "rescaling": {"scale": 1 / 255, "offset": 0.0},
    "tokenizer": {
        "blocks": [
            {"layer": "Conv2D", "filters": 48, "kernel_size": 3, "strides": 1, "padding": "same", "activation": "silu", "use_bias": True},
            {"layer": "MaxBlurPooling2D", "pool_size": 2, "filter_size": 3},
            {"layer": "Conv2D", "filters": 80, "kernel_size": 3, "strides": 1, "padding": "same", "activation": "silu", "use_bias": True},
            {"layer": "Conv2D", "filters": 96, "kernel_size": 3, "strides": 1, "padding": "same", "activation": "silu", "use_bias": True},
            {"layer": "Conv2D", "filters": 112, "kernel_size": 3, "strides": 1, "padding": "same", "activation": "silu", "use_bias": True},
        ],
        "positional_emb": True,
        "patch_size": 2,
        "patch_mlp": {"layer": "MLP", "hidden_units": [112], "activation": "silu", "dropout_rate": 0.2},
    },
    "transformer_encoder": {
        "layers": 5,
        "heads": 2,
        "projection_dim": 112,
        "attention_layout": "split_projection",
        "units": [112, 112],
        "activation": "silu",
        "stochastic_depth": 0.12,
        "attention_dropout": 0.1,
        "mlp_dropout": 0.2,
        "head_mlp_dropout": 0.2,
        "token_reducer_heads": 4,
        "token_reducer_use_query_residual": True,
        "token_reducer_use_output_norm": True,
        "post_token_reducer_layers": 3,
        "region_pre_seqpool_layers": 1,
        "normalization": "dyt",
    },
}


def build_dataset(data, out):
    """Write the crops and train.csv / val.csv under `out`; return the counts for train_run.json."""
    lists = {"train": [], "val": []}
    folded, dropped = set(), 0
    (out / "crops").mkdir(parents=True, exist_ok=True)
    # One decoded frame is held: crops.csv lists a frame's crops together, and every frame at once would not fit in memory.
    held = frame = None
    for r in plates.read_rows(data / "crops.csv")[1]:
        raw = r.get("plate") or ""
        if r.get("part") != "train" or not raw:
            continue
        plate = plates.normalize(raw)
        # Anything but case differing means a character outside the alphabet.
        if not plate or len(plate) > SLOTS or plate != raw.upper():
            dropped += 1
            continue
        if r["frame"] != held:
            held, frame = r["frame"], cv2.imread(str(data / "frames" / r["frame"]))
            if frame is None:
                raise SystemExit(f"cannot read frames/{r['frame']}")
        x1, y1, x2, y2 = (round(float(r[k])) for k in ("x1", "y1", "x2", "y2"))
        name = f"crops/{r['crop_id']}.png"
        cv2.imwrite(str(out / name), frame[max(0, y1) : y2, max(0, x1) : x2])
        f = plates.fold(plate)
        folded.add(f)
        side = "val" if int(hashlib.sha256(f.encode()).hexdigest(), 16) % 10 == 0 else "train"
        lists[side].append({"image_path": name, "plate_text": plate})
    for side, rows in lists.items():
        with open(out / f"{side}.csv", "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, ["image_path", "plate_text"])
            w.writeheader()
            w.writerows(rows)
    return {"train": len(lists["train"]), "val": len(lists["val"]), "plates": len(folded), "dropped": dropped}


def write_configs(out):
    """(plate config path, model config path); JSON is valid YAML, which the package reads."""
    paths = out / "plate_config.yaml", out / "model_config.yaml"
    for path, cfg in zip(paths, (PLATE_CONFIG, MODEL_CONFIG)):
        path.write_text(json.dumps(cfg, indent=2) + "\n")
    return paths


def device_used(device):
    """The given device name, or the one Keras picks in the environment training runs in."""
    if device:
        return device
    code = "import keras; print(keras.ops.zeros(1).device)"
    done = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True,
                          env=dict(os.environ, KERAS_BACKEND="torch"))
    return done.stdout.strip().splitlines()[-1]


def train(out, device, epochs=None):
    """Train from random weights and export ONNX into `out`; returns the ONNX path.
    `epochs` None keeps the package default."""
    cli = str(Path(sys.executable).with_name("fast-plate-ocr"))
    plate_cfg, model_cfg = write_configs(out)
    env = dict(os.environ, KERAS_BACKEND="torch")
    if device:
        env["KERAS_TORCH_DEVICE"] = device
    cmd = [cli, "train", "--model-config-file", str(model_cfg), "--plate-config-file", str(plate_cfg),
           "--annotations", str(out / "train.csv"), "--val-annotations", str(out / "val.csv"),
           "--output-dir", str(out / "runs")]
    if epochs is not None:
        cmd += ["--epochs", str(epochs)]
    subprocess.run(cmd, check=True, env=env, cwd=out)
    best = sorted((out / "runs").glob("*/best.keras"))[-1]
    # Static batch: a dynamic batch forces the TorchScript exporter, which fails on MaxBlurPooling2D at 1.1.0.
    subprocess.run([cli, "export", "-m", str(best), "-f", "onnx", "--plate-config-file", str(plate_cfg),
                    "--no-dynamic-batch", "--save-dir", str(out)], check=True, env=env, cwd=out)
    return out / "best.onnx"


def main(epochs=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--data", required=True, type=Path, help="private data folder, outside every checkout")
    ap.add_argument("--out", required=True, type=Path, help="private output folder, outside every checkout")
    ap.add_argument("--device", help="Keras torch device (cpu, mps, cuda), passed as KERAS_TORCH_DEVICE: "
                    "fast-plate-ocr 1.1.0 train has no device option; unset records the device Keras picks")
    args = ap.parse_args()
    data, out = plate_models.outside_repo(args.data), plate_models.outside_repo(args.out)
    problems = plates.check_split(data)
    if problems:
        raise SystemExit(f"{len(problems)} split problems, e.g. " + "; ".join(problems[:5])
                         + ". Run plates.py split again with the same arguments, then check-split.")
    device = device_used(args.device)  # looked up first: a failure after a long run would lose the record
    out.mkdir(parents=True, exist_ok=True)
    started, t0 = datetime.now(timezone.utc), time.monotonic()
    counts = build_dataset(data, out)
    print(f"{counts['train']} train, {counts['val']} val, {counts['plates']} plates, {counts['dropped']} dropped")
    if not counts["train"] or not counts["val"]:
        raise SystemExit("training and validation both need at least one crop")
    onnx = train(out, args.device, epochs)
    run = {
        "started_utc": started.isoformat(timespec="seconds"),
        "seconds": round(time.monotonic() - t0, 1),
        "device": device,
        "train_rows": counts["train"],
        "val_rows": counts["val"],
        "plates": counts["plates"],
        "dropped": counts["dropped"],
        "fast_plate_ocr": version("fast-plate-ocr"),
        "onnx": onnx.name,
        "onnx_sha256": hashlib.sha256(onnx.read_bytes()).hexdigest(),
    }
    (out / "train_run.json").write_text(json.dumps(run, indent=2) + "\n")
    print(json.dumps(run, indent=2))


if __name__ == "__main__":
    main()
