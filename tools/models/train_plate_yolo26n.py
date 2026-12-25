#!/usr/bin/env python3
"""Train the one-class plate localiser from the published yolo26n checkpoint (SPEC-251).

Builds a detection set from `<data>/crops.csv` and `<data>/frames/`: a frame keeps its
`part=train` boxes that have a plate; a frame holding any `excluded` box is left out whole.
A tenth of the folded plates is held out for validation, by frame, so no folded plate is on
both sides; a frame that mixes the two is left out. Trains at 1536 wide in the frames'
16:9 shape, exports a static 1536x864 ONNX with the end-to-end head (not cut) into `--out`,
and writes `<out>/train_run.json`. Never reads passes.csv.

Every file the training library writes or downloads lands under `--out`.

    python tools/models/train_plate_yolo26n.py --data <data> --out <out> [--device <name>]
"""

import argparse
import hashlib
import json
import os
import shutil
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plate-labeler"))
import plates  # noqa: E402
from gen_yolo26n import MAX_DET, sha256_file  # noqa: E402
from plate_models import outside_repo  # noqa: E402

FRAME_W, FRAME_H = 1536, 864
STEM = "yolo26n"  # the published checkpoint, named as gen_yolo26n.py names it
OPSET = 12  # as gen_yolo26n.py
ONNX_NAME = f"plate_{STEM}_{FRAME_W}x{FRAME_H}.onnx"


def held_out(folded):
    return int(hashlib.sha256(folded.encode()).hexdigest(), 16) % 10 == 0


def label_line(r):
    x1, y1, x2, y2 = (float(r[k]) for k in ("x1", "y1", "x2", "y2"))
    vals = ((x1 + x2) / 2 / FRAME_W, (y1 + y2) / 2 / FRAME_H, (x2 - x1) / FRAME_W, (y2 - y1) / FRAME_H)
    return "0 " + " ".join(f"{min(max(v, 0.0), 1.0):.6f}" for v in vals)


def build_dataset(data, dest):
    """Write the detection set under `dest` from `data`; return the counts for train_run.json."""
    by_frame = defaultdict(list)
    for r in plates.read_rows(data / "crops.csv")[1]:
        by_frame[r["frame"]].append(r)
    if dest.exists():
        shutil.rmtree(dest)  # a frame left from an earlier build could sit on the wrong side
    for kind in ("images", "labels"):
        for split in ("train", "val"):
            (dest / kind / split).mkdir(parents=True)

    counts = {"train_frames": 0, "val_frames": 0, "boxes": 0}
    left_out = {"excluded": 0, "no_plate": 0, "mixed": 0}
    kept_plates = set()
    for frame, rows in sorted(by_frame.items()):
        if any(r.get("part") == "excluded" for r in rows):
            left_out["excluded"] += 1
            continue
        boxes = [r for r in rows if r.get("part") == "train" and plates.fold(r.get("plate"))]
        if not boxes:
            left_out["no_plate"] += 1
            continue
        sides = {held_out(plates.fold(r["plate"])) for r in boxes}
        if len(sides) > 1:
            left_out["mixed"] += 1
            continue
        split = "val" if sides.pop() else "train"
        src, img = data / "frames" / frame, dest / "images" / split / frame
        try:
            os.link(src, img)
        except OSError:
            shutil.copy2(src, img)
        (dest / "labels" / split / Path(frame).with_suffix(".txt").name).write_text(
            "".join(label_line(r) + "\n" for r in boxes))
        counts[f"{split}_frames"] += 1
        counts["boxes"] += len(boxes)
        kept_plates |= {plates.fold(r["plate"]) for r in boxes}

    # JSON is valid YAML and quotes any path safely.
    (dest / "data.yaml").write_text(json.dumps(
        {"path": str(dest), "train": "images/train", "val": "images/val", "names": ["plate"]}) + "\n")
    return {**counts, "plates": len(kept_plates), "left_out": left_out}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--data", required=True, type=Path, help="private data folder, outside every checkout")
    ap.add_argument("--out", required=True, type=Path, help="private output folder, outside every checkout")
    ap.add_argument("--device", help="training device, e.g. cpu, mps or 0 (default: the library picks)")
    args = ap.parse_args(argv)
    data, out = outside_repo(args.data), outside_repo(args.out)
    problems = plates.check_split(data)
    if problems:
        raise SystemExit(f"{len(problems)} split problems, e.g. " + "; ".join(problems[:5])
                         + ". Run plates.py split again with the same arguments, then check-split.")
    out.mkdir(parents=True, exist_ok=True)

    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    counts = build_dataset(data, out / "dataset")
    print(f"[train_plate_yolo26n] {counts}")
    if not counts["train_frames"] or not counts["val_frames"]:
        raise SystemExit("need at least one training and one validation frame")

    # Read at import: keeps the library's settings and fonts under --out.
    os.environ["YOLO_CONFIG_DIR"] = str(out / "config")
    import ultralytics
    from ultralytics import YOLO

    # Anything the library writes by relative path (downloads, caches) lands under --out, not in a checkout.
    os.chdir(out)
    model = YOLO(str(out / f"{STEM}.pt"))  # downloaded to this path when absent
    # rect batches keep the 16:9 frames at 1536x864 instead of a 1536 square.
    model.train(data=str(out / "dataset" / "data.yaml"), imgsz=FRAME_W, rect=True, device=args.device,
                project=str(out / "runs"), name="train", exist_ok=True)
    device = str(model.trainer.device)

    best = YOLO(str(model.trainer.best))
    # ultralytics takes imgsz as [height, width]; nms=False keeps the end-to-end head, as gen_yolo26n.py.
    exported = best.export(format="onnx", dynamic=False, opset=OPSET, imgsz=[FRAME_H, FRAME_W],
                           nms=False, max_det=MAX_DET)
    onnx_path = out / ONNX_NAME
    os.replace(exported, onnx_path)

    run = {"started_utc": started.isoformat(), "wall_seconds": round(time.monotonic() - t0, 1),
           "device": device, **counts, "ultralytics": ultralytics.__version__,
           "onnx": ONNX_NAME, "onnx_sha256": sha256_file(onnx_path)}
    (out / "train_run.json").write_text(json.dumps(run, indent=2) + "\n")
    print(f"[train_plate_yolo26n] wrote {onnx_path} and train_run.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
