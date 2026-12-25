"""Harvest training plate crops for SPEC-251 from recorded clips with a plate localiser.

Clips live under the private data folder as `clips/<site>/<camera>/...`. One frame per second
is fitted into the 1536x864 analysis frame and localised; for every box at least 80 px wide
the harvest writes the crop from the full-resolution frame to `crops/<crop_id>.jpg`, the
analysis frame to `frames/`, and a row to `crops.csv` (box in analysis-frame pixels). Rows
already in `crops.csv` and their columns are kept; a rerun over the same clip adds none.

    python tools/models/plate_harvest.py --data <data> --localiser <onnx> --clips <subfolder>
"""

import argparse
import csv
import hashlib
import os
from functools import partial

import cv2

import plate_models as pm

MIN_WIDTH = 80
COLUMNS = ["crop_id", "site", "camera", "clip", "t", "frame", "x1", "y1", "x2", "y2", "score"]
VIDEO = {".mp4", ".mkv", ".avi", ".mov"}


def append_rows(path, new):
    """Append rows to a CSV, keeping its existing rows and columns; written whole and swapped in."""
    rows, cols = [], []
    if path.exists():
        with open(path, newline="") as f:
            r = csv.DictReader(f)
            rows, cols = list(r), list(r.fieldnames or [])
    cols += [c for c in COLUMNS if c not in cols]
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", newline="") as f:
        w = csv.DictWriter(f, cols, restval="")
        w.writeheader()
        w.writerows(rows + new)
    os.replace(tmp, path)


def harvest_clip(data, clip, locate):
    """Harvest one clip under `<data>/clips`; `locate(analysis_frame)` gives boxes with scores.
    Returns the number of rows added."""
    rel = clip.relative_to(data / "clips").as_posix()
    site, camera = rel.split("/")[:2]
    # Ids come from the clip path and the second, so a rerun finds its own rows.
    key = hashlib.sha1(rel.encode()).hexdigest()[:12]
    csv_path = data / "crops.csv"
    seen = set()
    if csv_path.exists():
        with open(csv_path, newline="") as f:
            seen = {r.get("crop_id") for r in csv.DictReader(f)}
    (data / "crops").mkdir(exist_ok=True)
    (data / "frames").mkdir(exist_ok=True)
    cap = cv2.VideoCapture(str(clip))
    step = max(1, round(cap.get(cv2.CAP_PROP_FPS) or 1))
    new, fi = [], -1
    while cap.grab():
        fi += 1
        if fi % step:
            continue
        ok, frame = cap.retrieve()
        if not ok:
            break
        t = fi // step
        img, s, ox, oy = pm.analysis_frame(frame)
        frame_name = f"{key}-{t:05d}.jpg"
        h, w = frame.shape[:2]
        for i, box in enumerate(b for b in locate(img) if b[2] - b[0] >= MIN_WIDTH):
            crop_id = f"{key}-{t:05d}-{i}"
            if crop_id in seen:
                continue
            x1, y1, x2, y2 = pm.to_full(box, s, ox, oy)
            crop = frame[max(0, round(y1)) : min(h, round(y2)), max(0, round(x1)) : min(w, round(x2))]
            if crop.size == 0:
                continue
            cv2.imwrite(str(data / "crops" / f"{crop_id}.jpg"), crop)
            cv2.imwrite(str(data / "frames" / frame_name), img)
            x1, y1, x2, y2, score = box
            new.append(
                dict(
                    crop_id=crop_id, site=site, camera=camera, clip=rel, t=t, frame=frame_name,
                    x1=round(x1), y1=round(y1), x2=round(x2), y2=round(y2), score=round(score, 4),
                )
            )
    cap.release()
    if new:
        append_rows(csv_path, new)
    return len(new)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True, help="private data folder, outside this checkout")
    ap.add_argument("--localiser", required=True, help="plate localiser ONNX file")
    ap.add_argument("--clips", required=True, help="subfolder of <data>/clips to harvest")
    args = ap.parse_args()
    data = pm.outside_repo(args.data)
    folder = data / "clips" / args.clips
    if not folder.is_dir():
        raise SystemExit(f"no clip folder {folder}")
    import onnxruntime as ort

    session = ort.InferenceSession(args.localiser, providers=["CPUExecutionProvider"])
    for clip in sorted(p for p in folder.rglob("*") if p.suffix.lower() in VIDEO):
        print(f"{clip.relative_to(data / 'clips')}: {harvest_clip(data, clip, partial(pm.locate, session))} crops")


if __name__ == "__main__":
    main()
