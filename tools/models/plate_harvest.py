"""Harvest training plate crops for SPEC-251 from recorded clips with a plate localiser.

Clips live under the private data folder as `clips/<site>/<camera>/...`. One frame per second
is fitted into the 1536x864 analysis frame and localised; for every box at least 80 px wide
the harvest writes the crop from the full-resolution frame to `crops/<crop_id>.jpg`, the
analysis frame to `frames/`, and a row to `crops.csv` (box in analysis-frame pixels). Rows
already in `crops.csv` and their columns are kept; a rerun over the same clip adds none.

    python tools/models/plate_harvest.py --data <data> --localiser <onnx> --clips <subfolder>
"""

import argparse
import hashlib
import sys
from functools import partial
from pathlib import Path

import cv2

import plate_models as pm

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plate-labeler"))
from plates import read_rows, write_rows  # noqa: E402

MIN_WIDTH = 80
COLUMNS = ["crop_id", "site", "camera", "clip", "t", "frame", "x1", "y1", "x2", "y2", "score"]
VIDEO = {".mp4", ".mkv", ".avi", ".mov"}


def harvest_clip(data, clip, locate):
    """Harvest one clip under `<data>/clips`; `locate(analysis_frame)` gives boxes with scores.
    Returns the number of rows added."""
    rel = clip.relative_to(data / "clips").as_posix()
    parts = rel.split("/")
    if len(parts) < 3:
        raise SystemExit(f"{clip} is not under {data / 'clips'}/<site>/<camera>/")
    site, camera = parts[:2]
    # Ids come from the clip path and the sample index, so a rerun finds its own rows.
    key = hashlib.sha1(rel.encode()).hexdigest()[:12]
    csv_path = data / "crops.csv"
    cols, old = read_rows(csv_path)
    seen = {r.get("crop_id") for r in old}
    (data / "crops").mkdir(exist_ok=True)
    (data / "frames").mkdir(exist_ok=True)
    cap = cv2.VideoCapture(str(clip))
    fps = cap.get(cv2.CAP_PROP_FPS) or 1.0
    step = max(1, round(fps))
    new, fi = [], -1
    while cap.grab():
        fi += 1
        if fi % step:
            continue
        ok, frame = cap.retrieve()
        if not ok:
            break
        n = fi // step
        img, s, ox, oy = pm.analysis_frame(frame)
        frame_name = f"{key}-{n:05d}.jpg"
        h, w = frame.shape[:2]
        # The picture inside the black padding of the analysis frame.
        px1, py1 = ox, oy
        px2, py2 = pm.ANALYSIS_W - ox, pm.ANALYSIS_H - oy
        written = False
        for i, box in enumerate(locate(img)):
            x1, y1, x2, y2, score = box[:5]
            x1, y1, x2, y2 = max(x1, px1), max(y1, py1), min(x2, px2), min(y2, py2)
            if x2 - x1 < MIN_WIDTH:
                continue
            crop_id = f"{key}-{n:05d}-{i}"
            if crop_id in seen:
                continue
            fx1, fy1, fx2, fy2 = pm.to_full((x1, y1, x2, y2), s, ox, oy)
            crop = frame[max(0, round(fy1)) : min(h, round(fy2)), max(0, round(fx1)) : min(w, round(fx2))]
            if crop.size == 0:
                continue
            cv2.imwrite(str(data / "crops" / f"{crop_id}.jpg"), crop)
            if not written:
                cv2.imwrite(str(data / "frames" / frame_name), img)
                written = True
            new.append(
                dict(
                    crop_id=crop_id, site=site, camera=camera, clip=rel, t=round(fi / fps, 3), frame=frame_name,
                    x1=round(x1), y1=round(y1), x2=round(x2), y2=round(y2), score=round(score, 4),
                )
            )
    cap.release()
    if new:
        write_rows(csv_path, cols + [c for c in COLUMNS if c not in cols], old + new)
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
