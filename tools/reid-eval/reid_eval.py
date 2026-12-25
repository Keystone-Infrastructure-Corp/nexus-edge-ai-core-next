"""Measure how well person re-identification embeddings separate people on operator-recorded video.

Always (label-free): positives are the same track seen at least 2 s apart, negatives are
different tracks in the same frame.
With --labels: positives and negatives come from who was walking where, so the score is
cross-camera and same-camera recall. See README.md.
"""
import argparse
import csv
import json
import time
from collections import Counter
from pathlib import Path

import cv2
import numpy as np
import onnxruntime as ort

VIDEO_SUFFIXES = {".mp4", ".mkv", ".avi", ".mov", ".ts"}
STEP = 10  # analyse every 10th frame (3 fps for a 30 fps source)
MIN_GAP_S = 2.0  # label-free positives must be at least this far apart in time
MAX_PAIRS = 40000
SAME_CAMERA_GAP_S = 30.0  # same-camera positives must be from different clips or this far apart
MEAN = np.array([0.485, 0.456, 0.406], np.float32)
STD = np.array([0.229, 0.224, 0.225], np.float32)
DEFAULT_MODELS = Path(__file__).resolve().parent.parent.parent / "models"


# ---------------------------------------------------------------- pure scoring

def camera_of(path):
    """Camera name: the file stem up to the first double underscore, or the whole stem."""
    return Path(path).stem.split("__")[0]


def read_labels(path):
    """Rows of a CSV with header clip,start_s,end_s,person -> [(clip, start, end, person)].
    A video suffix on the clip name is dropped."""
    header = "clip,start_s,end_s,person"
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        reader.fieldnames = [h.strip() for h in reader.fieldnames or []]
        if not set(header.split(",")) <= set(reader.fieldnames):
            raise SystemExit(f"{path}: labels CSV needs the header '{header}'")
        rows = list(reader)
    clean = lambda c: Path(c).stem if Path(c).suffix.lower() in VIDEO_SUFFIXES else c
    return [(clean(r["clip"].strip()), float(r["start_s"]), float(r["end_s"]), r["person"].strip()) for r in rows]


def crop_persons(clip_names, clip, trk, ts, windows):
    """Person per crop: the person of the labelled window the crop's time is inside, else ''."""
    out = np.full(len(ts), "", dtype=object)
    for i in range(len(ts)):
        for name, start, end, person in windows:
            if clip_names[int(clip[i])] == name and start <= ts[i] <= end:
                out[i] = person
    return out


def sample_pairs(idx, allowed, rng, draws=400000):
    """Random unordered index pairs (a < b) drawn among the indices idx for which allowed(a, b)
    is True, capped at MAX_PAIRS."""
    if not len(idx):
        return np.zeros((0, 2), int)
    a, b = rng.choice(idx, draws), rng.choice(idx, draws)
    a, b = np.minimum(a, b), np.maximum(a, b)
    keep = (a != b) & allowed(a, b)
    pairs = np.unique(np.stack([a[keep], b[keep]], axis=1), axis=0)
    return pairs[rng.permutation(len(pairs))[:MAX_PAIRS]]


def labelled_pairs(person, camera, track, clip, ts, rng):
    """Cross-camera and same-camera positive/negative index pairs from person, camera, track,
    clip and time per row. Rows with person '' are ignored. A same-camera positive is two
    different tracks of one person from different clips or at least SAME_CAMERA_GAP_S apart."""
    person, camera, track, clip, ts = map(np.asarray, (person, camera, track, clip, ts))
    same_person = lambda a, b: person[a] == person[b]
    same_cam = lambda a, b: camera[a] == camera[b]
    separate = lambda a, b: (clip[a] != clip[b]) | (np.abs(ts[a] - ts[b]) >= SAME_CAMERA_GAP_S)
    rules = {
        "cross": (lambda a, b: same_person(a, b) & ~same_cam(a, b),
                  lambda a, b: ~same_person(a, b) & ~same_cam(a, b)),
        "same": (lambda a, b: same_person(a, b) & same_cam(a, b) & (track[a] != track[b]) & separate(a, b),
                 lambda a, b: ~same_person(a, b) & same_cam(a, b)),
    }
    known = np.where(person != "")[0]
    return {k: (sample_pairs(known, pos, rng), sample_pairs(known, neg, rng)) for k, (pos, neg) in rules.items()}


def label_free_pairs(clip, trk, ts, rng):
    """Positives: same track, at least MIN_GAP_S apart. Negatives: different tracks in one frame."""
    key = clip.astype(np.int64) * 100000 + trk.astype(np.int64)
    by_track, by_frame = {}, {}
    for i in range(len(ts)):
        by_track.setdefault(key[i], []).append(i)
        by_frame.setdefault((clip[i], round(float(ts[i]), 3)), []).append(i)
    pos, neg = [], []
    for v in by_track.values():
        found = [(a, b) for a in v for b in v if ts[b] - ts[a] >= MIN_GAP_S]
        pos += [found[j] for j in rng.permutation(len(found))[:30]]
    for v in by_frame.values():
        neg += [(a, b) for a in v for b in v if a < b and key[a] != key[b]]
    if len(neg) > MAX_PAIRS:
        neg = [neg[j] for j in rng.permutation(len(neg))[:MAX_PAIRS]]
    return np.array(pos, int).reshape(-1, 2), np.array(neg, int).reshape(-1, 2)


def distances(emb, pairs):
    return 1 - (emb[pairs[:, 0]] * emb[pairs[:, 1]]).sum(1)


def recall_at(emb, pos, neg, false_match_rate):
    """Share of positive pairs closer than the distance that only false_match_rate of negatives beat.
    Strictly closer: with tied distances `<=` would let more negatives through than the rate allows."""
    dp, dn = distances(emb, pos), distances(emb, neg)
    return float((dp < np.quantile(dn, false_match_rate)).mean())


# ---------------------------------------------------------------- video and models

def session(path, threads=0):
    o = ort.SessionOptions()
    o.intra_op_num_threads = threads
    o.log_severity_level = 3
    return ort.InferenceSession(str(path), o, providers=["CPUExecutionProvider"])


def iou(a, b):
    x1 = np.maximum(a[:, None, 0], b[None, :, 0]); y1 = np.maximum(a[:, None, 1], b[None, :, 1])
    x2 = np.minimum(a[:, None, 2], b[None, :, 2]); y2 = np.minimum(a[:, None, 3], b[None, :, 3])
    inter = np.clip(x2 - x1, 0, None) * np.clip(y2 - y1, 0, None)
    area = lambda r: (r[:, 2] - r[:, 0]) * (r[:, 3] - r[:, 1])
    return inter / (area(a)[:, None] + area(b)[None, :] - inter + 1e-9)


def detect(det, frame):
    """Person boxes (x1, y1, x2, y2) in frame pixels from the 1024x576 YOLO detector."""
    h, w = frame.shape[:2]
    rgb = cv2.cvtColor(cv2.resize(frame, (1024, 576)), cv2.COLOR_BGR2RGB)
    x = rgb.astype(np.float32).transpose(2, 0, 1)[None] / 255
    out = det.run(None, {"images": x})[0][0]
    if out.shape[1] == 6:  # end-to-end export: x1, y1, x2, y2, score, class id (0 is person)
        out = out[out[:, 5] == 0]
    elif out.shape[1] != 84:  # 84: box then 80 class scores, so column 4 is the person score
        raise SystemExit(f"detector output has {out.shape[1]} columns; expected 6 or 84")
    out = out[out[:, 4] >= 0.45]
    if not len(out):
        return np.zeros((0, 4), np.float32)
    boxes = out[:, :4] * np.array([w / 1024, h / 576, w / 1024, h / 576], np.float32)
    xywh = [[float(b[0]), float(b[1]), float(b[2] - b[0]), float(b[3] - b[1])] for b in boxes]
    keep = cv2.dnn.NMSBoxes(xywh, out[:, 4].tolist(), 0.45, 0.6)
    return boxes[np.array(keep).reshape(-1)]


def analysis_frame(frame, frame_size):
    """The frame scaled to fit frame_size (w, h) with its aspect ratio kept, and the scale used.
    An engine that letterboxes a non-16:9 camera gives a person the same pixels; the border holds none."""
    h, w = frame.shape[:2]
    s = min(frame_size[0] / w, frame_size[1] / h)
    return cv2.resize(frame, (round(w * s), round(h * s))), s


def extract_crops(video, det, frame_size=None):
    """Detect and track people in one video. Returns (records, crops); a record is
    (track, seconds, width, height). Overlapped boxes are skipped: their identity is ambiguous.
    With frame_size (w, h) the crop is cut from the frame resized to that size, which is what
    an engine that embeds from a small analysis frame sees; detection stays on the full frame."""
    cap = cv2.VideoCapture(str(video))
    fps = cap.get(cv2.CAP_PROP_FPS) or 30
    tracks, next_id, fi = {}, 0, -1  # tracks: id -> (box, last frame seen)
    recs, crops = [], []
    while cap.grab():
        fi += 1
        if fi % STEP:
            continue
        ok, frame = cap.retrieve()
        if not ok:
            break
        h, w = frame.shape[:2]
        boxes = detect(det, frame)
        source, sx, sy = frame, 1.0, 1.0
        if frame_size:
            source, sx = analysis_frame(frame, frame_size)
            sy = sx
        ids = [-1] * len(boxes)
        if len(boxes) and tracks:  # greedy IoU matching to live tracks
            tids = list(tracks)
            m = iou(boxes, np.array([tracks[t][0] for t in tids]))
            for _ in range(min(m.shape)):
                i, j = np.unravel_index(m.argmax(), m.shape)
                if m[i, j] < 0.3:
                    break
                ids[i] = tids[j]
                m[i, :] = -1
                m[:, j] = -1
        overlap = iou(boxes, boxes) if len(boxes) else np.zeros((0, 0))
        np.fill_diagonal(overlap, 0)
        seen = {}
        for i, box in enumerate(boxes):
            if ids[i] < 0:
                ids[i] = next_id
                next_id += 1
            seen[ids[i]] = (box, fi)
            x1, y1, x2, y2 = [int(round(v)) for v in box]
            x1, y1, x2, y2 = max(x1, 0), max(y1, 0), min(x2, w), min(y2, h)
            if x2 - x1 < 8 or y2 - y1 < 16 or overlap[i].max() > 0.1:
                continue
            x1, y1, x2, y2 = round(x1 * sx), round(y1 * sy), round(x2 * sx), round(y2 * sy)
            if x2 - x1 < 4 or y2 - y1 < 8:
                continue
            recs.append((ids[i], fi / fps, x2 - x1, y2 - y1))
            crops.append(cv2.resize(source[y1:y2, x1:x2], (128, 256), interpolation=cv2.INTER_AREA))
        tracks = {k: v for k, v in {**tracks, **seen}.items() if fi - v[1] <= 2 * STEP}
    cap.release()
    return recs, crops


def load_detections(clips, models, work, frame_size=None, tag="native"):
    """Cached detections for every video in clips -> (clip names, records, crops)."""
    videos = sorted(p for p in clips.iterdir() if p.suffix.lower() in VIDEO_SUFFIXES)
    if not videos:
        raise SystemExit(f"no video files ({', '.join(sorted(VIDEO_SUFFIXES))}) in {clips}")
    sig = [[v.name, v.stat().st_size, int(v.stat().st_mtime)] for v in videos]
    cache = work / f"dets_{tag}.npz"
    if not cache.exists():
        det = session(models / "yolo26n_1024x576.onnx")
        names, recs, crops = [], [], []
        for video in videos:
            r, c = extract_crops(video, det, frame_size)
            recs += [(len(names), *x) for x in r]
            crops += c
            names.append(video.stem)
            print(f"{video.name}: {len(r)} detections", flush=True)
        np.savez_compressed(cache, names=np.array(names), recs=np.array(recs, np.float32).reshape(-1, 5),
                            crops=np.array(crops, np.uint8), sig=np.array(json.dumps(sig)))
    z = np.load(cache)
    if json.loads(str(z["sig"])) != sig:
        raise SystemExit(f"the videos in {clips} changed since {cache} was built: delete the work folder {work}")
    return list(z["names"]), z["recs"], z["crops"]


def embed(name, path, crops, work, w, h, batch):
    """Unit-norm embeddings of every crop, cached under `name` and the model file's size and mtime."""
    st = Path(path).stat()
    cache = work / f"emb_{name}_{st.st_size}_{int(st.st_mtime)}.npy"
    if cache.exists():
        e = np.load(cache)
        if len(e) != len(crops):
            raise SystemExit(f"{cache} has {len(e)} rows for {len(crops)} crops: delete the work folder {work}")
        return e
    s = session(path)
    inp = s.get_inputs()[0].name
    out = []
    for i in range(0, len(crops), batch):
        x = np.stack([((cv2.cvtColor(cv2.resize(c, (w, h)), cv2.COLOR_BGR2RGB).astype(np.float32) / 255 - MEAN)
                       / STD).transpose(2, 0, 1) for c in crops[i:i + batch]])
        out.append(s.run(None, {inp: x})[0].reshape(len(x), -1))
    e = np.concatenate(out)
    e /= np.linalg.norm(e, axis=1, keepdims=True) + 1e-12
    np.save(cache, e)
    return e


def cpu_ms_per_crop(path, w, h):
    s = session(path, threads=1)
    inp = s.get_inputs()[0].name
    x = np.random.rand(1, 3, h, w).astype(np.float32)
    for _ in range(5):
        s.run(None, {inp: x})
    t = time.time()
    for _ in range(40):
        s.run(None, {inp: x})
    return (time.time() - t) / 40 * 1000


# ---------------------------------------------------------------- reporting

def row(tag, emb, pos, neg):
    if len(pos) < 20 or len(neg) < 20:
        return f"  {tag:30s} too few pairs ({len(pos)} same, {len(neg)} different)"
    # a recall at false-match rate r needs about 10 negatives beyond the cut-off to mean anything
    recall = lambda r: f"{recall_at(emb, pos, neg, r):6.1%}" if len(neg) * r >= 10 else f"{'n/a':>6s}"
    return (f"  {tag:30s} recall@1% {recall(.01)} | recall@5% {recall(.05)}"
            f" | median dist same {np.median(distances(emb, pos)):.2f} diff {np.median(distances(emb, neg)):.2f}"
            f" | {len(pos)} same / {len(neg)} diff pairs")


def label_free_report(emb, clip, trk, ts, rng):
    pos, neg = label_free_pairs(clip, trk, ts, rng)
    print(row("single crops", emb, pos, neg))
    # track averages: first half vs second half of each track, against co-visible tracks
    key = clip.astype(np.int64) * 100000 + trk.astype(np.int64)
    by = {}
    for i, k in enumerate(key):
        by.setdefault(k, []).append(i)
    halves = {k: (v[:len(v) // 2], v[len(v) // 2:]) for k, v in by.items() if len(v) >= 6}
    covisible = {(key[a], key[b]) for a, b in neg if key[a] in halves and key[b] in halves}
    if len(halves) < 30 or len(covisible) < 30:
        print(f"  {'track averages':30s} too few tracks ({len(halves)} long, {len(covisible)} co-visible pairs)")
        return
    mean = lambda ii: (lambda m: m / np.linalg.norm(m))(emb[ii].mean(0))
    ks = list(halves)
    a = np.array([mean(halves[k][0]) for k in ks])
    b = np.array([mean(halves[k][1]) for k in ks])
    index = {k: i for i, k in enumerate(ks)}
    pos = np.array([(i, len(ks) + i) for i in range(len(ks))])
    neg = np.array([(index[x], index[y]) for x, y in covisible])
    print(row("track averages", np.concatenate([a, b]), pos, neg))


def labelled_report(emb, person, camera, clip, trk, ts, rng):
    key = clip.astype(np.int64) * 100000 + trk.astype(np.int64)
    # track averages: one mean per (track, person) over labelled crops only
    groups = {}
    for i in np.where(person != "")[0]:
        groups.setdefault((key[i], person[i]), []).append(i)
    rows = list(groups.values())
    means = np.array([emb[r].mean(0) for r in rows]).reshape(len(rows), emb.shape[1])  # no labelled crop: 0 rows
    means /= np.linalg.norm(means, axis=1, keepdims=True)
    first = [r[0] for r in rows]
    t = (person[first], camera[first], np.array([key[i] for i in first]), clip[first], np.array([ts[r].min() for r in rows]))
    for scope, e, pairs_by in (("single crops", emb, labelled_pairs(person, camera, key, clip, ts, rng)),
                               ("track averages", means, labelled_pairs(*t, rng))):
        for kind, title in (("cross", "cross-camera"), ("same", "same-camera")):
            print(row(f"{scope}, {title}", e, *pairs_by[kind]))


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--clips", required=True, type=Path, help="folder of video files, one per camera recording")
    ap.add_argument("--labels", type=Path, help="CSV with header clip,start_s,end_s,person")
    ap.add_argument("--models", type=Path, default=DEFAULT_MODELS, help="folder with yolo26n_1024x576.onnx and dinov2_s_224.onnx")
    ap.add_argument("--osnet", type=Path, help="folder of exported OSNet ONNX files (default <work>/onnx)")
    ap.add_argument("--frame", metavar="WxH", help="cut crops from the frame resized to this size, e.g. 512x288 "
                    "(the size your engine embeds from); default is the recorded size")
    ap.add_argument("--work", type=Path, default=Path("reid-eval-work"), help="folder for caches (delete it when the clips change)")
    args = ap.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    osnet = args.osnet or args.work / "onnx"
    rng = np.random.default_rng(7)

    tag = args.frame or "native"
    frame_size = tuple(int(v) for v in args.frame.split("x")) if args.frame else None
    names, recs, crops = load_detections(args.clips, args.models, args.work, frame_size, tag)
    if not len(recs):
        raise SystemExit("no people detected in any video")
    clip, trk, ts = recs[:, 0].astype(int), recs[:, 1].astype(int), recs[:, 2]
    print(f"{len(recs)} detections, {len(set(zip(clip.tolist(), trk.tolist())))} tracks, {len(names)} clips")
    print("cameras:", dict(Counter(camera_of(n) for n in names)))
    camera = np.array([camera_of(names[c]) for c in clip])
    person = None
    if args.labels:
        windows = read_labels(args.labels)
        for missing in sorted({w[0] for w in windows} - set(names)):
            print(f"warning: labels clip '{missing}' matches no video")
        person = crop_persons(names, clip, trk, ts, windows)
        print(f"{int((person != '').sum())} detections labelled, people: {sorted(set(person) - {''})}")

    models = {  # name: (file, width, height, batch)
        "dinov2_s": (args.models / "dinov2_s_224.onnx", 224, 224, 1),
        "osnet_x1_0": (osnet / "osnet_x1_0_256x128.onnx", 128, 256, 64),
        "osnet_ain_x1_0": (osnet / "osnet_ain_x1_0_256x128.onnx", 128, 256, 64),
    }
    latency = {}
    for name, (path, w, h, batch) in models.items():
        if not path.exists():
            print(f"\nskipping {name}: {path.name} not found")
            continue
        emb = embed(f"{name}_{tag}", path, crops, args.work, w, h, batch)
        print(f"\n{name} (label-free)")
        label_free_report(emb, clip, trk, ts, rng)
        if person is not None:
            print(f"{name} (labelled)")
            labelled_report(emb, person, camera, clip, trk, ts, rng)
        latency[name] = cpu_ms_per_crop(path, w, h)
    print("\nCPU ms per crop, one thread:")
    for name, ms in latency.items():
        print(f"  {name:16s} {ms:6.1f} ms")


if __name__ == "__main__":
    main()
