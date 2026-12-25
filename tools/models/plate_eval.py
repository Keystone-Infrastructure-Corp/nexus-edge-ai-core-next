"""Score a plate localiser and recogniser on the SPEC-251 development or test passes.

Each pass of the part is read from its clip at a fixed rate, every frame is fitted into the
1536x864 analysis frame and localised, the best box at least the threshold wide is read, and
the reads of a pass are merged by `consensus`. The report gives exact, confident wrong and
capture rates with Wilson 95 % intervals, overall and by light, rain, site, state and marked
plate width; it is written as JSON and printed as a table.

    python tools/models/plate_eval.py --data <data> --part dev --localiser <onnx> --recogniser <onnx>
        --recogniser-config <file> --threshold-px <100..128> --min-confidence <0..1> --fps <n>
        --report <path> [--yardstick] [--freeze]
    python tools/models/plate_eval.py --data <data> --part test --frozen <data>/frozen.json
        --localiser <onnx> --recogniser <onnx> --recogniser-config <file> --report <path>

The test part is scored only from `frozen.json`, written by `--freeze` on a development run;
each test scoring appends one line to `<data>/scorings.csv`.
"""

import argparse
import csv
import hashlib
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

import cv2

import plate_models as pm

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plate-labeler"))
import plates  # noqa: E402

WIDTH_BINS = [("<100", 100), ("100-127", 128), ("128-159", 160), ("160-199", 200), (">=200", float("inf"))]
SCORINGS = ["date", "localiser_sha256", "recogniser_sha256", "recogniser_config_sha256", "threshold_px",
            "min_confidence", "fps", "eligible_passes", "exact_all", "exact_day", "exact_night", "report"]


def consensus(reads):
    """(text, mean winning share) of the reads (text, one confidence per character) of one pass.

    Only the reads of the most common text length are kept; a tie goes to the length whose reads
    have the higher summed confidence. Each kept read casts, at every character position, its
    confidence for its character. A position's winner is the character with the highest summed
    confidence, and its winning share is that sum divided by the number of kept reads. The mean
    winning share is the mean over the positions; a single read's share is its mean confidence.
    (None, 0.0) when there is no read."""
    reads = [r for r in reads if r[0]]
    if not reads:
        return None, 0.0
    counts = Counter(len(t) for t, _ in reads)
    conf = defaultdict(float)
    for t, c in reads:
        conf[len(t)] += sum(c)
    length = max(counts, key=lambda n: (counts[n], conf[n]))
    kept = [r for r in reads if len(r[0]) == length]
    text, shares = "", []
    for i in range(length):
        votes = defaultdict(float)
        for t, c in kept:
            votes[t[i]] += c[i]
        ch = max(votes, key=votes.get)
        text += ch
        shares.append(votes[ch] / len(kept))
    return text, sum(shares) / length


def rate(k, n):
    """A count out of n with its rate and Wilson 95 % interval."""
    low, high = plates.wilson(k, n)
    return {"count": k, "n": n, "rate": k / n if n else None, "low": low, "high": high}


def width_bin(width):
    return next(name for name, below in WIDTH_BINS if width < below)


def frame_at(cap, t):
    cap.set(cv2.CAP_PROP_POS_MSEC, t * 1000)
    ok, frame = cap.read()
    return frame if ok else None


def read_pass(cap, row, locate, read, threshold, fps):
    """(reads, frames scored, frames with two or more boxes at least the threshold wide)."""
    start, end = float(row["start_s"]), float(row["end_s"])
    reads, frames, multi, k = [], 0, 0, 0
    while start + k / fps <= end + 1e-9:
        frame = frame_at(cap, start + k / fps)
        k += 1
        if frame is None:
            continue
        img = pm.analysis_frame(frame)[0]
        frames += 1
        wide = [b for b in locate(img) if b[2] - b[0] >= threshold]
        multi += len(wide) >= 2
        if not wide:
            continue
        x1, y1, x2, y2 = (round(v) for v in max(wide, key=lambda b: b[4])[:4])
        crop = img[max(0, y1) : max(0, y2), max(0, x1) : max(0, x2)]
        if crop.size:
            reads.append(read(crop))
    return reads, frames, multi


def marked_found(cap, row, locate):
    """True when a located box on the marked frame holds the midpoint of the two marked edges."""
    frame = frame_at(cap, float(row["t"]))
    if frame is None:
        return False
    img, s, ox, oy = pm.analysis_frame(frame)
    mx = (float(row["x1"]) + float(row["x2"])) / 2 * s + ox
    my = (float(row["y1"]) + float(row["y2"])) / 2 * s + oy
    return any(b[0] <= mx <= b[2] and b[1] <= my <= b[3] for b in locate(img))


def score(data, rows, locate, read, threshold, min_conf, fps):
    """The scored part of the report for the pass rows of one part. `locate(analysis frame)` gives
    boxes (x1, y1, x2, y2, score); `read(crop)` gives (text, one confidence per character)."""
    answered = [r for r in rows if r.get("readable") in ("0", "1")]
    eligible = [r for r in answered if r["readable"] == "1" and plates.normalize(r.get("plate"))]
    outcomes, found, reads_total, frames, multi = [], 0, 0, 0, 0
    for row in eligible:
        cap = cv2.VideoCapture(str(data / "clips" / row["clip"]))
        if not cap.isOpened():
            raise SystemExit(f"cannot open clip {row['clip']} of pass {row['pass_id']}")
        fw, fh = cap.get(cv2.CAP_PROP_FRAME_WIDTH), cap.get(cv2.CAP_PROP_FRAME_HEIGHT)
        reads, n, m = read_pass(cap, row, locate, read, threshold, fps)
        found += marked_found(cap, row, locate)
        cap.release()
        reads_total, frames, multi = reads_total + len(reads), frames + n, multi + m
        text, share = consensus(reads)
        final = text is not None and share >= min_conf
        if not final:
            outcome = "no_read"
        else:
            outcome = "exact" if plates.normalize(text) == plates.normalize(row["plate"]) else "wrong"
        width = plates.analysis_width(float(row["x1"]), float(row["x2"]), fw, fh)
        outcomes.append((row, outcome, width_bin(width)))

    def rates(group):
        n = len(group)
        exact = sum(o == "exact" for _, o, _ in group)
        wrong = sum(o == "wrong" for _, o, _ in group)
        return {"exact": rate(exact, n), "wrong": rate(wrong, n), "capture": rate(exact + wrong, n)}

    def by(key):
        groups = defaultdict(list)
        for o in outcomes:
            groups[key(o)].append(o)
        return {k: rates(groups[k]) for k in sorted(groups)}

    groups = {"all": {"all": rates(outcomes)}, "light": by(lambda o: o[0]["light"])}
    if any(r.get("rain") == "1" for r in eligible):
        groups["rain"] = by(lambda o: o[0]["rain"])
    groups["site"] = by(lambda o: o[0]["site"])
    groups["state"] = by(lambda o: o[0]["state"])
    groups["width"] = {name: rates([o for o in outcomes if o[2] == name]) for name, _ in WIDTH_BINS}
    return {
        "eligible": len(eligible),
        "unanswered": len(rows) - len(answered),
        "unreadable": rate(sum(r["readable"] == "0" for r in answered), len(answered)),
        "marked_found": rate(found, len(eligible)),
        "mean_reads": reads_total / len(eligible) if eligible else None,
        "multi_box_frames": rate(multi, frames),
        "groups": groups,
    }


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def load(localiser, recogniser, config):
    """(locate, read) on the CPU for the given model files."""
    import onnxruntime as ort

    session = ort.InferenceSession(str(localiser), providers=["CPUExecutionProvider"])
    return partial(pm.locate, session), partial(pm.read, pm.recogniser(str(recogniser), str(config)))


def table(report):
    def cell(r):
        if r["rate"] is None:
            return f"0/0{'':>17}"
        return f"{r['count']}/{r['n']} {100 * r['rate']:5.1f} % ({100 * r['low']:4.1f}-{100 * r['high']:5.1f})"

    lines = [f"{'group':<24}{'exact read':<30}{'confident wrong read':<30}capture"]
    for dim, values in report["groups"].items():
        for value, r in values.items():
            lines.append(f"{dim + ' ' + value:<24}{cell(r['exact']):<30}{cell(r['wrong']):<30}{cell(r['capture'])}")
    lines += [
        f"unreadable share: {cell(report['unreadable'])}",
        f"passes with no answer, not counted: {report['unanswered']}",
        f"marked plate found on the marked frame: {cell(report['marked_found'])}",
        f"mean reads per pass: {report['mean_reads']}",
        f"frames with more than one box above the threshold: {cell(report['multi_box_frames'])}",
        f"settings: {json.dumps({k: v for k, v in report['settings'].items() if k != 'consensus'})}",
    ]
    return "\n".join(lines)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True, help="private data folder, outside this checkout")
    ap.add_argument("--part", required=True, choices=["dev", "test"])
    ap.add_argument("--localiser", required=True, help="plate localiser ONNX file")
    ap.add_argument("--recogniser", required=True, help="plate recogniser ONNX file")
    ap.add_argument("--recogniser-config", required=True, help="plate config YAML of the recogniser")
    ap.add_argument("--report", required=True, help="JSON report path, outside this checkout")
    ap.add_argument("--threshold-px", type=int, help="development: minimum box width read, 100..128")
    ap.add_argument("--min-confidence", type=float, help="development: mean winning share of a final read, 0..1")
    ap.add_argument("--fps", type=float, help="development: frames read per second of a pass")
    ap.add_argument("--yardstick", action="store_true", help="development: the report does not count toward the exit")
    ap.add_argument("--freeze", action="store_true", help="development: write <data>/frozen.json")
    ap.add_argument("--frozen", help="test: the frozen.json the settings and file hashes come from")
    args = ap.parse_args(argv)
    dev_only = [args.threshold_px, args.min_confidence, args.fps]
    if args.part == "dev":
        if args.frozen:
            ap.error("--frozen is for the test part only")
        if None in dev_only:
            ap.error("a development run needs --threshold-px, --min-confidence and --fps")
        if not 100 <= args.threshold_px <= 128:
            ap.error("--threshold-px must be between 100 and 128")
        if not 0 <= args.min_confidence <= 1:
            ap.error("--min-confidence must be between 0 and 1")
        if args.fps <= 0:
            ap.error("--fps must be above 0")
        if args.freeze and args.yardstick:
            ap.error("a yardstick cannot be frozen")
    else:
        if not args.frozen:
            ap.error("a test run needs --frozen")
        if dev_only != [None] * 3 or args.freeze or args.yardstick:
            ap.error("a test run takes its settings only from --frozen")
    data, report_path = pm.outside_repo(args.data), pm.outside_repo(args.report)
    files = {"localiser": args.localiser, "recogniser": args.recogniser, "recogniser_config": args.recogniser_config}
    hashes = {k: sha256(p) for k, p in files.items()}
    if args.part == "test":
        frozen = json.loads(Path(args.frozen).read_text())
        changed = [k for k in files if frozen[f"{k}_sha256"] != hashes[k]]
        if changed:
            raise SystemExit(f"refusing: {', '.join(changed)} differ from the frozen files")
        threshold, min_conf, fps = frozen["threshold_px"], frozen["min_confidence"], frozen["fps"]
    else:
        threshold, min_conf, fps = args.threshold_px, args.min_confidence, args.fps

    rows = [r for r in plates.read_rows(data / "passes.csv")[1] if r.get("part") == args.part]
    locate, read = load(*files.values())
    report = score(data, rows, locate, read, threshold, min_conf, fps)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    report["settings"] = {"threshold_px": threshold, "min_confidence": min_conf, "fps": fps, "part": args.part,
                          "yardstick": args.yardstick, "consensus": " ".join(consensus.__doc__.split())}
    report["sha256"] = hashes
    report["date"] = now
    if args.yardstick:
        report["counts_toward_exit"] = False
    report_path.write_text(json.dumps(report, indent=2) + "\n")
    print(table(report))

    if args.freeze:
        frozen = {f"{k}_sha256": v for k, v in hashes.items()}
        frozen.update(threshold_px=threshold, min_confidence=min_conf, fps=fps, date=now)
        (data / "frozen.json").write_text(json.dumps(frozen, indent=2) + "\n")
    if args.part == "test":
        light = report["groups"]["light"]
        exact = lambda g: "" if g is None or g["exact"]["rate"] is None else g["exact"]["rate"]
        path = data / "scorings.csv"
        new = not path.exists()
        with open(path, "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(SCORINGS)
            w.writerow([now, *hashes.values(), threshold, min_conf, fps, report["eligible"],
                        exact(report["groups"]["all"]["all"]), exact(light.get("day")), exact(light.get("night")),
                        report_path])


if __name__ == "__main__":
    main()
