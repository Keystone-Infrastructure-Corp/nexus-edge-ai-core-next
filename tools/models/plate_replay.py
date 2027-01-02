"""Frame dump and scoring for the SPEC-252 replay of the plate pipeline on the SPEC-251 passes.

`frames` cuts each pass of the part from its clip at a fixed rate, fits every frame into the
1536x864 analysis frame and writes `<out>/<pass_id>/<n>.png` (n counts from 0), the layout the
replay tool reads. `score` joins the replay tool's reads CSV (`pass_id,text,confidence,...`) to
`passes.csv` and prints exact and confident wrong shares, never a plate text.

    python tools/models/plate_replay.py frames --data <data> --part dev|test --fps <n> --out <dir>
    python tools/models/plate_replay.py score --data <data> --part dev|test --reads <reads.csv>
        --report <path> [--reason <text>]

With the list-decision columns in the reads file (`decision_kind,decision_text,decision_ms,final_text`)
`score` also reports, over eligible passes, the wrong share at a list decision (a `read` whose
`decision_text` is not the label), the share that ended `hold_expired` or `track_end`, the share
whose `decision_text` differs from `final_text`, the largest `decision_ms` and the share of passes
with one at or under 2,000. A reads file without them scores as before. Such a test scoring is
recorded as "slice-4-exit" instead of "replay", with its own once-only rule.

A read counts as confident when its text is not empty and its confidence is at least the
`min_confidence` of `<data>/frozen.json`. The difference in points is taken from the last Slice 0
line of `<data>/scorings.csv`. A test scoring appends one line to `scorings.csv`, marked `replay`
in the localiser column; a second one is refused unless `--reason` is given, and the reason is
stored in the recogniser config column of that line. Every path must lie outside the checkout.
"""

import argparse
import csv
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plate-labeler"))
MARK = "replay"
MARK4 = "slice-4-exit"
LIST = ("decision_kind", "decision_text", "decision_ms", "final_text")


def frames(data, rows, fps, out):
    """Write the frames of each pass row under `out`; the number of frames written."""
    import cv2

    import plate_eval as pe
    import plate_models as pm

    for row in rows:
        folder = out / row["pass_id"]
        if folder.is_dir() and any(folder.iterdir()):
            raise SystemExit(f"pass {row['pass_id']} already has frames in {out}: use an empty output folder")
    total = 0
    for row in rows:
        cap = cv2.VideoCapture(str(data / "clips" / row["clip"]))
        if not cap.isOpened():
            raise SystemExit(f"cannot open clip {row['clip']} of pass {row['pass_id']}")
        start, end, k, n = float(row["start_s"]), float(row["end_s"]), 0, 0
        folder = out / row["pass_id"]
        while start + k / fps <= end + 1e-9:
            frame = pe.frame_at(cap, start + k / fps)
            if frame is not None:
                folder.mkdir(parents=True, exist_ok=True)
                cv2.imwrite(str(folder / f"{k}.png"), pm.analysis_frame(frame)[0])
                n += 1
            k += 1
        cap.release()
        if not n:
            raise SystemExit(f"no frame could be read for pass {row['pass_id']}")
        total += n
    return total


def list_decision(eligible, reads):
    """The four list-decision numbers over the eligible passes. A pass with no row in `reads` ended `track_end`."""
    import plate_eval as pe
    import plates

    end = ("", "", "", "")
    d = [(r, reads[r["pass_id"]][2] if r["pass_id"] in reads else end) for r in eligible]
    ms = [int(m) for _, (_, _, m, _) in d if m != ""]
    n = len(d)
    return {"wrong": pe.rate(sum(k == "read" and plates.normalize(t) != plates.normalize(r["plate"])
                                 for r, (k, t, _, _) in d), n),
            "unreadable": pe.rate(sum(k != "read" for _, (k, _, _, _) in d), n),
            "differs": pe.rate(sum(plates.normalize(t) != plates.normalize(f) for _, (_, t, _, f) in d), n),
            "max_ms": max(ms, default=None),
            "within_2s": pe.rate(sum(m <= 2000 for m in ms), len(ms))}


def score(rows, reads, min_conf):
    """Report of the pass rows of one part against `reads`, a dict pass_id -> (text, confidence, list columns
    or None when the file has none)."""
    import plate_eval as pe
    import plates

    eligible = [r for r in rows if r.get("readable") == "1" and plates.normalize(r.get("plate"))]
    outcomes = []
    for row in eligible:
        text, conf = reads.get(row["pass_id"], ("", 0.0))[:2]
        if not text or conf < min_conf:
            outcome = "no_read"
        else:
            outcome = "exact" if plates.normalize(text) == plates.normalize(row["plate"]) else "wrong"
        outcomes.append((row["light"], outcome))

    def rates(group):
        n = len(group)
        return {"exact": pe.rate(sum(o == "exact" for _, o in group), n),
                "wrong": pe.rate(sum(o == "wrong" for _, o in group), n)}

    report = {"eligible": len(eligible), "all": rates(outcomes),
              "day": rates([o for o in outcomes if o[0] == "day"]),
              "night": rates([o for o in outcomes if o[0] == "night"])}
    if any(v[2] is not None for v in reads.values()):
        report["list_decision"] = list_decision(eligible, reads)
    return report


def read_reads(path):
    reads = {}
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["pass_id"] in reads:
                raise SystemExit(f"pass {r['pass_id']} appears twice in the reads file")
            listed = tuple(r[c] for c in LIST) if all(c in r for c in LIST) else None
            reads[r["pass_id"]] = (r["text"], float(r["confidence"]), listed)
    return reads


def points(report, base):
    """Exact-share differences in points from the Slice 0 scorings line `base` (None when absent)."""
    out = {}
    for key, col in (("all", "exact_all"), ("day", "exact_day"), ("night", "exact_night")):
        now, then = report[key]["exact"]["rate"], base.get(col)
        out[key] = None if now is None or then in (None, "") else round(100 * (now - float(then)), 2)
    return out


def line(label, r):
    return f"{label}: {r['count']}/{r['n']}" + ("" if r["rate"] is None else f" {100 * r['rate']:.1f} %")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("frames", "score"):
        p = sub.add_parser(name)
        p.add_argument("--data", required=True, help="private data folder, outside this checkout")
        p.add_argument("--part", required=True, choices=["dev", "test"])
        if name == "frames":
            p.add_argument("--fps", type=float, required=True, help="frames cut per second of a pass")
            p.add_argument("--out", required=True, help="frames folder, outside this checkout")
        else:
            p.add_argument("--reads", required=True, help="reads CSV of the replay tool")
            p.add_argument("--report", required=True, help="JSON report path, outside this checkout")
            p.add_argument("--reason", help="test: why a second replay scoring is recorded")
    args = ap.parse_args(argv)
    if args.cmd == "frames" and args.fps <= 0:
        ap.error("--fps must be above 0")

    import plate_models as pm
    import plates

    data = pm.outside_repo(args.data)
    rows = [r for r in plates.read_rows(data / "passes.csv")[1] if r.get("part") == args.part]
    if args.cmd == "frames":
        out = pm.outside_repo(args.out)
        print(f"{len(rows)} passes, {frames(data, rows, args.fps, out)} frames written")
        return

    report_path = pm.outside_repo(args.report)
    reads_path = pm.outside_repo(args.reads)
    frozen_path = data / "frozen.json"
    if not frozen_path.exists():
        raise SystemExit("no frozen.json in the data folder: the confidence threshold comes from it")
    frozen = json.loads(frozen_path.read_text())
    scorings = data / "scorings.csv"
    old = plates.read_rows(scorings)[1]
    reads = read_reads(reads_path)
    mark = MARK4 if any(v[2] is not None for v in reads.values()) else MARK
    if args.part == "test" and any(r["localiser_sha256"] == mark for r in old) and not args.reason:
        raise SystemExit("refusing: a replay test scoring is already recorded; give --reason to record another")
    slice0 = [r for r in old if r["localiser_sha256"] not in (MARK, MARK4)]
    report = score(rows, reads, frozen["min_confidence"])
    report["points_vs_slice0"] = points(report, slice0[-1]) if slice0 else None
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    report.update(part=args.part, min_confidence=frozen["min_confidence"], date=now)
    report_path.write_text(json.dumps(report, indent=2) + "\n")
    for key in ("all", "day", "night"):
        print(line(f"exact {key}", report[key]["exact"]))
    print(line("confident wrong (eligible passes)", report["all"]["wrong"]))
    print(f"difference from Slice 0, points: {report['points_vs_slice0']}")
    if "list_decision" not in report:
        print("the list-decision numbers are not in the reads file")
    else:
        ld = report["list_decision"]
        print(line("wrong read at a list decision (eligible passes)", ld["wrong"]))
        print(line("ended hold_expired or track_end", ld["unreadable"]))
        print(line("decision text differs from final text", ld["differs"]))
        print(f"largest decision_ms: {ld['max_ms']}")
        print(line("decided within 2000 ms", ld["within_2s"]))

    if args.part == "test":
        def exact(k):
            r = report[k]["exact"]["rate"]
            return "" if r is None else r

        reads_sha = hashlib.sha256(reads_path.read_bytes()).hexdigest()
        from plate_eval import SCORINGS

        new = not scorings.exists()
        with open(scorings, "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(SCORINGS)
            w.writerow([now, mark, reads_sha, args.reason or "", frozen["threshold_px"], frozen["min_confidence"],
                        frozen["fps"], report["eligible"], exact("all"), exact("day"), exact("night"), report_path])


if __name__ == "__main__":
    main()
