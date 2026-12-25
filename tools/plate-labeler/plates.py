"""Plate strings, the development/test/training split, its check and the collection stats (SPEC-251).

Standard library only: scripts under tools/models import normalize, fold, wilson and the CSV
helpers from this file by path. See README.md for the data layout.
"""
import argparse
import csv
import hashlib
import json
import math
import os
import re
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent.parent
FOLD = str.maketrans("OQDILBSZG", "000118526")  # the SPEC-251 confusable sets; README.md "Plate strings"


def normalize(text):
    """Upper case, letters and digits only."""
    return re.sub(r"[^A-Z0-9]", "", (text or "").upper())


def fold(text):
    """Normalised plate with each confusable set mapped to one character."""
    return normalize(text).translate(FOLD)


def analysis_width(x1, x2, frame_w, frame_h):
    """Plate width in pixels once the frame is fitted inside 1536x864 with its aspect kept."""
    return abs(x2 - x1) * min(1536 / frame_w, 864 / frame_h)


def wilson(k, n, z=1.96):
    """Wilson 95 % interval (low, high) of k successes in n, as fractions."""
    if n == 0:
        return 0.0, 1.0
    p = k / n
    denom = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denom
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / denom
    return max(0.0, centre - half), min(1.0, centre + half)


def blind_selected(pass_id):
    """True for the fixed tenth of passes that get a blind second answer."""
    return int(hashlib.sha256(pass_id.encode()).hexdigest(), 16) % 10 == 0


def outside_repo(path):
    """The resolved path, or exit when it is inside this checkout (private data must never be)."""
    p = Path(path).resolve()
    if p == REPO or REPO in p.parents:
        raise SystemExit(f"{p} is inside the checkout {REPO}; keep private data outside it")
    return p


def read_rows(path):
    """(fieldnames, rows) of a CSV, or ([], []) when the file does not exist."""
    if not Path(path).exists():
        return [], []
    with open(path, newline="", encoding="utf-8-sig") as f:  # spreadsheet exports start with a mark
        reader = csv.DictReader(f)
        return list(reader.fieldnames or []), list(reader)


def write_rows(path, fieldnames, rows):
    """Write through a temporary file and rename, so a crash cannot lose labels."""
    path = Path(path)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames, restval="")
            writer.writeheader()
            writer.writerows(rows)
        os.replace(tmp, path)
    except BaseException:
        os.unlink(tmp)
        raise


def _share(text):
    return int(hashlib.sha256(text.encode()).hexdigest(), 16) / 2**256


def _eligible(row):
    return row.get("readable") == "1" and normalize(row.get("plate")) != ""


def _test_only_site(data):
    path = data / "split.json"
    return json.loads(path.read_text())["test_only_site"] if path.exists() else None


def split(data, test_only_site, dev_share):
    """Set `part` on every answered pass and every crop, and write split.json."""
    if (data / "split.json").exists():
        stored = json.loads((data / "split.json").read_text())
        if stored != {"test_only_site": test_only_site, "dev_share": dev_share}:
            raise SystemExit(
                f"split.json holds test_only_site={stored['test_only_site']} dev_share={stored['dev_share']}, "
                f"but this run gave test_only_site={test_only_site} dev_share={dev_share}. Deleting split.json "
                "splits afresh; that is safe only before anything was tuned or scored.")
    fields, passes = read_rows(data / "passes.csv")
    test_plates = {fold(r["plate"]) for r in passes if r["site"] == test_only_site and _eligible(r)}
    waiting = 0
    for r in passes:
        plate = fold(r["plate"]) if _eligible(r) else ""
        if r.get("readable") not in ("0", "1"):
            r["part"] = ""
            waiting += 1
        elif plate in test_plates or r["site"] == test_only_site:
            r["part"] = "test"
        else:
            r["part"] = "dev" if _share(plate or r["pass_id"]) < dev_share else "test"
    write_rows(data / "passes.csv", fields + ["part"] * ("part" not in fields), passes)
    evaluated = {fold(r["plate"]) for r in passes if r["part"] and _eligible(r)}

    cfields, crops = read_rows(data / "crops.csv")
    for r in crops:
        plate = fold(r.get("plate"))
        r["part"] = "excluded" if r["site"] == test_only_site or (plate and plate in evaluated) else "train"
    if crops:
        write_rows(data / "crops.csv", cfields + ["part"] * ("part" not in cfields), crops)
    (data / "split.json").write_text(json.dumps({"test_only_site": test_only_site, "dev_share": dev_share}) + "\n")
    count = lambda rows, part: sum(r["part"] == part for r in rows)
    print(f"passes: {count(passes, 'dev')} dev, {count(passes, 'test')} test, {waiting} with no answer yet")
    print(f"crops: {count(crops, 'train')} train, {count(crops, 'excluded')} excluded")


def check_split(data):
    """Lines naming each folded plate in more than one part and each training crop from the test-only site, then a count of answered passes and of crops with no part."""
    parts = defaultdict(set)
    unsplit = 0
    for r in read_rows(data / "passes.csv")[1]:
        if r.get("part") in ("dev", "test") and _eligible(r):
            parts[fold(r["plate"])].add(r["part"])
        elif r.get("readable") in ("0", "1") and r.get("part") not in ("dev", "test"):
            unsplit += 1
    crops = read_rows(data / "crops.csv")[1]
    for r in crops:
        if r.get("part") == "train" and fold(r.get("plate")):
            parts[fold(r["plate"])].add("train")
    problems = [f"plate {p} is in {', '.join(sorted(s))}" for p, s in sorted(parts.items()) if len(s) > 1]
    site = _test_only_site(data)
    problems += [f"training crop {r['crop_id']} is from the test-only site"
                 for r in crops if r.get("part") == "train" and r["site"] == site]
    if unsplit:
        problems.append(f"{unsplit} answered passes have no part; run split")
    unplaced = sum(r.get("part") not in ("train", "excluded") for r in crops)
    if unplaced:
        problems.append(f"{unplaced} crops have no part; run split")
    return problems


def stats(data):
    """Collection progress against the SPEC-251 targets, one printable line each."""
    passes = read_rows(data / "passes.csv")[1]
    crops = read_rows(data / "crops.csv")[1]
    sample = read_rows(data / "auto_sample.csv")[1]
    second = read_rows(data / "second_pass.csv")[1]
    site = _test_only_site(data)
    test = [r for r in passes if r.get("part") == "test" and _eligible(r)]
    dev = [r for r in passes if r.get("part") == "dev" and _eligible(r)]
    train = {fold(r["plate"]) for r in crops if r.get("part") == "train" and fold(r.get("plate"))}
    wrong = sum(r["correct"] == "0" for r in sample)
    error = wrong / len(sample) if sample else None
    picked = {r["pass_id"] for r in passes if r.get("part") in ("dev", "test") and blind_selected(r["pass_id"])}
    blind = [r for r in second if r.get("readable") in ("0", "1")]

    lines = []
    def target(label, value, ok, goal):
        lines.append(f"{label}: {value} (target {goal}) {'ok' if ok else 'short'}")
    for label, value, goal in (
        ("eligible passes in test", len(test), 2000),
        ("distinct plates in test", len({fold(r["plate"]) for r in test}), 500),
        ("sites in test", len({r["site"] for r in test}), 3),
        ("eligible night passes in test", sum(r["light"] == "night" for r in test), 500),
        ("eligible test passes from the test-only site", sum(r["site"] == site for r in test), 300),
        ("eligible passes in dev", len(dev), 500),
        ("distinct plates in train", len(train), 5000),
        ("auto-label sample size", len(sample), 300),
    ):
        target(label, value, value >= goal, f">= {goal}")
    target("auto-label sample error rate", "no sample yet" if error is None else f"{100 * error:.1f} %",
           error is not None and error <= 0.02, "<= 2 %")
    given = sum(r["pass_id"] in picked for r in blind)
    target("blind second answers given", given, bool(picked) and given >= len(picked), f"{len(picked)} picked")

    first = {r["pass_id"]: r for r in passes if r.get("part") in ("dev", "test") and r.get("readable") in ("0", "1")}
    compared = [(r, first[r["pass_id"]]) for r in blind if r["pass_id"] in first]
    differ = sum(b["readable"] != a.get("readable") or normalize(b.get("plate")) != normalize(a.get("plate"))
                 for b, a in compared)
    low, high = wilson(differ, len(compared))
    rate = 100 * differ / len(compared) if compared else 0.0
    lines.append(f"blind disagreement: {differ}/{len(compared)} ({rate:.1f} %, 95 % interval "
                 f"{100 * low:.1f} to {100 * high:.1f} %)")

    per_site = defaultdict(set)
    for r in passes + crops:
        if fold(r.get("plate")):
            per_site[r["site"]].add(fold(r["plate"]))
    lines += [f"distinct plates at {s}: {len(p)}" for s, p in sorted(per_site.items())]
    return lines


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="command", required=True)
    for name in ("split", "check-split", "stats"):
        p = sub.add_parser(name)
        p.add_argument("--data", required=True, type=Path, help="private data folder, outside every checkout")
    sub.choices["split"].add_argument("--test-only-site", required=True, help="site whose passes all go to test")
    sub.choices["split"].add_argument("--dev-share", required=True, type=float, help="share of plates sent to dev, 0..1")
    args = ap.parse_args()
    data = outside_repo(args.data)
    if args.command == "split":
        if not 0 <= args.dev_share <= 1:
            raise SystemExit("--dev-share must be between 0 and 1")
        split(data, args.test_only_site, args.dev_share)
    elif args.command == "check-split":
        problems = check_split(data)
        print("\n".join(problems) or "split ok: no plate in more than one part")
        sys.exit(1 if problems else 0)
    else:
        print("\n".join(stats(data)))


if __name__ == "__main__":
    main()
