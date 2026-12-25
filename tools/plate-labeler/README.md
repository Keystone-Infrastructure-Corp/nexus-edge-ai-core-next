# plate-labeler

Tools for SPEC-251 (ALPR Slice 0): label plate reads on our own footage, split the
labels into development, test and training parts with no plate in more than one, and
measure how wide plates appear at the engine's 1536x864 analysis size. It changes no
engine code.

## Nothing private is committed

This repository is public. Footage, frames, crops, labels, reports, site and camera
names stay in one private data folder outside every checkout, passed as `--data`. The
scripts refuse a `--data` path inside the checkout, and `.gitignore` here ignores
everything except code, this README and `requirements.txt`.

Crops are sent to an outside vision service by the proposal step, so only footage
whose owner agreed to that is used.

## Setup

`plates.py` and `review.py measure` need only the Python 3.11 standard library.
`requirements.txt` pins the packages later steps use:

```bash
cd tools/plate-labeler
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

Tests, from the repository root: `python3 -m unittest tools/plate-labeler/test_plates.py`.

## Data layout

```text
<data>/
  clips/...                recorded main-stream clips
  passes.csv               development and test passes, one row per pass
  second_pass.csv          blind second answers
  crops.csv                training crops found by the harvest
  crops/<crop_id>.jpg      crop from the full-resolution frame
  frames/<frame_id>.jpg    the 1536x864 analysis frame a crop came from
  auto_sample.csv          result of the auto-label sample check
  split.json               test-only site and development share used by the split
  frozen.json              candidate, threshold and settings frozen on development
  scorings.csv             one line per scoring of the test part
```

| File | Written by | Columns |
|---|---|---|
| `passes.csv` | a person | `pass_id`, `site`, `camera`, `clip`, `start_s`, `end_s`, `light`, `rain` |
| `passes.csv` | review page | `readable`, `plate`, `state`, `t`, `x1`, `y1`, `x2`, `y2`, `proposal`, `proposal_confidence` |
| `passes.csv` | split | `part` (`dev` or `test`) |
| `second_pass.csv` | blind review | `pass_id`, `readable`, `plate` |
| `crops.csv` | harvest | `crop_id`, `site`, `camera`, `clip`, `t`, `frame`, `x1`, `y1`, `x2`, `y2`, `score` |
| `crops.csv` | proposal, review | `proposal`, `state`, `proposal_confidence`, `unreadable`, `plate`, `source` |
| `crops.csv` | split | `part` (`train` or `excluded`) |
| `auto_sample.csv` | sample review | `crop_id`, `correct` |

- `clip` is a path under `clips/`. `light` is `day` or `night`; a lit garage is `day`.
  `rain` is `0` or `1`. `readable` is `1` or `0`, empty until a person answers.
- In `passes.csv`, `t` is the second of the frame the person chose, and the four numbers
  are the plate edges the person clicked, in full-resolution pixels.
- In `crops.csv`, the box is in analysis-frame pixels, `unreadable` is `1` or `0` and
  `source` is `auto` or `person`. In `auto_sample.csv`, `correct` is `1` or `0`.

Every CSV write goes to a temporary file that is then renamed, so a crash cannot lose
labels.

## Plate strings

Plates are normalised (upper case, letters and digits only) and then folded so that
characters a camera confuses count as one plate: `O Q D` to `0`, `I L` to `1`, `B` to
`8`, `S` to `5`, `Z` to `2`, `G` to `6`. Every comparison between parts uses the folded
plate.

## Commands

### Plate width: `review.py measure`

```bash
python3 tools/plate-labeler/review.py measure --frame <data>/<frame>.jpg
```

Serves a page on `127.0.0.1` at a port the system picks and prints its address. Open
it, click the left and then the right edge of a plate in the full-resolution frame,
and the page and terminal show the plate width once the frame is fitted inside
1536x864 with its aspect kept (a 4:3 frame is pillarboxed). Ctrl-C stops it.

### Split: `plates.py split`

```bash
python3 tools/plate-labeler/plates.py split --data <data> --test-only-site <site> --dev-share 0.3
```

- Every pass at the test-only site is `test`, and so is every other pass of a plate
  seen there.
- Other readable passes go to `dev` when a hash of the folded plate falls below the
  development share, else `test`, so one plate is never on both sides. An unreadable
  pass goes by a hash of its `pass_id`. A pass with no answer yet keeps an empty
  `part`; their count is printed.
- Rerunning with a different `--test-only-site` or `--dev-share` than `split.json` holds exits without writing; deleting `split.json` splits afresh, which is safe only before anything was tuned or scored.
- A training crop is `excluded` when its site is the test-only site or its folded plate
  is in `dev` or `test`; otherwise it is `train`.
- Writes `split.json` with the test-only site and development share.

### Check: `plates.py check-split`

```bash
python3 tools/plate-labeler/plates.py check-split --data <data>
```

Exits non-zero and lists the plates when any folded plate is in more than one of
`train`, `dev` and `test`, or when a training crop comes from the test-only site.

### Progress: `plates.py stats`

```bash
python3 tools/plate-labeler/plates.py stats --data <data>
```

Prints each SPEC-251 target with `ok` or `short`: eligible passes (readable, with a
plate), distinct plates, sites and night passes in `test`; test passes from the
test-only site; eligible passes in `dev`; distinct plates in `train`; the auto-label
sample size and error rate; blind second answers given against the passes picked for
them. Also printed: the blind disagreement rate with its Wilson 95 % interval, and
distinct folded plates per site. A missing file counts as empty.
