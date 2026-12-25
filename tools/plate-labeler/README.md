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

`plates.py` and `review.py measure` need only the Python 3.11 standard library. The
other review modes read frames with OpenCV, and `propose.py` and `review.py passes` call
the vision service through the `anthropic` package. `requirements.txt` pins both:

```bash
cd tools/plate-labeler
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

Tests, from the repository root (no network, no vision model):

```bash
python3 -m unittest tools/plate-labeler/test_plates.py tools/plate-labeler/test_propose.py tools/plate-labeler/test_review.py
```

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

In the order a person uses them:

1. Write the first eight columns of `passes.csv` for the recorded passes.
2. `review.py passes`: answer every pass.
3. `plates.py split`, then `review.py blind`: the blind second answers.
4. The harvest in `tools/models`, then `propose.py`: training crops and their auto labels.
5. `review.py crops --sample 300`: check a fixed sample of the auto labels, before any
   other review of them; then, if wanted, `review.py crops` for the rest.
6. `plates.py split` again (same arguments) to place the new crops, `plates.py
   check-split` and `plates.py stats`. Run it after any relabelling of crops
   (`propose.py`, the crop review or a hand edit) and before training: a crop keeps the
   `part` it was given until `split` runs again, and the training scripts in
   `tools/models` refuse to start while `check-split` reports a problem.

Every review mode serves one page on `127.0.0.1` at a port the system picks, prints its
address and opens no browser; Ctrl-C stops it. Only requests addressed to
`127.0.0.1:<port>` or `localhost:<port>` are answered. Frames are read from
`<data>/clips/<clip>` and shown at their own resolution in a scrolling area; no frame or
crop is written to disk. Each answer is written at once, so closing the browser loses
nothing already answered, and a mode resumes where it stopped. In the text box, Enter
accepts; a refused answer or a server error is shown on the page.

### Proposals: `propose.py`

```bash
python3 tools/plate-labeler/propose.py --data <data> --model <model-id>
```

Sends each harvested crop in `<data>/crops/` with no answer yet to the vision service
and writes `proposal`, `state`, `proposal_confidence` and `unreadable` to `crops.csv`.
An answer that is readable with a confidence of at least 0.9 also becomes the `plate`
with `source` = `auto`. The model id has no default.

### First answers: `review.py passes`

```bash
python3 tools/plate-labeler/review.py passes --data <data> --model <model-id>
```

Shows every pass with an empty `readable`. Move the slider between `start_s` and
`end_s` to the frame where the plate is largest and whole, then click its left and
right edges. The server cuts the plate from the full-resolution frame, asks the vision
service for a proposal and fills the plate and state boxes; the page also shows the
plate width at 1536x864. If the proposal fails the page says so and you type the
plate. Accept (after any correction) or mark the pass unreadable. Only that writes the
row of `passes.csv`: `readable`, `plate`, `state`, `t`, `x1`, `y1`, `x2`, `y2` and the
`proposal` and `proposal_confidence` the server got for those clicks. A readable answer
needs a plate and the two clicks.

### Blind second answers: `review.py blind`

```bash
python3 tools/plate-labeler/review.py blind --data <data>
```

Shows the fixed tenth of the answered `dev` and `test` passes picked by a hash of
`pass_id` that have no second answer yet, at the frame and points the first answer
marked (an unreadable pass with no marked frame starts at `start_s`, with the slider).
The page receives no proposal and no first answer, and this mode never loads the
vision service. Each answer appends `pass_id`, `readable` and `plate` to
`second_pass.csv`. Known limit: when the first answer was unreadable there is no
marked position to show, so the missing box tells the second reader that the first
answer was unreadable.

### Auto labels: `review.py crops`

```bash
python3 tools/plate-labeler/review.py crops --data <data> --sample 300
python3 tools/plate-labeler/review.py crops --data <data>
```

Shows the full-resolution frame of each crop at its `t` with the harvested box and the
auto label. Accept, type a correction and accept, or mark the crop unreadable.

- With `--sample N`: N crops drawn with a fixed seed from those with `source` = `auto`
  and those already in `auto_sample.csv`. The draw is the same on every run only while
  that pool is unchanged, so do the sample check before any other review of the auto
  labels; answered ones are skipped. Each answer appends `crop_id` and `correct` (`1` for accept, `0`
  otherwise) to `auto_sample.csv`. A correction or an unreadable mark also fixes the row
  in `crops.csv` as below; an accepted crop keeps `source` = `auto`.
- Without it: every crop with `source` = `auto`. Accept sets `source` = `person`; a
  correction sets the new `plate` and `source` = `person`; unreadable sets
  `unreadable` = `1`, an empty `plate` and `source` = `person`.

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
- Rerunning with the same arguments after more passes were answered can move a plate
  from `dev` to `test`, when that plate has since been seen at the test-only site. Make
  the split final before anything is tuned on `dev`.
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
It also prints one line with the count of answered passes that have no `part` and one
with the count of crops that have no `part`; run `split` to place them.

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
