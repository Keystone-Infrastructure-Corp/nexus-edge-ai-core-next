# reid-eval

Offline measurement of how well a person re-identification embedding model
separates people, on video clips you record yourself. It exists so the choice
of embedding model rests on a cross-camera measurement with known answers. It
changes no engine code.

Models compared: `dinov2_s` (from the repository `models/` folder),
`osnet_x1_0` and `osnet_ain_x1_0` (exported by `export_osnet.py`). A model
whose file is missing is skipped with a note.

## What it measures, and what it cannot

For each model it reports recall at 1% and at 5% false matches (the share of
same-person pairs that are closer than all but 1% or 5% of different-person
pairs), for single crops and for track averages, plus CPU milliseconds per
crop on one thread.

- Label-free (always): positives are the same track seen at least 2 s apart,
  negatives are different tracks in the same frame. This is same-camera only.
- Labelled (`--labels`): cross-camera recall (same person on two cameras vs
  different people on two cameras) and same-camera recall (same person, same
  camera, different tracks vs different people on that camera).

It cannot tell you about people, lighting or cameras you did not record, it is
only as good as the person detector and the simple IoU tracker (a track that
swaps two people poisons its crops), and a small walk gives wide error bars.

## Setup

```bash
cd tools/reid-eval
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

The detector and DINOv2 files, `yolo26n_1024x576.onnx` and `dinov2_s_224.onnx`,
are read from the repository `models/` folder (`--models` to override).

Tests: `python test_reid_eval.py`.

### OSNet models

The OSNet model definitions come from the author's public `torchreid`
repository (KaiyangZhou/deep-person-reid); use `torchreid/models/osnet.py` and
`osnet_ain.py`. The MSMT17 checkpoints (`osnet_x1_0_msmt17*`,
`osnet_ain_x1_0_msmt17*`) come from its model zoo. Neither is vendored here.

The weights were trained on a research-only dataset (MSMT17). Production use is
cleared for `osnet_ain_x1_0` only; `osnet_x1_0` is for measurement.

```bash
python export_osnet.py --torchreid <dir with osnet.py and osnet_ain.py> \
  --weights <dir with checkpoints> --out reid-eval-work/onnx
```

Checkpoints are loaded only through an allowlisted unpickler; a zip-format
checkpoint is refused, and there must be exactly one checkpoint per variant.
`osnet.py` and `osnet_ain.py` are executed by the export script, so take them
from a commit you have read.

## Guided walk

Run this only at a test site you control, with every participant's consent.

1. Use at least 6 people, two of them dressed alike, and at least 4 cameras
   with different views.
2. Each person walks the same route alone, past every camera, TWICE, a few
   minutes apart. Then the whole group walks it together. The two solo passes
   matter: same-camera pairs only count when they come from different clips or
   at least 30 s apart, so they come from separate passes and not from one
   broken track.
3. Record one file per camera per walk. Name it `<camera>__<walk>.mp4` (the
   camera is the file stem up to the first double underscore, or the whole
   stem), for example `door__p1.mp4`, `door__group.mp4`.
4. Write the schedule down as a CSV with header `clip,start_s,end_s,person`:
   between `start_s` and `end_s` of that clip, the only person in view is
   `person` (a short name you choose, such as `p1`). The clip is the file stem.
   The solo walks give the labelled windows; the group walk has no rows and is
   scored label-free. Labels apply per crop inside the window: a crop outside
   every window is unlabelled. A still false detection (a poster, a reflection)
   inside a labelled window is labelled as that person, so check the printed
   counts.

```
clip,start_s,end_s,person
door__p1,0,40,p1
hall__p1,3,45,p1
door__p2,0,38,p2
```

## Run

```bash
python reid_eval.py --clips <dir of videos> --labels schedule.csv
```

Other options: `--models`, `--osnet` (default `<work>/onnx`), `--work`
(default `./reid-eval-work`, holds every cache and output; delete it when the
clips change, the tool also stops if it notices). Without `--labels` only the label-free table is printed.

Every crop is stored at 128x256, so without `--frame` a model sees at most
that. `--frame <the size your engine embeds from>` (for example
`--frame 512x288`) cuts each crop from the frame scaled to fit that size first (aspect ratio kept), and
is the comparison that matches production.

## Reading the output

One block per model, per mode. Each row is `recall@1%` and `recall@5%`
(higher is better), median cosine distance for same-person and
different-person pairs (the further apart the better), and the pair counts
behind them. "too few pairs" means the walk did not produce enough to score.
Recall at 1% needs about 1,000 different-person pairs and is shown as `n/a`
below that (5% needs 200); more people and passes give tighter numbers.
Cross-camera recall is the number that matters for matching across cameras.
Compare models on the same clips only.

## Privacy

Recordings, crops and embeddings of people never leave the machine. They are
never committed, attached to a pull request or uploaded to CI (`.gitignore`
allows only source, README and requirements; do not force-add anything else). Delete
the clips and the work folder when the measurement is recorded.
