# AGENTS.md — Guidance for Coding Agents

**Preferred model:** Claude Opus 5 when available; the host's or operator's choice wins.

## What this repo is

The **edge engine** for Nexus Edge AI: a Rust workspace for on-premises camera appliances
(GStreamer pipeline, ONNX-Runtime inference, tracking, rules, clip recording, local
admin/UI, WSS tunnel client). It works **without any cloud**. The cloud control plane is
the sibling repo `nexus-cloud-console`; the only contract is the wire protocol in
[nexus-cloud-protocol](crates/nexus-cloud-protocol) and
[nexus-cloud-client](crates/nexus-cloud-client).

Edge docs: [INSTALL](docs/INSTALL.md), [HARDWARE_MATRIX](docs/HARDWARE_MATRIX.md),
[DEV_NOTES](docs/DEV_NOTES.md). Architecture, milestones and the wedge plan live in the
cloud repo's `docs/edge-core/` and `docs/product/`.

## Setup

Clone `nexus-home` beside this repo. From this repo, run
`../nexus-home/bin/nexus-setup --host claude --repo edge`
for Claude. For Codex, use `--host codex`. Add `--role ui` for UI work,
and add `--check` for the read-only doctor. Setup installs only missing pinned
dependencies and reports existing-source conflicts for explicit resolution.
A run without `--host` is legacy maintenance, not dependency readiness.

For an isolated worktree, pass `--repo edge=/absolute/worktree`
instead of relying on sibling discovery. Pass
`--vault-root /absolute/cloud/.obsidian-vault` when the owning cloud vault
is not in the standard sibling layout.

## Hard rules

`R1`–`R8` refer to the cloud repo's `docs/REPO_BOUNDARY.md`.

1. **License: AGPL-3.0-or-later** ([LICENSE](LICENSE), workspace `Cargo.toml`). New
   top-level deps must be AGPL-compatible: review enforces Apache-2.0, MIT,
   BSD-2/3-Clause, ISC, MPL-2.0, Unicode-DFS-2016, AGPL-3.0, GPL-3.0 and rejects
   proprietary or unspecified licenses. There is no `cargo deny` gate (no `deny.toml`).
   - **No Azure SDKs** (`azure_storage_blobs` or any azure-\* crate; R2). Azure I/O goes
     through cloud services over the wire; blobs are PUT to SAS URLs with `reqwest` only.
   - ONNX weights loaded by `ort` from [models/](models/) at runtime are data, not linked
     code, so AGPL copyleft does not reach them.
2. **Model licenses (`cargo xtask check-models`).** Every file in
   [models-manifest.json](models/models-manifest.json) declares `license` (exactly one of
   `Apache-2.0`, `MIT`, `BSD-3-Clause`, `Apache-2.0 WITH LLVM-exception`, `AGPL-3.0`,
   `GPL-3.0`) and `weights_dataset_license` (e.g. `COCO:CC-BY-4.0`). A dataset tagged
   `research`, `academic`, `non-commercial` or another denylisted token is an
   error, unless `CLEARED_DATASETS` in [xtask](xtask/src/main.rs) names that exact id and
   value: add one only when the owner has cleared those weights and a cloud ADR records
   it. A weights file in `--models-dir` that no manifest `path` names is an error.
   **No face-recognition model at the edge in v1 (hard product invariant).** Names
   containing (any case) `AdaFace`, `ArcFace`, `InsightFace`, `Buffalo`, `FaceNet`,
   `SphereFace`, `CosFace` or `MagFace` fail unconditionally. Body and clothing
   appearance (DINOv2-S default, OSNet-AIN x1.0 opt-in) is the substrate.
3. **Repo boundary is sacred (R1–R3).** No cloud-side crate here; the cloud never
   depends on this repo. The only cross-repo artifact is the generated
   [v1.rs](crates/nexus-cloud-protocol/src/v1.rs) plus `v1.CHECKSUM` of the cloud's
   `proto/v1.json`. Only the cloud's `check-wire-parity` checks it: it reads our `main`
   and fails when the cloud accepts an edge message or bus topic our mirror or non-test
   source lacks.
4. **Wire version follows the cloud's `v`.** Breaking changes start in the cloud and
   arrive via `cargo xtask sync-cloud-protocol --core <path>`, run from the cloud repo;
   never hand-edit the vendored copy (see the cloud's `docs/WIRE_PROTOCOL.md`).
5. **Fail-open locally (R6).** Detection, recording, rules and local admin/UI work
   without the cloud; cloud features degrade to local-only and never block the pipeline.
6. **No camera credentials over the tunnel (R5b).** RTSP URLs, ONVIF secrets and
   per-camera credentials stay on the edge. A cloud `rpc_call` that creates a camera is
   opaque pass-through to the local admin API.
7. **Re-ID privacy.** The future `crates/nexus-reid` emits appearance embeddings only,
   never face embeddings. Sightings go up as `entity_sighting` envelopes
   tagged with a per-core opaque `entity_local_id`; the cloud assigns identity, and the
   edge never calls an identity-resolution API. Local SQLite never stores `name`,
   `email`, `phone` or any personal identifier with `entity_local_id`; M6 operator labels
   live in a separate table that never replicates. A plate token made with the org's
   plate key, and plate text sealed to the org's public key, are not personal identifiers
   for this rule and may be stored with `entity_local_id` in the plate spool. A plate
   token may also be stored in the plate list file and in `plate_suppressions`; neither is
   ever part of the diagnostics bundle, and a token is never written to `events`, a
   tracked object's attributes, the bus or a log. Plate text itself is never written to
   disk, a log or the diagnostics bundle.
8. **One `nexus-engine` process; privileged work is sudoers-gated (R8).** The engine runs
   as the unprivileged `nexus` user under `nexus-engine.service`: no Docker, no sidecar
   updater, no shared socket. OTA privileged work goes only through the root-owned
   applier `/usr/local/sbin/nexus-apply-release`, the single argv-independent grant in
   [nexus-update](deploy/sudoers.d/nexus-update); it delegates deps to
   `/usr/local/sbin/nexus-apply-deps`. Both stay outside the OTA-writable tree and
   enforce their own arg/package allowlists. Never add per-command sudoers rules or
   general `apt`, `tar`, `ln`, `systemctl` or `rm` power. See
   [OTA update handler](docs/DEV_NOTES.md#ota-update-handler-phase-9).

## Code Review Rules

Apply `REVIEW.md`. Any break of hard rules 1–8 is at least P1: check each changed
dependency, model, wire file, cloud-dependent path, credential or identifier store, and
privileged command against them. Also flag test gates on `cfg(debug_assertions)`.

## Coding principles

1. **Think first.** State assumptions; ask when the answer changes the design
   (`implement-loop` records it and continues).
2. **Simplicity.** Nothing speculative.
3. **Surgical changes.** Touch only what the task needs, in the surrounding style.
   Mention unrelated dead code (above all under `#[cfg(...)]` gates), don't delete it.
4. **Goal-driven.** Plan as `step → verify:` pairs that name a real gate from Commands.

### Debugging and review

Follow `systematic-debugging`, `requesting-code-review` and `receiving-code-review`.
These bind even when no skill loads:

- **No fix without a root cause.** Reproduce; instrument each stage boundary once
  (camera → GStreamer → inference → tracker → rules → sinks, or engine → tunnel → cloud)
  to find the break; write the failing test first. **Three failed fixes
  means the design is wrong.** Once root-caused, look for siblings.
- **Every code change runs `implement-loop`; every review runs `requesting-code-review`.**
  A unit or reviewer the loop dispatches is part of that run and starts no other. The
  fresh reviewer gets the base/head SHAs and requirements, never this session's history.
  Verify each finding, push back with reasons, clarify unclear items first; no
  performative agreement.

- **Shared methods, one controller.** The core's `references/superpowers.md` adapts
  Superpowers design, TDD, debugging and verification methods to Nexus. Nexus owns
  routing, worktrees, the ledger, review and cleanup. Every unit receives its verified
  host source and explicit TDD applicability. Bugs and changed behavior need an observed
  intended failing test before the fix, then green; refactors need characterization.
  Documentation, configuration and visual-only work use appropriate validation. Keep
  tests-after honest; an environment error is not RED. Ponytail advises within these
  rules. UI work follows repository-local Impeccable and the core's verified context
  handoff, preserving existing product/design context.

Context budget: search before opening files, read definers before consumers, skip
re-reads and large generated files.

## Commands

The local admin console is [ui/](ui/): npm and `package-lock.json`, never pnpm (CI:
`npm ci`, Node 22).

- Rust: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D
  warnings`, `cargo test --workspace`, `cargo xtask check-models`,
  `cargo xtask check-span-cardinality`, and `cargo test -p nexus-types --features ts`, after which
  `ui/src/api/types/` must show no diff.
- UI, from `ui/`: `npm ci`, `npm test` (Vitest), `npm run` `dev`, `lint`, `typecheck`,
  `build`, `e2e` (Playwright; `e2e:install` once).
  E2E serves `ui/dist` from `target/debug/nexus-engine`: first `npm run build` and, from
  the root, `cargo build -p nexus-engine --features test-injection`.

**CI gates:** all of the above except `dev`, plus `cargo check`. Clippy uses
`[workspace.lints.clippy]` in the root `Cargo.toml` (`clippy.toml` allows `unwrap`/`expect`/`panic`/prints in tests).
`system-libs` (GStreamer + ORT on Linux, `models-v6` smoke tests) runs on pushes to
`main` and on PRs labelled `system-libs`.

**Linux-gated code:** macOS clippy misses `#[cfg(target_os = "linux")]` blocks and `nix`
integer widths; after touching them, run CI's clippy in a Linux container before pushing.

## Conventions

- `rust-toolchain.toml` matches the cloud repo's so codegen is identical.
- Crates are `nexus-<domain>`, one responsibility each; cross-crate APIs go in
  `nexus-types` or `nexus-bus`.
- Cargo features gate optional hardware (`gstreamer`, `ep-*`, `gstreamer-webrtc`) and
  `test-injection`. NEVER gate testing behaviour on `cfg(debug_assertions)`.
- **Per-camera frame contract:** one RGB 16:9 supervisor frame on the stride-32 ladder
  (512×288 / 1024×576 / 1536×864) feeds detector, tracker and re-ID;
  `CameraBehavior::supervisor_width` can analyse at a larger rung than the model input.
  Models are native 16:9: no stretch, no letterbox. The camera→supervisor step does
  letterbox a non-16:9 camera (`videoscale add-borders=true`). Clips record at native
  resolution, so scale bboxes by each clip's `frame_width`/`frame_height` from the tracks
  API; never hard-code. See `supervisor_frame_for` in
  [source.rs](crates/nexus-pipeline/src/source.rs) and
  [yolo.rs](crates/nexus-inference/src/yolo.rs).
- **UI:** TanStack Router in `ui/src/router.tsx`, one page per route in `ui/src/pages/`,
  typed clients in `ui/src/api/`. Server state uses TanStack Query, never hand-rolled `useEffect` +
  `fetch`. Forms `react-hook-form` + `zod`, toasts `sonner`, icons `lucide-react`.
  Playwright (`ui/e2e/`) stays at `workers: 1`: admin settings are a global singleton.

## Workflow

1. **Rebase before committing:** `git fetch && git rebase origin/main`; never a merge
   `git pull`. `implement-loop` units (pinned SHA), PR follow-ups and `@claude` runs
   never rebase, and units never merge (see `implement-loop`).
2. Pick a step from the wedge plan or a milestone doc; cross-repo work gets companion PRs.
3. One PR per logical change, titled `[<crate>] <verb> <object>`, or
   `[Phase N · Step M] <verb> <object>` for wedge work.
4. **Vault:** none here. ADR-, SPEC- or BUG-worthy changes get a record in the cloud
   repo's `.obsidian-vault/` in the same PR pair; follow `nexus-vault`.

## Factory builds

- Factory work orders are issues labelled `factory:<size>` and `spec:SPEC-NNN`. Specs for
  this repository live in the cloud vault, which a factory runner here cannot read, so edge
  specs normally build locally (`factory:large`). A `factory:small` edge work order must
  carry its full task in the issue body.
- An Actions build runs in a read-only `build` job and hands back a bundle. A controller job
  on `main` delivers it through the recovery journal as `nexus-factory-writer[bot]`. All run
  state lives in nexus-home, never in this repository.
- This repository is public: a build's bundle and handoff artifacts are downloadable by any
  signed-in GitHub user for their one-day retention (owner ruling 2026-12-25).
- The canonical workflow is nexus-home's `ci/.github/workflows/claude.yml`. Change it there,
  never here; the copy here is byte-identical.

## Field notes

Before debugging env, CI or test trouble, scan `.agents/memory/INDEX.md`; record a new
trap there in the same PR.

## Terminal output

Never stream unbounded output into chat; follow `nexus-terminal-output`.
`scripts/run-capped.sh` defaults to a shared log, so set `LOG=` per checkout:
`LOG=$(mktemp -t nexus-cmd) scripts/run-capped.sh cargo test --workspace`. SSH to edge
boxes: `ssh-remote-ops`.

## Out of scope (do not propose without discussion)

A frame source that bypasses the supervisor frame, and
new non-trivial deps without a license and binary-size justification in the PR.
