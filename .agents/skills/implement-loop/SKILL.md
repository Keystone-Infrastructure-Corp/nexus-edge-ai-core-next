---
name: implement-loop
description: Edge extension of the Nexus implement-loop; use to implement, finish, or harden an edge feature to spec without hand-holding.
---

# Implement Loop — Edge extension

Entry point for edge work. Read `AGENTS.md` and `.github/workflows/ci.yml`; their
hardware, privacy, license, wire, security, validation, accessibility and error-handling
rules bind. Carry forward the user's existing authorizations.

Resolve the tooling root once, before leaving the checkout: `NEXUS_HOME`, then
`CLAUDE_PLUGIN_ROOT`, then the sibling `../nexus-home`. Read its
`.agents/skills/implement-loop-core/SKILL.md` and use the same source for every helper.
Resolve and check the executable explicitly; plugin loading does not guarantee PATH:

```bash
tooling_source="${NEXUS_HOME:-${CLAUDE_PLUGIN_ROOT:-../nexus-home}}"
NEXUS_TOOLING_ROOT=$(CDPATH= cd "$tooling_source" && pwd -P) || exit 1
NEXUS_IL="$NEXUS_TOOLING_ROOT/bin/nx-il"
test -x "$NEXUS_IL" || exit 1
"$NEXUS_IL" check-core --config .agents/implement-loop.config
```

Call the absolute `$NEXUS_IL` from then on. A missing source or dependency goes through
explicit setup before the run; units do not install or upgrade agent tooling. Where
this extension is stricter than the core, it wins for this repository.

## Workspace

```bash
"$NEXUS_IL" start . <slug>   # from the edge checkout: /tmp/nx-<slug>-edge, branch, ledger
```

`$TOP` below is the worktree path `nx-il start` prints (`/tmp/nx-<slug>-edge`); set `TOP=<that path>`
in every shell that runs a gate, since each command starts in a fresh shell.

- Base `origin/main`. Every Rust worktree has a distinct `CARGO_TARGET_DIR` (the `export`
  line it prints, `/tmp/nx-<slug>-target-edge`); a unit's is
  `/tmp/nx-<slug>-target-u-edge-<unit>`. Never share compiled artifacts between trees.
- Ledger: `$TOP/.implement-loop/<slug>.md` (gitignored) for an edge-only task; a cross-repo
  task uses the cloud ledger. Record canonical path, branch, base, target directory, and
  owned processes.
- Refresh/rebase the integration tree onto `origin/main` before dispatch and before every
  top-level commit, per `AGENTS.md`, preserving local work; resolve conflicts and rerun
  affected gates if the base changes. A PR follow-up or `@claude` run never rebases,
  per the core.
- Record each original dispatched base SHA in the ledger; it never changes for that unit
  even if origin/main or the integration tree advances. Units never rebase or merge;
  redispatch from a fresh pinned base when needed. When accepting a report, the ancestor
  check uses the ORIGINAL dispatched base from the ledger — never substitute an
  agent-reported replacement base — and every commit in
  `<original-dispatched-base>..<unit-head>` must be allowlisted.

## Agents and top-level-only files

- Strongest-tier implementation units go to `Nexus Edge Coding`
  (`.github/agents/nexus-edge-coding.agent.md`). It pins Claude Opus 5 in its frontmatter,
  so a per-dispatch `model` does not reach it — a cheap-tier unit goes to the default agent
  instead. Use strong judgment for design, security, wire/hardware work and review.
- Top-level only, never in an allowlist (enforced by `nx-il verify-report` from
  `top-level-only` in `.agents/implement-loop.config`): generated wire bindings, generated TS
  types (`ui/src/api/types/`), lockfiles, and cloud vault records.

## Unit prompt

Render with `"$NEXUS_IL" unit-prompt --superpowers "$SUPERPOWERS_CONTEXT" --tdd "$TDD_CONTEXT" --short edge --extra .agents/implement-loop.unit-lines ...`;
that file holds this repo's lines (target directory, base pinning, `npm ci`, E2E, report
fields). When verifying a report, pass the ORIGINAL dispatched base from the ledger as
`--base`, never one the agent reports.

Resolve the Superpowers source for the selected host and record its package, version,
revision, absolute skill/resource paths and activation evidence in `SUPERPOWERS_CONTEXT`.
Set `TDD_CONTEXT` for each unit with requirement/source, applicability and reason, using
the core's `references/superpowers.md` contract. The rendered prompt embeds that policy;
workers read the full applicable upstream skill. Nexus remains the sole controller,
with the existing worktrees, ledger, independent review and cleanup. A missing required
source blocks dependent behavior/refactor work. Documentation and configuration use
explicit impact-appropriate validation; never present an environment failure as RED.

For UI work, use the repository-local Impeccable package and the shared core's design
handoff. Resolve `"$NEXUS_TOOLING_ROOT/bin/nx-impeccable"` from the same tooling source
and run `context "$TOP"` only after setup verifies that host/runtime. There is no raw
upstream-launcher fallback. Preserve existing product/design context; Windows and live
engine commands remain unqualified. Backend work does not require UI tooling.

## Criteria details

<!-- Criteria numbers match the shared core; criterion 4 is inherited. -->
<!-- markdownlint-disable MD029 -->

1. **Spec/ADR conformance** — satisfy matching cloud vault records, acceptance criteria,
   and every applicable edge hard rule; cite requirements and source evidence.
2. **Mock/visual fidelity** — UI matches the approved mock in layout, behavior, loading,
   empty/error states, themes, and responsive viewports. Locate or extend the mock first;
   compare rendered implementation and mock at matching states.
3. **Regression coverage** — for bugs establish root cause and write a reproducer before
   fixing. Skipped hardware/model smoke tests and unavailable runtimes are unverified.
   Default features and macOS do not prove Linux, GStreamer, ONNX/EP, Hailo, or real
   hardware correctness.
5. **Engineering record** — edge has no local vault: find the cloud repository and use its
   own isolated worktree, rules, numbering, and templates under `.obsidian-vault/`. Never
   fabricate a vault in edge or edit the cloud primary checkout. Record-worthy edge work
   needs a paired cloud deliverable; update it in each behavior-changing pass and carry
   both SHAs.

<!-- markdownlint-enable MD029 -->

## Gates

Edge repo gates, from its `$TOP`, with the tree's private `CARGO_TARGET_DIR` (use the exact
commands in `AGENTS.md` and `.github/workflows/ci.yml`):
`cargo fmt --all -- --check` · `cargo check --locked --workspace --all-targets` ·
`cargo clippy --locked --workspace --all-targets -- -D warnings` ·
`cargo test --locked --workspace --no-fail-fast` · `cargo xtask check-models` ·
`cargo xtask check-span-cardinality` ·
`cargo test --locked -p nexus-types --features ts` ·
`git diff --exit-code -- ui/src/api/types/` ·
`test -z "$(git ls-files --others -- ui/src/api/types/)"`.
Include CI's ORT session tuning/engine prewarm tests, linked Hailo lint, and release EP
feature lint; consult the workflow for exact feature sets. Linux-gated code needs Linux
verification. For changes touching GStreamer/ORT feature paths or Linux-only code, require
the label-gated `system-libs` CI job (add its PR label); otherwise report that gate as
unverified. It runs the `nexus-pipeline` `gstreamer`/`gstreamer-webrtc`,
`nexus-inference` `ort,ep-cpu`/`ort,ep-cuda`, `nexus-engine` `gstreamer`/`gstreamer-webrtc`,
and `nexus-reid` `ep-cpu` `cargo check --locked` variants from `.github/workflows/ci.yml`.
No cloud `cargo deny`, cloud RLS, migration, or Azure gates are invented for edge; licence
review still applies.
Edge UI: first `(cd "$TOP/ui" && npm ci)` (Node 22), then
`npm --prefix "$TOP/ui" run lint` · `npm --prefix "$TOP/ui" run typecheck` ·
`npm --prefix "$TOP/ui" run test` · `npm --prefix "$TOP/ui" run build` ·
run `npm --prefix "$TOP/ui" run e2e:install` once per machine before first E2E, then
`E2E_PORT=<private-port> npm --prefix "$TOP/ui" run e2e` under the ownership rules in `e2e-ownership.md` beside this file.
