# Review Rules

Canonical copy: `nexus-home/ci/REVIEW.md`. Every repo carries a verbatim copy.

This file is the checklist for every review: Codex, Copilot code review and Claude Code
Review apply it directly, and the reviewer that `requesting-code-review` dispatches reads
it as well. P0 and P1 are that skill's Critical and Important. Only P0 and P1 become
review comments; the closing summary below goes in the review body. A subagent reviewer
also reports Minor findings, which implement-loop records in its ledger; the bots do not
report them at all.

## One pass, every finding

Each round of review costs a push and a re-review, so the first review must be complete.

- Read the whole change before writing anything: every changed file, the spec or issue
  the PR links, and the code each change calls or is called by.
- Report every P0 and P1 you find in that one review. Do not stop after the first few,
  and do not hold any back for a later round.
- When the same mistake appears in several places, report it once and list every
  `file:line` where it occurs.
- On a later push, check that each earlier finding is fixed, then review the new commits
  with the same care. If you find a P0 or P1 in code an earlier round already covered,
  report it and mark it "missed earlier".

## What to report

Report only problems that would ship a wrong result, open a security hole, or lose
data. Mark each one:

- **P0**: breaks production, leaks data across tenants or to the public, loses or
  corrupts data, or exposes a secret.
- **P1**: a correctness or security bug a user or attacker can reach, a broken
  AGENTS.md rule, a missing or contradicted acceptance criterion from the linked spec,
  or anything the checklist below grades P1.

For every finding, give the `file:line` evidence, say what goes wrong and when, and say
how to fix it unless the fix is obvious. If you cannot point at a line, do not post the
finding.

## The checklist

1. **The spec.** When the PR links a spec (`Closes #N`, a `spec:SPEC-NNN` label, or a
   vault record in the diff), check each acceptance criterion against the code. A
   criterion that is missing, half-built or contradicted is P1. A departure from the
   spec is P1 unless the PR or the spec's ledger records why. If the code follows the
   spec faithfully but the spec itself is wrong, say so as a finding against the spec,
   not the code.
2. **The spec is a vision, not a list.** Where the spec says nothing, what a reasonable
   user of this software would expect is still a requirement. Grade such a finding by
   its effect on that user, not by whether the spec mentions the case.
3. **AGENTS.md.** Check each changed file against every rule in the repo's AGENTS.md
   that applies to it, including its `## Code Review Rules` section. A broken rule is
   at least P1.
4. **Tests.** New non-trivial logic (a branch, a loop, a parser, auth, money, data
   migration) that no test exercises is P1. Judge test evidence by what it shows: a PR
   or ledger that claims test-first must show the test failing for the intended reason
   before the fix. A setup or environment failure offered as that failure, or tests
   written after the code offered as test-first, is P1 against the claim. Tests honestly
   labeled tests-after are no finding on their own; grade the behavior they cover.
5. **Never state what you have not read.** A rendered assertion (an empty state, an
   all-clear, a count, a verdict) derived from a defaulted value such as `data ?? []`
   or `x?.n ?? 0`, rather than from the query's loading and error state, is P1.
   "Still loading" and "failed" must not read as a real answer.
6. **Migrations and compatibility.** A schema change without a safe forward migration,
   an edit to a migration that may already be applied, or a change that breaks an
   existing client, stored data or a wire message without the version bump AGENTS.md
   requires is P1 or worse.
7. **Edges.** Errors, empty input, retries and concurrency.

## What not to report

- Style, formatting, naming or import order. CI enforces those.
- Generated files: lockfiles, codegen output (OpenAPI, protobuf, API types), build
  output, snapshots, vendored code and knowledge-graph exports.
- Suggestions, refactors, praise and "consider" comments that fix no bug.
- Anything already raised on the PR and not yet answered.
- A finding the author answered with evidence that it is wrong, unless you can show
  where that evidence fails.
- Whether a change went through implement-loop or requesting-code-review. The PR's
  ledger is the evidence, not the diff.

## Close every review with

- **Verdict:** ready, ready once the findings are fixed, or not ready, with one line
  saying why.
- **Findings:** all of them, or "No P0 or P1 findings."
- **Declined to judge:** each behavior you considered and set aside as outside the
  spec or this PR, one line each with the reason. Write "none" if you set nothing aside.
- **Could not check:** tests or gates you could not run, files too large to read, and
  behavior that depends on runtime state, hardware or another repo.
