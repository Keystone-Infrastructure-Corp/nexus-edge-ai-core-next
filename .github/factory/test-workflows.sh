#!/usr/bin/env bash
# Canonical copy: nexus-home/ci/.github/factory/test-workflows.sh. Copy it verbatim.
# Offline test for the factory workflows in ../workflows. Job `if:` rules are evaluated
# in node against sample events; step `run:` blocks run under `bash -e`, as Actions runs
# them, with a stub gh on PATH. A workflow this repo has not adopted is skipped.
# shellcheck disable=SC2016 # single-quoted JSON and jq programs are literal
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
WF="$HERE/../workflows"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
fail=0
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1"; fail=1; }

# The `run: |` block of the step named $2 in workflow $1, de-indented. A step another job
# reuses carries a YAML anchor line (`- &id`), so its name sits on the next line.
step() {
  awk -v want="name: $2" '
    !f && ($0 == "      - " want || $0 == "        " want) { f = 1; next }
    f && /^ *run: \|$/ { match($0, /^ */); ind = RLENGTH; r = 1; next }
    r { match($0, /^ */); if ($0 !~ /^ *$/ && RLENGTH <= ind) exit; print substr($0, ind + 3) }
  ' "$1"
}

# The job-level `if: >-` rule in workflow $1, folded onto one line.
job_if() {
  awk '/^    if: >-$/ { f = 1; next } f { if ($0 !~ /^      /) exit; sub(/^ +/, ""); printf "%s ", $0 }' "$1"
}

# Evaluate a GitHub expression as JavaScript against a `github` context. contains()
# ignores case as GitHub's does; == compares exactly, which these rules rely on. A
# missing property throws, which fails the case loudly. VARS is the `vars` context: a running
# factory unless a case sets it.
cat >"$TMP/eval.mjs" <<'JS'
const [expr, ctx, needs = '{}'] = process.argv.slice(2);
const low = (v) => String(v ?? '').toLowerCase();
const contains = (a, b) => (Array.isArray(a) ? a.some((v) => low(v) === low(b)) : low(a).includes(low(b)));
const fromJSON = (s) => JSON.parse(s);
const toJSON = (v) => JSON.stringify(v, null, 2);
const vars = JSON.parse(process.env.VARS ?? '{"FACTORY_STOP":"false"}');
const f = new Function('github', 'contains', 'fromJSON', 'toJSON', 'needs', 'cancelled', 'vars', `return (${expr});`);
console.log(Boolean(f(JSON.parse(ctx), contains, fromJSON, toJSON, JSON.parse(needs), () => false, vars)));
JS

# rule <workflow> <run|skip> <case> <event_name> <event JSON body>
rule() {
  local ctx got
  ctx="{\"repository\":\"o/r\",\"event_name\":\"$4\",\"event\":{$5}}"
  if ! got=$(node "$TMP/eval.mjs" "$(job_if "$1")" "$ctx" 2>&1); then bad "$3: $got"; return; fi
  if { [ "$2" = run ] && [ "$got" = true ]; } || { [ "$2" = skip ] && [ "$got" = false ]; }; then
    ok "$(basename "$1") if: $3 -> $2"
  else
    bad "$(basename "$1") if: $3 -> got $got, want $2"
  fi
}

# Stub gh: log each call; `pr view` prints GH_FORK, or applies the caller's --jq to GH_PR (every call fails when GH_FAIL=1);
# `issue view` applies the caller's --jq to GH_LABELS; `api` to GH_COMMENTS (the
# server's `since` filter is not applied: fixtures are post-start), or a pull request's
# files to GH_FILES.
mkdir -p "$TMP/bin"
cat >"$TMP/bin/gh" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf 'gh %s\n' "$*" >>"$GH_STUB_LOG"
[ "${GH_FAIL:-0}" = 1 ] && exit 1
jq=""; prev=""
for a in "$@"; do [ "$prev" = --jq ] && jq="$a"; prev="$a"; done
case "$1 $2" in
  "pr view") if [ -n "${GH_PR:-}" ]; then printf '%s' "$GH_PR" | jq -r "$jq"; else printf '%s\n' "$GH_FORK"; fi ;;
  "issue view") printf '%s' "{\"labels\":$GH_LABELS}" | jq -r "$jq" ;;
  api*) if [[ "$*" == */files* ]]; then printf '%s' "${GH_FILES:-[]}" | jq -r "$jq"; else printf '%s' "$GH_COMMENTS" | jq -r "$jq"; fi ;;
esac
STUB
chmod +x "$TMP/bin/gh"
export PATH="$TMP/bin:$PATH" GH_STUB_LOG="$TMP/gh.log" REPO=o/r PR=5 ISSUE=9 GITHUB_RUN_ID=77 RUN_ID=77
SAME='"pull_request":{"head":{"repo":{"full_name":"o/r"}}}'
FORK='"pull_request":{"head":{"repo":{"full_name":"x/r"}}}'
SPEC='{"name":"spec:SPEC-086"}'
BADSPEC='{"name":"spec:SPEC-1; x"}'

# script <workflow> <step name> <marker>: extract a step to $TMP/step.sh, or fail.
script() {
  step "$1" "$2" >"$TMP/step.sh"
  grep -q -- "$3" "$TMP/step.sh" || { bad "$(basename "$1"): step '$2' not found"; return 1; }
}

C="$WF/claude.yml"
if [ -f "$C" ]; then
  m='"author_association":"MEMBER"'
  rule "$C" run "member @claude on an issue" issue_comment "\"comment\":{\"body\":\"@claude fix it\",$m}"
  rule "$C" skip "outsider @claude" issue_comment '"comment":{"body":"@claude fix it","author_association":"NONE"}'
  rule "$C" skip "member @claude review" issue_comment "\"comment\":{\"body\":\"@claude review\",$m}"
  rule "$C" skip "member comment, no mention" issue_comment "\"comment\":{\"body\":\"looks good\",$m}"
  rule "$C" run "review comment, same repo" pull_request_review_comment "\"comment\":{\"body\":\"@claude why\",$m},$SAME"
  rule "$C" skip "review comment, fork" pull_request_review_comment "\"comment\":{\"body\":\"@claude why\",$m},$FORK"
  rule "$C" skip "review comment @claude review" pull_request_review_comment "\"comment\":{\"body\":\"@claude review\",$m},$SAME"
  rule "$C" run "review body, same repo" pull_request_review "\"review\":{\"body\":\"@claude tidy\",$m},$SAME"
  rule "$C" skip "review body, fork" pull_request_review "\"review\":{\"body\":\"@claude tidy\",$m},$FORK"
  rule "$C" skip "review body @claude review" pull_request_review "\"review\":{\"body\":\"@claude review\",$m},$SAME"
  rule "$C" run "member opens issue with @claude" issues "\"action\":\"opened\",\"issue\":{\"title\":\"x\",\"body\":\"@claude add\",$m}"
  rule "$C" skip "outsider opens issue with @claude" issues '"action":"opened","issue":{"title":"x","body":"@claude add","author_association":"NONE"}'
  rule "$C" skip "factory:medium label (the build job's)" issues '"action":"labeled","label":{"name":"factory:medium"}'
  rule "$C" skip "factory:small label (the build job's)" issues '"action":"labeled","label":{"name":"factory:small"}'
  rule "$C" skip "factory:large label" issues '"action":"labeled","label":{"name":"factory:large"}'
  rule "$C" skip "factory:fix-ci, same-repo PR (the build job's)" pull_request "\"action\":\"labeled\",\"label\":{\"name\":\"factory:fix-ci\"},$SAME"
  rule "$C" skip "factory:fix-ci, fork PR" pull_request "\"action\":\"labeled\",\"label\":{\"name\":\"factory:fix-ci\"},$FORK"
  rule "$C" skip "a fix-ci controller dispatch" workflow_dispatch '"inputs":{"pr":"5","run":"77"}'

  # SPEC-140: nothing builds unless FACTORY_STOP is `false`; a missing variable reads as empty. A dispatched
  # controller still runs: it starts no build, and delivers the fix-ci build that was running when the stop came.
  jif() { awk -v j="  $1:" '$0 == j { f = 1; next } f && /^  [a-z]/ { exit } f' "$C" | sed -n 's/^    if: //p'; }
  fix="\"action\":\"labeled\",\"label\":{\"name\":\"factory:fix-ci\"},$SAME"
  for v in '{"FACTORY_STOP":"true"}' '{"FACTORY_STOP":""}' '{"FACTORY_STOP":"0"}' '{}'; do
    export VARS="$v"
    rule "$C" skip "member @claude, vars $v" issue_comment "\"comment\":{\"body\":\"@claude fix it\",$m}"
    rule "$C" skip "review comment, vars $v" pull_request_review_comment "\"comment\":{\"body\":\"@claude why\",$m},$SAME"
    rule "$C" skip "review body, vars $v" pull_request_review "\"review\":{\"body\":\"@claude tidy\",$m},$SAME"
    rule "$C" skip "opened issue with @claude, vars $v" issues "\"action\":\"opened\",\"issue\":{\"title\":\"x\",\"body\":\"@claude add\",$m}"
    for c in "build|issues|\"action\":\"labeled\",\"label\":{\"name\":\"factory:small\"}|false" \
             "build|issues|\"action\":\"labeled\",\"label\":{\"name\":\"factory:medium\"}|false" \
             "build|pull_request|$fix|false" "dispatch|pull_request|$fix|false" \
             "controller|issues|\"action\":\"labeled\",\"label\":{\"name\":\"factory:small\"}|false" \
             "controller|workflow_dispatch|\"inputs\":{\"pr\":\"5\",\"run\":\"77\"}|true"; do
      IFS='|' read -r job ev body want <<<"$c"
      got=$(node "$TMP/eval.mjs" "$(jif "$job")" "{\"repository\":\"o/r\",\"event_name\":\"$ev\",\"event\":{$body}}" '{"dispatch":{"result":"success"}}' 2>&1) || got="error: $got"
      if [ "$got" = "$want" ]; then ok "stop switch: $job on $ev, vars $v -> $got"; else bad "stop switch: $job on $ev, vars $v -> got $got, want $want"; fi
    done
  done
  unset VARS

  # Only a same-repository PR passes the fork guard; anything else stops the job.
  if script "$C" "Refuse pull requests from forks" isCrossRepository; then
    for c in "false pass 0" "true fail 0" "_ fail 0" "false fail 1"; do
      read -r fork want gfail <<<"$c"; [ "$fork" = _ ] && fork=""
      rc=0; GH_FORK="$fork" GH_FAIL="$gfail" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if { [ "$want" = pass ] && [ "$rc" -eq 0 ]; } || { [ "$want" = fail ] && [ "$rc" -ne 0 ]; }; then
        ok "fork guard: isCrossRepository='$fork' gh_fail=$gfail -> $want"
      else
        bad "fork guard: isCrossRepository='$fork' gh_fail=$gfail -> exit $rc, want $want"
      fi
    done
  fi

  # factory:small and factory:medium build only a valid spec; factory:fix-ci loops on the PR branch.
  if script "$C" "Write the build prompt" GITHUB_OUTPUT; then
    for c in "valid|[$SPEC]|0|Run implement-loop for SPEC-086" "none|[]|1|" "malformed|[$BADSPEC]|1|"; do
      IFS='|' read -r name labels want text <<<"$c"
      : >"$TMP/out"; rc=0
      GITHUB_EVENT_NAME=issues GH_LABELS="$labels" RUNNER_TEMP="$TMP" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if [ "$((rc != 0))" = "$want" ] && { [ -z "$text" ] || grep -qF "$text" "$TMP/out"; }; then
        ok "build prompt: $name spec label -> exit $rc"
      else
        bad "build prompt: $name spec label -> exit $rc, want failure=$want"
      fi
    done
    # SPEC-216: a fix-ci build writes nothing either: it hands back its branch and closing comment.
    : >"$TMP/out"; rm -rf "$TMP/factory-handoff"
    GITHUB_EVENT_NAME=pull_request BRANCH=fix-x RUNNER_TEMP="$TMP" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1 || true
    if grep -qF 'implement-loop' "$TMP/out" && grep -qF 'on a fresh origin/fix-x' "$TMP/out" &&
       grep -qF 'never rebase' "$TMP/out" && grep -qF 'never push or comment' "$TMP/out" &&
       grep -qF "in the directory $TMP/factory-handoff." "$TMP/out" && [ -d "$TMP/factory-handoff" ] &&
       grep -qF "write that branch's name in the file branch" "$TMP/out" &&
       grep -qF 'pushes it to fix-x as a fast-forward, and stops if fix-x moved meanwhile' "$TMP/out" &&
       grep -qF 'closing comment on #5 in comment.md' "$TMP/out" && grep -qF 'Ending without comment.md fails the build' "$TMP/out" &&
       grep -qF 'with the line factory-done:77' "$TMP/out" &&
       ! grep -qF 'git push' "$TMP/out" && ! grep -qF 'origin/main' "$TMP/out"; then
      ok "fix-ci prompt runs implement-loop on the PR branch and hands back the branch and comment, writing nothing"
    else
      bad "fix-ci prompt lacks implement-loop on a fresh origin/fix-x, the no-write rule, the handoff branch and comment, or still pushes"
    fi
  fi

  # SPEC-194: an unattended build writes nothing to GitHub. It hands back the pull request and
  # closing comment for the controller to write, and records when it started.
  if script "$C" "Write the build prompt" GITHUB_OUTPUT; then
    : >"$TMP/out"; rm -rf "$TMP/factory-handoff"
    GITHUB_EVENT_NAME=issues GH_LABELS="[$SPEC]" RUNNER_TEMP="$TMP" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1 || true
    if grep -qF 'never push, open a pull request or comment' "$TMP/out" &&
       grep -qF "in the directory $TMP/factory-handoff." "$TMP/out" && [ -d "$TMP/factory-handoff" ] &&
       grep -qF 'the branch name in the file branch, its title in title and its body in body.md' "$TMP/out" &&
       grep -qF 'closing comment on #9 in comment.md' "$TMP/out" && grep -qF 'Ending without comment.md fails the build' "$TMP/out" &&
       ! grep -qF 'authorizes pushing' "$TMP/out" &&
       grep -qF 'Start that closing comment, and no other comment, with the line factory-done:77' "$TMP/out" &&
       grep -Eq '^started=[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}Z$' "$TMP/out"; then
      ok "build prompt forbids GitHub writes, names the handoff and the run marker, and records its start"
    else
      bad "build prompt lacks the no-write rule, the handoff files, the fail-the-build warning, the run marker or started="
    fi
    # Home has no extension or vault of its own: its builds follow Cloud's extension from
    # the read-only Cloud checkout and hand the record's updates to the owner.
    home_prompt() { # <home> <prompt file>
      if [ "$1" = true ]; then
        grep -qF 'then ../nexus-cloud-console/.agents/skills/implement-loop/SKILL.md' "$2" &&
          grep -qF 'read-only' "$2" && grep -qF 'in the pull request body' "$2"
      else
        grep -qF 'then .agents/skills/implement-loop/SKILL.md' "$2" && ! grep -qF 'nexus-cloud-console' "$2"
      fi
    }
    for c in "build|issues|[$SPEC]|" "fix-ci|pull_request|[]|fix-x"; do
      IFS='|' read -r name ev labels br <<<"$c"
      for home in true false; do
        : >"$TMP/out"
        HOME_BUILD="$home" GITHUB_EVENT_NAME="$ev" GH_LABELS="$labels" BRANCH="$br" RUNNER_TEMP="$TMP" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1 || true
        if home_prompt "$home" "$TMP/out"; then
          ok "$name prompt: home=$home names its extension"
        else
          bad "$name prompt: home=$home names the wrong extension or lacks the read-only vault note"
        fi
      done
    done
  fi

  # A build passes only with its own closing comment: by its author (the writer App, for an
  # issue build and, SPEC-216, a fix-ci build), created during the run, carrying the build run's marker.
  # Anything else fails and is reported on #N.
  if script "$C" "Check the build left its closing comment" "gh api"; then
    W='nexus-factory-writer[bot]'
    for c in "writer comment|$W|$W|pass" "Claude's own comment|$W|claude[bot]|fail"; do
      IFS='|' read -r name author who want <<<"$c"; rc=0
      AUTHOR="$author" N=9 STARTED=2026-01-01T00:00:00Z RESULT=success RUN_URL=u \
        GH_COMMENTS="[{\"id\":1,\"user\":{\"login\":\"$who\"},\"created_at\":\"2026-01-01T00:05:00Z\",\"body\":\"factory-done:77\\nopened #12\"}]" \
        bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if { [ "$want" = pass ] && [ "$rc" -eq 0 ]; } || { [ "$want" = fail ] && [ "$rc" -ne 0 ]; }; then
        ok "outcome check: $name -> $want"
      else
        bad "outcome check: $name -> exit $rc, want $want"
      fi
    done
    export AUTHOR='claude[bot]'  # the cases below use claude[bot] as the build's author
    T0=2026-01-01T00:00:00Z; NEW=2026-01-01T00:05:00Z; OLD=2025-12-31T23:00:00Z
    cm() { printf '[{"id":1,"user":{"login":"%s"},"created_at":"%s","body":"%s"}]' "$1" "$2" "${3-factory-done:77\\nopened #12}"; }
    for c in "closing comment|$T0|$(cm 'claude[bot]' "$NEW")|pass" \
             "two closing comments|$T0|[{\"id\":1,\"user\":{\"login\":\"claude[bot]\"},\"created_at\":\"$NEW\",\"body\":\"factory-done:77\\nopened #12\"},{\"id\":2,\"user\":{\"login\":\"claude[bot]\"},\"created_at\":\"$NEW\",\"body\":\"factory-done:77\\nstopped: tests fail\"}]|pass" \
             "comment edited, not created, in the run|$T0|$(cm 'claude[bot]' "$OLD")|fail" \
             "comment without this run's marker|$T0|$(cm 'claude[bot]' "$NEW" 'answering a mention')|fail" \
             "marker with no report after it|$T0|$(cm 'claude[bot]' "$NEW" 'factory-done:77')|fail" \
             "another run's marker|$T0|$(cm 'claude[bot]' "$NEW" 'factory-done:78\\\\nopened #12')|fail" \
             "marker of a longer run id|$T0|$(cm 'claude[bot]' "$NEW" 'factory-done:770\\\\nopened #12')|fail" \
             "marker mid-sentence|$T0|$(cm 'claude[bot]' "$NEW" 'see factory-done:77 later')|fail" \
             "comment with no body|$T0|[{\"id\":1,\"user\":{\"login\":\"claude[bot]\"},\"created_at\":\"$NEW\",\"body\":null}]|fail" \
             "human login containing claude|$T0|$(cm 'claude-someone' "$NEW")|fail" \
             "Codex comment with the marker|$T0|$(cm 'chatgpt-codex-connector[bot]' "$NEW")|fail" \
             "no start time||$(cm 'claude[bot]' "$NEW")|fail" \
             "nothing|$T0|[]|fail"; do
      IFS='|' read -r name start comments want <<<"$c"
      : >"$GH_STUB_LOG"; rc=0
      N=9 STARTED="$start" RESULT=success RUN_URL=u GH_COMMENTS="$comments" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if { [ "$want" = pass ] && [ "$rc" -eq 0 ]; } || { [ "$want" = fail ] && [ "$rc" -ne 0 ]; }; then
        ok "outcome check: $name -> $want"
      else
        bad "outcome check: $name -> exit $rc, want $want"
      fi
    done
    # The last case (nothing) must have read every page since the start, and told #9.
    if grep -q 'api --paginate repos/o/r/issues/9/comments?since=2026' "$GH_STUB_LOG" &&
       grep -q 'issue comment 9 .*without its closing comment' "$GH_STUB_LOG"; then
      ok "outcome check: reads every page of comments since the start and reports a failure on #9"
    else
      bad "outcome check: missing --paginate, since=, or the failure comment; log: $(tr '\n' ' ' <"$GH_STUB_LOG")"
    fi
    # A build job that failed, timed out or was cancelled is reported on #9, and so is a
    # comment lookup that failed.
    for c in "failure|did not finish (result: failure)" "cancelled|did not finish (result: cancelled)"; do
      IFS='|' read -r res text <<<"$c"
      : >"$GH_STUB_LOG"; rc=0
      N=9 STARTED="$T0" RESULT="$res" RUN_URL=u GH_COMMENTS='[]' bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if [ "$rc" -ne 0 ] && grep -qF "issue comment 9 --repo o/r --body The factory build u $text" "$GH_STUB_LOG"; then
        ok "outcome check: build job $res -> reported on the work order"
      else
        bad "outcome check: build job $res not reported; log: $(tr '\n' ' ' <"$GH_STUB_LOG")"
      fi
    done
    # SPEC-140: the work order says why nothing was built, and what starts it again.
    : >"$GH_STUB_LOG"; rc=0
    N=9 STARTED="" RESULT=skipped RUN_URL=u bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
    if [ "$rc" -ne 0 ] && grep -q 'issue comment 9 .*The factory is stopped .*nx-stop off.*add the label again' "$GH_STUB_LOG"; then
      ok "outcome check: a stopped build is reported on the work order"
    else
      bad "outcome check: a stopped build is not reported; exit $rc, log: $(tr '\n' ' ' <"$GH_STUB_LOG")"
    fi
    : >"$GH_STUB_LOG"; rc=0
    N=9 STARTED="$T0" RESULT=success RUN_URL=u GH_FAIL=1 bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
    if [ "$rc" -ne 0 ] && grep -q 'issue comment 9 .*could not be checked' "$GH_STUB_LOG"; then
      ok "outcome check: a failed comment lookup is reported on the work order"
    else
      bad "outcome check: a failed comment lookup is not reported; log: $(tr '\n' ' ' <"$GH_STUB_LOG")"
    fi
    # SPEC-216: the marker is the build run's (a dispatch input in a fix-ci controller's run); it goes into
    # the jq filter, so anything but a number is refused before it is read.
    for c in "77|pass" "|fail" '7") or true or ("|fail' "77|fail|5 x"; do
      IFS='|' read -r rid want n <<<"$c"; : >"$GH_STUB_LOG"; rc=0
      RUN_ID="$rid" N="${n:-9}" STARTED="$T0" RESULT=success RUN_URL=u GH_COMMENTS="$(cm 'claude[bot]' "$NEW")" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if { [ "$want" = pass ] && [ "$rc" -eq 0 ]; } || { [ "$want" = fail ] && [ "$rc" -ne 0 ] && ! grep -q 'gh api' "$GH_STUB_LOG"; }; then
        ok "outcome check: build run '$rid', work order '${n:-9}' -> $want"
      else
        bad "outcome check: build run '$rid' -> exit $rc, want $want; log: $(tr '\n' ' ' <"$GH_STUB_LOG")"
      fi
    done
    unset AUTHOR
  fi

  # The outcome is its own job, so it reports a build that failed, timed out or was
  # cancelled, and it skips events the build jobs ignored (a plain `bug` label, a mention).
  # SPEC-216: a fix-ci build is reported by its controller's run, and here only when that run
  # could not be started. Its start time and marker come from the build run the controller checked.
  oj="$(awk '/^  outcome:$/ { f = 1; next } f && /^  [a-z]/ { exit } f' "$C")"
  if grep -qx '    needs: \[build, dispatch, controller\]' <<<"$oj" &&
     [ "$(grep -c 'started: ${{ steps.prompt.outputs.started }}' "$C")" = 1 ] &&
     grep -qx '      started: ${{ steps.fix.outputs.started }}' <<<"$(awk '/^  controller:$/ { f = 1; next } f && /^  [a-z]/ { exit } f' "$C")" &&
     grep -qx '          AUTHOR: nexus-factory-writer\[bot\]' <<<"$oj"; then
    ok "outcome job runs after the build, dispatch and controller jobs, and counts only the writer App's comment"
  else
    bad "outcome job lacks needs: [build, dispatch, controller], the build's or controller's started output, or the writer as author"
  fi
  ex() { sed -n "s/^ *$1: \${{ *\(.*\) *}}\$/\1/p" <<<"$oj"; }
  oif="$(sed -n 's/^    if: //p' <<<"$oj")"
  # event|build|dispatch|controller|runs?|result|number|marker|label of a build the stop switch skipped (SPEC-140)
  for c in "issues|success|skipped|success|true|success|9|77" "issues|failure|skipped|skipped|true|failure|9|77" \
           "issues|success|skipped|failure|true|failure|9|77" "issues|cancelled|skipped|success|true|cancelled|9|77" \
           "issues|skipped|skipped|skipped|false|||" "issue_comment|skipped|skipped|skipped|false|||" \
           "pull_request|success|success|skipped|false|||" "pull_request|failure|success|skipped|false|||" \
           "pull_request|success|failure|skipped|true|failure|5|77" "pull_request|skipped|failure|skipped|true|failure|5|77" \
           "pull_request|skipped|cancelled|skipped|true|cancelled|5|77" "pull_request|skipped|skipped|skipped|false|||" \
           "workflow_dispatch|skipped|skipped|success|true|success|5|51" "workflow_dispatch|skipped|skipped|failure|true|failure|5|51" \
           "issues|skipped|skipped|skipped|true|skipped|9|77|factory:small" "issues|skipped|skipped|skipped|true|skipped|9|77|factory:medium" \
           "issues|skipped|skipped|skipped|false||||factory:large" "issues|success|skipped|success|true|success|9|77|factory:small" \
           "pull_request|skipped|skipped|skipped|true|skipped|5|77|factory:fix-ci" "pull_request|skipped|skipped|skipped|false||||bug" \
           "pull_request|skipped|success|skipped|false||||factory:fix-ci" "issue_comment|skipped|skipped|skipped|false||||none"; do
    IFS='|' read -r ev b d ctl runs want n mark label <<<"$c"
    stop=false; [ -z "$label" ] || stop=true
    ctx="{\"repository\":\"o/r\",\"event_name\":\"$ev\",\"run_id\":\"77\",\"event\":{\"action\":\"labeled\",\"label\":{\"name\":\"$label\"},\"issue\":{\"number\":9},\"pull_request\":{\"number\":5,\"head\":{\"repo\":{\"full_name\":\"o/r\"}}}}}"
    [ "$ev" = issues ] || ctx="${ctx/\"number\":9/}"
    [ "$ev" = pull_request ] || ctx="${ctx/\"number\":5,/}"
    inputs='{}'; [ "$ev" = workflow_dispatch ] && inputs='{"pr":"5","run":"51"}'
    nd="{\"build\":{\"result\":\"$b\"},\"dispatch\":{\"result\":\"$d\"},\"controller\":{\"result\":\"$ctl\"}}"
    val() { node -e 'const [e, g, n, i, s] = process.argv.slice(1); const f = new Function("github", "needs", "inputs", "always", "vars", `return (${e});`); console.log(f(JSON.parse(g), JSON.parse(n), JSON.parse(i), () => true, {FACTORY_STOP: s}))' "$1" "$ctx" "$nd" "$inputs" "$stop" 2>&1; }
    got="$(val "$oif")" || got="error: $got"
    if [ "$runs" = true ]; then
      got="$got|$(val "$(ex RESULT)")|$(val "$(ex N)")|$(val "$(ex RUN_ID)")"
    fi
    exp="$runs"; [ "$runs" = true ] && exp="true|$want|$n|$mark"
    if [ "$got" = "$exp" ]; then
      ok "outcome: $ev build=$b dispatch=$d controller=$ctl${label:+ stopped $label} -> $got"
    else
      bad "outcome: $ev build=$b dispatch=$d controller=$ctl${label:+ stopped $label} -> '$got', want '$exp'"
    fi
  done

  # Headless Claude ends its run when its turn ends, killing any background subagent
  # (implement-loop fans units out to subagents), so the build runs them in the foreground.
  if awk "/uses: anthropics\/claude-code-action/{f=1} f&&/^        with:/{exit} f" "$C" | grep -qF "CLAUDE_CODE_DISABLE_BACKGROUND_TASKS: \"1\""; then
    ok "the build runs subagents in the foreground"
  else
    bad "the claude-code-action step lacks CLAUDE_CODE_DISABLE_BACKGROUND_TASKS: \"1\""
  fi

  # The kept transcript is structure only: tool names in order and how the run ended. No
  # text survives, secret or not; an unparsable transcript keeps nothing.
  if script "$C" "Summarize the transcript" jq; then
    jq -n '[
      {type:"system",subtype:"init"},
      {type:"assistant",message:{content:[{type:"text",text:"PASSWORD=hunter2 here"},
        {type:"tool_use",name:"Bash",input:{command:"curl -u admin:hunter2 https://x"}}]}},
      {type:"user",message:{content:[{type:"tool_result",content:"-----BEGIN RSA PRIVATE KEY-----\nMIIE\n-----END RSA PRIVATE KEY-----"}]}},
      {type:"assistant",message:{content:[{type:"tool_use",name:"Edit",input:{file_path:"AGENTS.md"}}]}},
      {type:"result",subtype:"success",is_error:false,num_turns:3,result:"secret hunter2",
        permission_denials:[{tool_name:"Bash",tool_input:{command:"git push"}}]}]' >"$TMP/exec.json"
    : >"$TMP/out"; rc=0
    RUNNER_TEMP="$TMP" SRC="$TMP/exec.json" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
    d="$TMP/claude-transcript.txt"
    want="$(printf 'TOOL Bash\nTOOL Edit\nRESULT subtype=success is_error=false turns=3 denied=Bash')"
    if [ "$rc" -eq 0 ] && [ -f "$d" ] && [ "$(cat "$d")" = "$want" ] && grep -qF "path=$d" "$TMP/out"; then
      ok "transcript summary keeps only tool names and the run's end, no text"
    else
      bad "transcript summary is not exactly the tool names and result line; rc=$rc got: $(tr '\n' '|' <"$d" 2>/dev/null)"
    fi
    printf 'not json' >"$TMP/bad.json"; rm -f "$d"; : >"$TMP/out"; rc=0
    RUNNER_TEMP="$TMP" SRC="$TMP/bad.json" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
    if [ "$rc" -eq 0 ] && ! grep -q '^path=' "$TMP/out"; then
      ok "transcript summary keeps nothing when the transcript cannot be parsed"
    else
      bad "transcript summary kept output from an unparsable transcript, or failed the job; rc=$rc"
    fi
  fi

  # Bootstrap contract: the build loads one nexus-home commit, with its factory policy and
  # the three mandatory plugins, and checks that source before Claude starts. The commit is
  # the job's reviewed pin, or, in nexus-home itself, Home main read at launch.
  pin="$(sed -n 's/^      NEXUS_HOME_SHA: *//p' "$C")"
  nh="$(awk '/repository: \$\{\{ github.repository_owner \}\}\/nexus-home$/ { f = 1 } f && /^      - / { exit } f' "$C")"
  if [[ $pin =~ ^[0-9a-f]{40}$ ]] && grep -qF 'ref: ${{ steps.pin.outputs.sha }}' <<<"$nh" &&
     grep -qF 'token: ${{ steps.app.outputs.token || github.token }}' <<<"$nh"; then
    ok "nexus-home checkout is pinned to the resolved full commit"
  else
    bad "nexus-home checkout lacks ref: \${{ steps.pin.outputs.sha }}, the github.token fallback, or a full 40-hex job pin (got '$pin')"
  fi

  # A product repo pins the job's commit. nexus-home pins its main as read at launch, never
  # the event's commit, which on a pull request is the candidate's merge commit.
  if awk '/name: Pin the tooling source$/ { f = 1 } f && /^      - / && !/Pin the tooling/ { exit } f' "$C" |
     grep -qx '          MAIN: \${{ github.event.repository.default_branch }}'; then
    ok "the pin reads the default branch, nothing from the event's head"
  else
    bad "the pin step's MAIN is not exactly \${{ github.event.repository.default_branch }}"
  fi
  if script "$C" "Pin the tooling source" GITHUB_OUTPUT; then
    MS=89abcdef0123456789abcdef0123456789abcdef
    for c in "product repo|false|$pin|{}|0|$pin" "home|true|$pin|{\"sha\":\"$MS\"}|0|$MS" \
             "home, lookup fails|true|$pin|{}|1|" "home, no commit|true|$pin|{\"sha\":\"main\"}|0|" \
             "product repo, short pin|false|abc123||0|"; do
      IFS='|' read -r name home p json gfail want <<<"$c"
      : >"$TMP/out"; : >"$GH_STUB_LOG"; rc=0
      HOME_BUILD="$home" NEXUS_HOME_SHA="$p" MAIN=main GH_COMMENTS="$json" GH_FAIL="$gfail" GITHUB_OUTPUT="$TMP/out" \
        bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if [ -n "$want" ] && [ "$rc" -eq 0 ] && [ "$(cat "$TMP/out")" = "sha=$want" ] &&
         { { [ "$home" = true ] && grep -qF 'gh api repos/o/r/commits/main --jq .sha' "$GH_STUB_LOG"; } ||
           { [ "$home" = false ] && [ ! -s "$GH_STUB_LOG" ]; }; }; then
        ok "tooling pin: $name -> $want"
      elif [ -z "$want" ] && [ "$rc" -ne 0 ] && [ ! -s "$TMP/out" ]; then
        ok "tooling pin: $name -> fail"
      else
        bad "tooling pin: $name -> exit $rc, out '$(cat "$TMP/out")', want '${want:-failure}'; log: $(tr '\n' ' ' <"$GH_STUB_LOG")"
      fi
    done
  fi
  if [ "$(grep -c '^ *HOME_BUILD: ' "$C")" -ge 2 ] &&
     ! grep '^ *HOME_BUILD: ' "$C" | grep -vqF "HOME_BUILD: \${{ github.event.repository.name == 'nexus-home' }}"; then
    ok "HOME_BUILD is set only from the repository name"
  else
    bad "a HOME_BUILD env is missing or is not \${{ github.event.repository.name == 'nexus-home' }}"
  fi

  # The step block, from its `- ` line to the next step's, that contains $1.
  blk() {
    awk -v want="$1" '/^      - / { if (index(b, want)) { printf "%s", b; done = 1; exit } b = "" } { b = b $0 "\n" }
      END { if (!done && index(b, want)) printf "%s", b }' "$C"
  }
  # SPEC-129: the durable controller runs beside the build, never after it, and is the only
  # job that holds the state-write key; the build hands its commits back as a bundle.
  cj="$(awk '/^  controller:$/ { f = 1; next } f && /^  [a-z]/ { exit } f' "$C")"
  bj="$(awk '/^  claude:$/ { f = 1 } /^  outcome:$/ { f = 0 } f' "$C")"
  if [ -n "$cj" ] && grep -qx '    environment: factory-state' <<<"$cj" && ! grep -q '^    needs:' <<<"$cj" &&
     [ "$(grep -c '^    environment:' "$C")" = 1 ] && ! grep -q 'environment:' <<<"$bj" &&
     ! grep -qE 'steps\.state|steps\.writer|FACTORY_WRITER|FACTORY_STATE_TOKEN|FACTORY_APP_KEY_FILE|state-app\.pem|factory-lease' <<<"$bj" &&
     ! awk '/^    permissions:$/ { f = 1; next } f { if ($0 !~ /^      /) exit; print }' <<<"$cj" | grep -q 'write'; then
    ok "only the controller job holds the factory-state environment, beside the build and with read-only permissions"
  else
    bad "the controller job is missing, needs the build, is not the only factory-state job, or the build reaches the state key"
  fi
  cif="$(sed -n 's/^    if: //p' <<<"$cj")"
  # SPEC-216 P3C-02: never on a pull request ref; a fix-ci build's controller runs in the dispatched run.
  for c in "run|factory:small|issues|\"action\":\"labeled\",\"issue\":{\"number\":9}" \
           "run|factory:medium|issues|\"action\":\"labeled\",\"issue\":{\"number\":9}" \
           "skip|factory:fix-ci|pull_request|\"action\":\"labeled\",\"pull_request\":{\"number\":9}" \
           "run||workflow_dispatch|\"inputs\":{\"pr\":\"5\",\"run\":\"77\"}" \
           "skip||issue_comment|\"action\":\"created\",\"issue\":{\"number\":9}" \
           "skip|bug|issues|\"action\":\"labeled\",\"issue\":{\"number\":9}"; do
    IFS='|' read -r want label ev body <<<"$c"
    got=$(node "$TMP/eval.mjs" "$cif" "{\"event_name\":\"$ev\",\"event\":{$body,\"label\":{\"name\":\"$label\"}}}" 2>&1)
    if { [ "$want" = run ] && [ "$got" = true ]; } || { [ "$want" = skip ] && [ "$got" = false ]; }; then
      ok "controller if: $label on $ev -> $want"
    else
      bad "controller if: $label on $ev -> got $got, want $want"
    fi
  done
  # SPEC-194: the controller downloads the bundle of the attempt that ran the build, so a
  # controller-only re-run (a later attempt) still finds it. SPEC-216: from the build's run, which for
  # fix-ci is not the controller's own. SPEC-246: the checkpoint names that artifact when it is missing.
  if grep -qF 'name: factory-bundle-${{ github.run_id }}-${{ github.run_attempt }}' <<<"$bj" &&
     grep -qF 'retention-days: 1' <<<"$(blk 'name: Keep the bundle for the controller')" &&
     grep -qF 'name: factory-bundle-${{ env.BUILD_RUN }}-${{ steps.hold.outputs.attempt }}' <<<"$cj" &&
     grep -qF 'ARTIFACT: factory-bundle-${{ env.BUILD_RUN }}-${{ steps.hold.outputs.attempt }}' <<<"$cj" &&
     grep -qF -- '--artifact "$ARTIFACT"' <<<"$(blk 'name: Checkpoint the build')" &&
     [ "$(grep -c 'run-id: ${{ env.BUILD_RUN }}' <<<"$cj")" = 2 ] &&
     grep -qx '      BUILD_RUN: ${{ inputs.run || github.run_id }}' <<<"$cj" &&
     grep -qF -- '--actions-run "$BUILD_RUN" --job build' <<<"$cj" && ! grep -qF 'ref:' <<<"$(blk 'path: .product')"; then
    ok "the build hands back a one-day bundle that the controller downloads, from the build's attempt, after holding the lease"
  else
    bad "the bundle artifact names differ, outlive a day, or the controller does not wait on the build job's attempt"
  fi
  if script "$C" "Hold the lease while the build runs" "runtime.controller hold"; then
    mkdir -p "$TMP/hold/bin"
    printf '#!/usr/bin/env bash\nprintf %%s "$HOLD_OUT"\n' >"$TMP/hold/bin/python3"
    chmod +x "$TMP/hold/bin/python3"
    for c in '{"ok":true,"conclusion":"success","attempt":"1"}|1' '{"ok":true,"conclusion":"success","attempt":null}|2'; do
      IFS='|' read -r out want <<<"$c"
      : >"$TMP/out"
      PATH="$TMP/hold/bin:$PATH" HOLD_OUT="$out" GITHUB_RUN_ATTEMPT=2 RUNNER_TEMP="$TMP" GITHUB_OUTPUT="$TMP/out" \
        bash -e "$TMP/step.sh" >/dev/null 2>&1 || true
      if grep -qx "attempt=$want" "$TMP/out" && grep -qx 'conclusion=success' "$TMP/out"; then
        ok "hold outputs the build's attempt ($want), else this run's"
      else
        bad "hold did not output attempt=$want: $(tr '\n' ' ' <"$TMP/out")"
      fi
    done
  fi
  # SPEC-194: the controller queues per issue, as the build does, so waiting behind an
  # earlier build does not run down its timeout.
  if grep -qF 'group: claude-controller-${{ github.event.issue.number || inputs.pr }}' <<<"$cj" &&
     grep -qF 'cancel-in-progress: false' <<<"$cj"; then
    ok "the controller queues per issue without cancelling, so queue time is not on its clock"
  else
    bad "the controller has no per-issue concurrency group: queue time counts against its timeout"
  fi
  # SPEC-194 P3B-01, SPEC-216 P3C-01: a factory build runs in the build job, which can write nothing to GitHub:
  # read-only permissions, no OIDC token to exchange for the Claude App's, and the action given
  # that job's token. The writer App's key is the controller's alone.
  build="$(awk '/^  build:$/ { f = 1; next } f && /^  [a-z]/ { exit } f' "$C")"
  perms="$(awk '/^    permissions:$/ { f = 1; next } f { if ($0 !~ /^      /) exit; sub(/^ +/, ""); sub(/ *#.*/, ""); print }' <<<"$build" | sort | tr '\n' ' ')"
  if [ "$perms" = "actions: read checks: read contents: read issues: read pull-requests: read statuses: read " ] && ! grep -qE 'id-token|: write' <<<"$build" &&
     grep -qx '      - \*claude' <<<"$build" && ! grep -qE 'secrets\.|environment:' <<<"$build"; then
    ok "the build job holds no write: read-only permissions, no id-token, the claude step reused, no secret of its own"
  else
    bad "the build job's permissions are '$perms', or it can mint an OIDC token, names a secret, or does not run the claude step"
  fi
  gt="$(sed -n 's/^ *github_token: \${{ *\(.*\) *}}$/\1/p' "$C")"
  for c in "build|the-job-token" "claude|"; do
    IFS='|' read -r job want <<<"$c"
    got="$(node -e 'const [e, j] = process.argv.slice(1); console.log(new Function("github", `return (${e});`)({job: j, token: "the-job-token"}))' "$gt" "$job" 2>&1)" || got="error: $got"
    if [ -n "$gt" ] && [ "$got" = "$want" ]; then ok "github_token in the $job job -> '$got'"; else bad "github_token in the $job job -> '$got', want '$want'"; fi
  done
  bif="$(sed -n 's/^    if: //p' <<<"$build")"
  dj="$(awk '/^  dispatch:$/ { f = 1; next } f && /^  [a-z]/ { exit } f' "$C")"
  dif="$(sed -n 's/^    if: //p' <<<"$dj")"
  # SPEC-258 P3E-05: a fix-ci build starts only once its dispatch started the controller.
  for c in "run|factory:small|issues|$SAME|skipped" "run|factory:medium|issues|$SAME|skipped" \
           "run|factory:fix-ci|pull_request|$SAME|success" "skip|factory:fix-ci|pull_request|$SAME|failure" \
           "skip|factory:fix-ci|pull_request|$SAME|cancelled" \
           "skip|factory:fix-ci|pull_request|$FORK|skipped" "skip|factory:large|issues|$SAME|skipped" "skip|bug|issues|$SAME|skipped" \
           "skip|factory:fix-ci|workflow_dispatch|$SAME|skipped"; do
    IFS='|' read -r want label ev pr dres <<<"$c"
    ctx="{\"repository\":\"o/r\",\"event_name\":\"$ev\",\"event\":{\"action\":\"labeled\",\"label\":{\"name\":\"$label\"},$pr}}"
    got=$(node "$TMP/eval.mjs" "$bif" "$ctx" "{\"dispatch\":{\"result\":\"$dres\"}}" 2>&1) || got="error: $got"
    gd=$(node "$TMP/eval.mjs" "$dif" "$ctx" 2>&1) || gd="error: $gd"
    wd=false; [ "$ev $label $pr" = "pull_request factory:fix-ci $SAME" ] && wd=true
    if [ -n "$bif" ] && { { [ "$want" = run ] && [ "$got" = true ]; } || { [ "$want" = skip ] && [ "$got" = false ]; }; } && [ "$gd" = "$wd" ]; then
      ok "build if: $label on $ev, dispatch $dres -> $want; dispatch -> $gd"
    else
      bad "build if: $label on $ev, dispatch $dres -> got $got, want $want; dispatch got $gd, want $wd"
    fi
  done
  # Review I-2: a job whose needed job was skipped is skipped unless its `if` calls a status function, and
  # dispatch is skipped on every issue build.
  if grep -qx '    needs: dispatch' <<<"$build" && grep -qE '&& !cancelled\(\)$' <<<"$bif"; then
    ok "the build job waits for the dispatch job, so a failed dispatch never starts a build"
  else
    bad "the build job does not need the dispatch job: a failed dispatch still runs a build to its end"
  fi
  # SPEC-216 P3C-02: the factory-state environment admits the default branch only, and a fix-ci
  # build's pull_request run gets a pull request ref. The dispatch job starts the controller in a
  # workflow_dispatch run of this workflow on the default branch (GITHUB_REF is the dispatched
  # branch; a GITHUB_TOKEN dispatch still starts a run). It holds only actions: write and no secret.
  dperms="$(awk '/^    permissions:$/ { f = 1; next } f { if ($0 !~ /^      /) exit; sub(/^ +/, ""); print }' <<<"$dj" | tr '\n' ' ')"
  if [ "$dperms" = "actions: write " ] && ! grep -qE 'secrets\.|environment:|uses:' <<<"$dj" &&
     grep -qx '          MAIN: ${{ github.event.repository.default_branch }}' <<<"$dj" &&
     awk '/^  workflow_dispatch:$/ { f = 1; next } f && /^[a-z]/ { exit } f' "$C" | grep -qx '      run:' &&
     awk '/^  workflow_dispatch:$/ { f = 1; next } f && /^[a-z]/ { exit } f' "$C" | grep -qx '      pr:' &&
     script "$C" "Start the fix-ci controller on the default branch" "gh workflow run"; then
    : >"$GH_STUB_LOG"
    MAIN=main bash -e "$TMP/step.sh" >/dev/null 2>&1 || true
    if [ "$(cat "$GH_STUB_LOG")" = "gh workflow run claude.yml --repo o/r --ref main -f pr=5 -f run=77" ]; then
      ok "dispatch starts the fix-ci controller on the default branch, naming the pull request and this run"
    else
      bad "dispatch ran '$(cat "$GH_STUB_LOG")', want gh workflow run claude.yml --repo o/r --ref main -f pr=5 -f run=77"
    fi
  else
    bad "the dispatch job holds more than actions: write, a secret or an action, does not read the default branch, or the workflow takes no pr/run dispatch inputs"
  fi
  # The controller's own check: it runs on the default branch, and the run it names is this workflow's
  # pull_request run on the open, same-repo pull request's own branch. gh api applies its jq to the
  # run (GH_COMMENTS); gh pr view prints its three lines (GH_FORK).
  if grep -qF "if: github.event_name == 'workflow_dispatch'" <<<"$(blk 'name: Check the fix-ci build')" &&
     script "$C" "Check the fix-ci build" BUILD_RUN; then
    H=0123456789abcdef0123456789abcdef01234567
    rj() { printf '{"path":"%s","event":"%s","head_repository":{"full_name":"%s"},"head_branch":"%s","run_started_at":"2026-01-01T00:00:00Z","head_sha":"%s"}' "$@" "$H"; }
    WFC='[{"filename":"src/a.rs"},{"filename":".github/workflows/claude.yml"}]'; SRC='[{"filename":"src/a.rs"}]'
    good="$(rj .github/workflows/claude.yml pull_request o/r fix-x)"
    # SPEC-258 P3E-06: the writer fast-forwards only a pull request the factory opened: its body carries the
    # delivery's op marker, or its build's factory-done line, on a line of its own. P3E-07: GitHub lists at most
    # 3000 files, so a list that long may be cut short and fails closed.
    OPM="<!-- nexus-op:op-$(printf 'ab%.0s' {1..32}) -->"
    files() { jq -cn --argjson n "$1" '[range($n) | {filename: "f\(.)"}]'; }
    for c in "fix-ci build|refs/heads/main|5|77|$good|fix-x false OPEN|pass" \
             "a dispatch on another branch|refs/heads/fix-x|5|77|$good|fix-x false OPEN|fail" \
             "a pull request ref|refs/pull/5/merge|5|77|$good|fix-x false OPEN|fail" \
             "another workflow's run|refs/heads/main|5|77|$(rj .github/workflows/other.yml pull_request o/r fix-x)|fix-x false OPEN|fail" \
             "a push run|refs/heads/main|5|77|$(rj .github/workflows/claude.yml push o/r fix-x)|fix-x false OPEN|fail" \
             "a fork's run|refs/heads/main|5|77|$(rj .github/workflows/claude.yml pull_request x/r fix-x)|fix-x false OPEN|fail" \
             "another pull request's run|refs/heads/main|5|77|$(rj .github/workflows/claude.yml pull_request o/r other)|fix-x false OPEN|fail" \
             "a fork pull request|refs/heads/main|5|77|$good|fix-x true OPEN|fail" \
             "a closed pull request|refs/heads/main|5|77|$good|fix-x false CLOSED|fail" \
             "a pull request that is not a number|refs/heads/main|5 x|77|$good|fix-x false OPEN|fail" \
             "a run that is not a number|refs/heads/main|5|77x|$good|fix-x false OPEN|fail" \
             "a pull request that changes this workflow|refs/heads/main|5|77|$good|fix-x false OPEN|fail|$WFC" \
             "a pull request whose files cannot be read|refs/heads/main|5|77|$good|fix-x false OPEN|fail|not json" \
             "a pull request the factory did not open|refs/heads/main|5|77|$good|fix-x false OPEN|fail||a person's fix" \
             "a marker that is not on its own line|refs/heads/main|5|77|$good|fix-x false OPEN|fail||see $OPM below" \
             "a pull request with no body|refs/heads/main|5|77|$good|fix-x false OPEN|fail||null" \
             "a pull request with its build's factory-done line|refs/heads/main|5|77|$good|fix-x false OPEN|pass||factory-done:51\\nfixed" \
             "a pull request of 2999 files|refs/heads/main|5|77|$good|fix-x false OPEN|pass|$(files 2999)" \
             "a pull request of 3000 files, the most GitHub lists|refs/heads/main|5|77|$good|fix-x false OPEN|fail|$(files 3000)"; do
      IFS='|' read -r name ref pr run rjs prv want files body <<<"$c"
      read -r head cross st <<<"$prv"
      [ "$body" = null ] || body="\"${body:-Closes #9\\n\\n$OPM}\""
      : >"$TMP/out"; rc=0
      GITHUB_REF="$ref" MAIN=main PR="$pr" BUILD_RUN="$run" GH_COMMENTS="$rjs" \
        GH_PR="{\"headRefName\":\"$head\",\"isCrossRepository\":$cross,\"state\":\"$st\",\"body\":$body}" \
        GH_FILES="${files:-$SRC}" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if [ "$want" = pass ] && [ "$rc" -eq 0 ] && grep -qx 'branch=fix-x' "$TMP/out" && grep -qx "expect=$H" "$TMP/out" &&
         grep -qx 'started=2026-01-01T00:00:00Z' "$TMP/out"; then
        ok "fix-ci check: $name -> pass, branch fix-x"
      elif [ "$want" = fail ] && [ "$rc" -ne 0 ] && ! grep -q '^branch=' "$TMP/out"; then
        ok "fix-ci check: $name -> fail"
      else
        bad "fix-ci check: $name -> exit $rc, out '$(tr '\n' ' ' <"$TMP/out")', want $want"
      fi
    done
  else
    bad "the controller has no fix-ci check gated on workflow_dispatch"
  fi
  if [ "$(grep -c 'FACTORY_WRITER_APP' "$C")" = 2 ] && [ "$(grep -c 'FACTORY_WRITER_APP' <<<"$cj")" = 2 ] &&
     grep -qx '          app-id: ${{ secrets.FACTORY_WRITER_APP_ID }}' <<<"$(blk 'id: writer')"; then
    ok "only the controller job reaches the writer App's key"
  else
    bad "the writer App's key is named outside the controller job's writer token step"
  fi
  if script "$C" "Check the writer App" SLUG; then
    for c in "nexus-factory-writer|pass" "nexus-factory-state|fail" "|fail"; do
      IFS='|' read -r slug want <<<"$c"; rc=0
      SLUG="$slug" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if { [ "$want" = pass ] && [ "$rc" -eq 0 ]; } || { [ "$want" = fail ] && [ "$rc" -ne 0 ]; }; then
        ok "writer App check: '$slug' -> $want"
      else
        bad "writer App check: '$slug' -> exit $rc, want $want"
      fi
    done
  fi
  # The controller delivers only a build that succeeded and was checkpointed, from the handoff of
  # the attempt it held for, under a run id without the attempt, so a re-run reconciles its journal.
  dl="$(blk 'name: Deliver the build')"
  w=$(grep -n 'name: Deliver the build' <<<"$cj" | cut -d: -f1); k=$(grep -n 'name: Checkpoint the build' <<<"$cj" | cut -d: -f1)
  if grep -qF "if: steps.hold.outputs.conclusion == 'success'" <<<"$dl" && grep -qF 'GH_TOKEN: ${{ steps.writer.outputs.token }}' <<<"$dl" &&
     grep -qF 'runtime.controller deliver' <<<"$dl" && grep -qF -- '--attempt "$ATTEMPT"' <<<"$dl" &&
     grep -qF 'ATTEMPT: ${{ steps.hold.outputs.attempt }}' <<<"$dl" && [ -n "$w" ] && [ -n "$k" ] && [ "$k" -lt "$w" ] &&
     grep -qF 'name: factory-handoff-${{ github.run_id }}-${{ github.run_attempt }}' <<<"$build" &&
     grep -qF 'name: factory-handoff-${{ env.BUILD_RUN }}-${{ steps.hold.outputs.attempt }}' <<<"$cj" &&
     grep -qx '      RUN: ${{ github.event.repository.name }}-${{ github.event.issue.number || inputs.pr }}-${{ inputs.run || github.run_id }}' <<<"$cj"; then
    ok "the controller delivers a succeeded build after its checkpoint, from the held attempt's handoff, as the writer App"
  else
    bad "the deliver step is ungated, precedes the checkpoint, lacks the writer token or attempt, or the run id carries the attempt"
  fi
  # SPEC-216: a fix-ci build's fix goes to its pull request's branch (--head), checked above; an issue
  # build passes none.
  if script "$C" "Deliver the build" "runtime.controller deliver"; then
    mkdir -p "$TMP/dl/bin"
    printf '#!/usr/bin/env bash\nprintf "%%s\\n" "$@" >"%s"\necho "{\\"ok\\":true}"\n' "$TMP/dl/args" >"$TMP/dl/bin/python3"
    chmod +x "$TMP/dl/bin/python3"
    for c in "fix-x|--head fix-x --expect abc" "|"; do
      IFS='|' read -r hb want <<<"$c"
      : >"$TMP/dl/args"
      PATH="$TMP/dl/bin:$PATH" HEAD_BRANCH="$hb" EXPECT=abc ISSUE=5 ATTEMPT=1 MAIN=main RUNNER_TEMP="$TMP" bash -e "$TMP/step.sh" >/dev/null 2>&1 || true
      got="$(grep -A3 -x -- '--head' "$TMP/dl/args" | tr '\n' ' ' | sed 's/ $//' || true)"
      if grep -qx -- '--issue' "$TMP/dl/args" && [ "$got" = "$want" ]; then
        ok "deliver: head '$hb' -> '${got}'"
      else
        bad "deliver: head '$hb' -> '$got', want '$want'; args: $(tr '\n' ' ' <"$TMP/dl/args")"
      fi
    done
  fi
  if grep -qx '          HEAD_BRANCH: ${{ steps.fix.outputs.branch }}' <<<"$dl" && grep -qx '          EXPECT: ${{ steps.fix.outputs.expect }}' <<<"$dl" && grep -qx '          ISSUE: ${{ github.event.issue.number || inputs.pr }}' <<<"$dl"; then
    ok "deliver takes the fix-ci branch only from the controller's own check"
  else
    bad "deliver's HEAD_BRANCH is not the fix-ci check's output, or its ISSUE ignores the dispatched pull request"
  fi
  # Review finding: a failed build must fail the controller too, or "Re-run failed jobs" re-runs the
  # build alone and no controller delivers it.
  if script "$C" "Fail with a failed build" CONCLUSION &&
     grep -qF "if: steps.hold.outputs.conclusion != 'success'" <<<"$(blk 'name: Fail with a failed build')"; then
    rc=0; CONCLUSION=failure bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
    if [ "$rc" -ne 0 ]; then ok "a failed build fails the controller, so a re-run of failed jobs re-runs it"; else bad "a failed build leaves the controller green"; fi
  else
    bad "the controller has no step failing it when the build did not succeed"
  fi
  ck="$(blk 'name: Checkpoint the build')"
  pin="$(sed -n 's/^      NEXUS_HOME_SHA: //p' "$C")"
  if grep -qF 'fetch -q origin "$MAIN"' <<<"$ck" && grep -qF -- '--verifier-commit "$verifier"' <<<"$ck" &&
     grep -qF -- '--home-commit "$executor"' <<<"$ck" && grep -qF "sed -n 's/^      NEXUS_HOME_SHA: //p'" <<<"$ck" &&
     [ "$(sed -n '/fetch -q origin/=' <<<"$ck")" -lt "$(sed -n '/publish-build/=' <<<"$ck")" ] &&
     printf '%s' "$pin" | grep -Eq '^[0-9a-f]{40}$'; then
    ok "the checkpoint fetches the default branch before verifying, and records the build's pin apart from the verifier"
  else
    bad "the checkpoint verifies without fetching the default branch, or records the controller's commit as the executor"
  fi
  if script "$C" "Check the state-write App" SLUG; then
    for c in "nexus-factory-state|pass" "nexus-factory|fail" "|fail"; do
      IFS='|' read -r slug want <<<"$c"; rc=0
      SLUG="$slug" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if { [ "$want" = pass ] && [ "$rc" -eq 0 ]; } || { [ "$want" = fail ] && [ "$rc" -ne 0 ]; }; then
        ok "state App check: '$slug' -> $want"
      else
        bad "state App check: '$slug' -> exit $rc, want $want"
      fi
    done
  fi
  # Run 51337709340: the action had removed its credentials, so an unauthenticated fetch failed.
  bs="$(blk 'name: Hand back the commits as a bundle')"
  if grep -qF 'GH_TOKEN: ${{ github.token }}' <<<"$bs" && grep -qF 'GIT_CONFIG_KEY_0=http.https://github.com/.extraheader' <<<"$bs"; then
    ok "the bundle step fetches with the job token from the environment"
  else
    bad "the bundle step fetches without credentials; the action removes its own when it ends"
  fi
  if script "$C" "Hand back the commits as a bundle" "git bundle create"; then
    g() { git -c user.name=t -c user.email=t@t "$@"; }
    g init -q --bare "$TMP/origin.git" && g init -q -b main "$TMP/w" && g -C "$TMP/w" commit -q --allow-empty -m base &&
      g -C "$TMP/w" remote add origin "$TMP/origin.git" && g -C "$TMP/w" push -q origin main
    : >"$TMP/out"
    (cd "$TMP/w" && MAIN=main RUNNER_TEMP="$TMP" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1)
    empty=$(cat "$TMP/out")
    g -C "$TMP/w" checkout -q -b feat && g -C "$TMP/w" commit -q --allow-empty -m unit
    : >"$TMP/out"
    (cd "$TMP/w" && MAIN=main RUNNER_TEMP="$TMP" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1)
    if [ -z "$empty" ] && grep -qx "path=$TMP/factory-build.bundle" "$TMP/out" &&
       g -C "$TMP/w" bundle list-heads "$TMP/factory-build.bundle" | grep -q "$(g -C "$TMP/w" rev-parse feat) refs/heads/feat"; then
      ok "the build bundles its branches beyond the default branch, and hands back nothing without commits"
    else
      bad "the bundle step did not bundle the new branch, or handed back a bundle without commits"
    fi
  fi

  # The factory state App writes factory-state/* (ADR-101), so its key never reaches a build: every
  # repository stops if the state App's id is visible (SPEC-258 P3E-01), Home also if any factory App key is.
  # Home skips the App token and reads the Cloud vault with a token from the read-only vault App, scoped to
  # Cloud contents.
  HIF="if: github.event.repository.name == 'nexus-home'"
  app="$(blk 'id: app')"; vt="$(blk 'id: vault')"; guard="$(blk 'name: Keep the state App out of builds')"
  vc="$(blk 'repository: ${{ github.repository_owner }}/nexus-cloud-console')"
  vm="$(blk 'run: mv .nexus-cloud-console ../nexus-cloud-console')"
  if grep -qF "if: github.event.repository.name != 'nexus-home'" <<<"$app" && ! grep -q '^        if:' <<<"$guard" &&
     grep -qF 'VISIBLE: ${{ secrets.FACTORY_APP_PRIVATE_KEY != '"''"' }}' <<<"$guard" &&
     grep -qF "STATE_APP: \${{ secrets.FACTORY_APP_ID == '6335710' }}" <<<"$guard" &&
     grep -qF "HOME_BUILD: \${{ github.event.repository.name == 'nexus-home' }}" <<<"$guard" &&
     [ "$(awk '/^  claude:$/ { f = 1 } /^  outcome:$/ { f = 0 } f' "$C" | grep -c 'secrets.FACTORY_APP_PRIVATE_KEY')" = 2 ]; then
    ok "nexus-home skips the factory App token, and every repository's guard runs and checks the state App is out of reach"
  else
    bad "the factory App token step is not skipped in nexus-home, the guard is missing or skipped somewhere, or the claude job uses the key elsewhere"
  fi
  # SPEC-194 P3B-01: the build's factory App token only reads nexus-home; it can write nothing.
  if grep -qx '          repositories: nexus-home' <<<"$app" && grep -qx '          permission-contents: read' <<<"$app" &&
     [ "$(grep -c 'permission-' <<<"$app")" = 1 ]; then
    ok "the build's factory App token is scoped to reading nexus-home contents"
  else
    bad "the build's factory App token is not read-only on nexus-home: the build would hold a factory App write"
  fi
  if grep -qF "$HIF" <<<"$vt" && grep -qF 'app-id: ${{ secrets.FACTORY_VAULT_APP_ID }}' <<<"$vt" &&
     grep -qF 'private-key: ${{ secrets.FACTORY_VAULT_APP_PRIVATE_KEY }}' <<<"$vt" &&
     grep -qx '          repositories: nexus-cloud-console' <<<"$vt" && grep -qF 'permission-contents: read' <<<"$vt" &&
     [ "$(grep -c 'permission-' <<<"$vt")" = 1 ]; then
    ok "nexus-home reads the Cloud vault with a token scoped to Cloud contents, read-only"
  else
    bad "the vault token is not Home-only, not from the vault App, or not scoped to Cloud contents read-only"
  fi
  vsparse="$(awk '/sparse-checkout: \|$/ { f = 1; next } f { if ($0 !~ /^            [^ ]/) exit; sub(/^ +/, ""); print }' <<<"$vc" | sort | tr '\n' ' ')"
  if grep -qF "$HIF" <<<"$vc" && grep -qF 'token: ${{ steps.vault.outputs.token }}' <<<"$vc" &&
     grep -qF 'persist-credentials: false' <<<"$vc" && grep -qF 'path: .nexus-cloud-console' <<<"$vc" &&
     [ "$vsparse" = ".agents .obsidian-vault docs " ] && grep -qF "$HIF" <<<"$vm"; then
    ok "nexus-home checks out the Cloud vault, extension and plans beside the repo, without credentials"
  else
    bad "the Cloud vault checkout is not Home-only, keeps credentials, or checks out '$vsparse'"
  fi
  if script "$C" "Keep the state App out of builds" VISIBLE; then
    # home|a factory App key visible|the visible App id is the state App's|want
    for c in "true|false|false|pass" "true|true|false|fail" "true|false|true|fail" "true||false|fail" \
             "false|true|false|pass" "false|false|false|pass" "false|true|true|fail" "false|true||fail"; do
      IFS='|' read -r home v st want <<<"$c"; rc=0
      HOME_BUILD="$home" VISIBLE="$v" STATE_APP="$st" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if { [ "$want" = pass ] && [ "$rc" -eq 0 ]; } || { [ "$want" = fail ] && [ "$rc" -ne 0 ]; }; then
        ok "key guard: home='$home' visible='$v' state App='$st' -> $want"
      else
        bad "key guard: home='$home' visible='$v' state App='$st' -> exit $rc, want $want"
      fi
    done
  fi
  sparse="$(awk '/sparse-checkout: \|$/ { f = 1; next } f { if ($0 !~ /^            [^ ]/) exit; sub(/^ +/, ""); print }' <<<"$nh" | sort | tr '\n' ' ')"
  if [ "$sparse" = ".agents/skills .claude-plugin bin ci factory hooks " ] && ! grep -q 'sparse-checkout-cone-mode' <<<"$nh"; then
    ok "nexus-home sparse checkout adds factory/ and ci/ and keeps reference/ and .agents/memory/ out"
  else
    bad "nexus-home sparse checkout is '$sparse', want .agents/skills .claude-plugin bin ci factory hooks in cone mode"
  fi
  # Those paths, applied in cone mode as actions/checkout does, materialize the canonical
  # review file and no private path.
  G="$TMP/sparse"; git init -q "$G"
  mkdir -p "$G"/{ci,reference,.agents/memory,.agents/skills/s}
  touch "$G/ci/REVIEW.md" "$G/reference/x" "$G/.agents/memory/x" "$G/.agents/skills/s/SKILL.md"
  git -C "$G" add -A && git -C "$G" -c user.name=t -c user.email=t@t commit -qm s
  read -ra sp <<<"$sparse"
  if git -C "$G" sparse-checkout set --cone "${sp[@]}" >/dev/null 2>&1 && [ -f "$G/ci/REVIEW.md" ] &&
     [ ! -e "$G/reference" ] && [ ! -e "$G/.agents/memory" ]; then
    ok "cone-mode sparse checkout brings ci/REVIEW.md and leaves reference/ and .agents/memory/ out"
  else
    bad "cone-mode sparse checkout of '$sparse' lacks ci/REVIEW.md or brings a private path"
  fi
  plugins="$(awk '/^ *plugins: \|$/ { f = 1; next } f { if ($0 !~ /^            [^ ]/) exit; sub(/^ +/, ""); print }' "$C" | sort | tr '\n' ' ')"
  if [ "$plugins" = "nexus@nexus-home ponytail@nexus-home superpowers@nexus-home " ]; then
    ok "the build installs nexus, superpowers and ponytail from the pinned nexus-home catalog"
  else
    bad "plugins input is '$plugins', want nexus, superpowers and ponytail @nexus-home"
  fi
  ln_of() { grep -nF -- "$1" "$C" | head -1 | cut -d: -f1 || true; }
  # In nexus-home the workspace is .../nexus-home/nexus-home, so ../nexus-home is the
  # workspace itself: there the pinned source sits beside it under another name, and every
  # use of the source goes through NEXUS_TOOLING.
  tooling="$(sed -n 's/^      NEXUS_TOOLING: *//p' "$C")"
  printf '%s\n' 'const [e, c] = process.argv.slice(2); const low = (v) => String(v ?? "").toLowerCase();' \
    'const contains = (a, b) => (Array.isArray(a) ? a.some((v) => low(v) === low(b)) : low(a).includes(low(b)));' \
    'console.log(new Function("github", "contains", "fromJSON", `return (${e});`)(JSON.parse(c), contains, JSON.parse));' >"$TMP/value.mjs"
  in_home="$(node "$TMP/value.mjs" "$(sed 's/^\${{ *//; s/ *}}$//' <<<"$tooling")" '{"event":{"repository":{"name":"nexus-home"}}}' 2>&1 || true)"
  in_cloud="$(node "$TMP/value.mjs" "$(sed 's/^\${{ *//; s/ *}}$//' <<<"$tooling")" '{"event":{"repository":{"name":"nexus-cloud-console"}}}' 2>&1 || true)"
  if [ "$in_cloud" = ../nexus-home ] && [ "$in_home" = ../nexus-home-pinned ] &&
     grep -qF 'plugin_marketplaces: ${{ github.workspace }}/${{ env.NEXUS_TOOLING }}' "$C" &&
     ! grep -qE '\.\./nexus-home($|[^-])' <<<"$(grep -vE '^ *(#|NEXUS_TOOLING:)' "$C")"; then
    ok "the tooling source is ../nexus-home, or ../nexus-home-pinned in nexus-home, and is only reached through NEXUS_TOOLING"
  else
    bad "NEXUS_TOOLING is '$in_cloud' / '$in_home', want ../nexus-home / ../nexus-home-pinned, or a step still names ../nexus-home"
  fi
  m=$(ln_of 'run: mv .nexus-home "$NEXUS_TOOLING"'); k=$(ln_of 'name: Check the Nexus tooling source'); a=$(ln_of 'uses: anthropics/claude-code-action')
  if [ -n "$m" ] && [ -n "$k" ] && [ -n "$a" ] && [ "$m" -lt "$k" ] && [ "$k" -lt "$a" ]; then
    ok "the tooling source is checked after it is moved and before Claude starts"
  else
    bad "the tooling check must sit between the nexus-home move and the claude-code-action step (lines '$m' '$k' '$a')"
  fi
  g=$(ln_of 'name: Keep the state App out of builds'); t=$(ln_of 'uses: actions/create-github-app-token')
  v=$(ln_of 'run: mv .nexus-cloud-console ../nexus-cloud-console')
  if [ -n "$g" ] && [ -n "$t" ] && [ -n "$v" ] && [ "$g" -lt "$t" ] && [ "$v" -lt "$a" ]; then
    ok "the key guard runs before any token is minted, and the vault is in place before Claude starts"
  else
    bad "the key guard must precede every token step and the vault move must precede Claude (lines '$g' '$t' '$v' '$a')"
  fi

  # The check fails a source at another commit, without its factory policy, catalog,
  # core or canonical review file, or carrying private paths, and an extension that needs
  # a newer core. On success it exports the physical source path as NEXUS_HOME.
  if grep -qx '          PIN: \${{ steps.pin.outputs.sha }}' <<<"$(blk 'name: Check the Nexus tooling source')"; then
    ok "the tooling check compares against the resolved pin"
  else
    bad "the tooling check's PIN is not exactly \${{ steps.pin.outputs.sha }}"
  fi
  if script "$C" "Check the Nexus tooling source" PIN; then
    H="$TMP/ws/nexus-home"; W="$TMP/ws/repo"
    for c in "complete|pass" "wrong revision|fail" "no factory routing|fail" "no dependency manifest|fail" \
             "no Claude catalog|fail" "no implement-loop core|fail" "no canonical review|fail" \
             "canonical review is a directory|fail" "private reference/|fail" \
             "private .agents/memory/|fail" "extension needs a newer core|fail" "no extension config|pass" \
             "home follows Cloud's extension|pass" "home, Cloud's extension needs a newer core|fail"; do
      IFS='|' read -r name want <<<"$c"
      home=false; cfg=.agents/implement-loop.config
      rm -rf "$TMP/ws"; mkdir -p "$W/.agents" "$H"/{.claude-plugin,factory,hooks,bin,ci,.agents/skills/implement-loop-core}
      touch "$H/.claude-plugin/marketplace.json" "$H/factory/routing.md" "$H/factory/dependencies.json" \
        "$H/hooks/hooks.json" "$H/ci/REVIEW.md" "$H/.agents/skills/implement-loop-core/SKILL.md"
      # Stand-in for nx-il check-core: logs its call and passes when requires-core <= 3.
      printf '#!/usr/bin/env bash\necho "$*" >>"%s"\n[ "$(sed -n "s/^requires-core: *//p" "$3")" -le 3 ]\n' "$TMP/nxil.log" >"$H/bin/nx-il"
      chmod +x "$H/bin/nx-il"
      git -C "$H" init -q && git -C "$H" add -A && git -C "$H" -c user.name=t -c user.email=t@t commit -qm s
      sha="$(git -C "$H" rev-parse HEAD)"
      echo 'requires-core: 3' >"$W/.agents/implement-loop.config"
      case $name in
        "wrong revision") sha=0123456789abcdef0123456789abcdef01234567 ;;
        "no factory routing") rm "$H/factory/routing.md" ;;
        "no dependency manifest") rm "$H/factory/dependencies.json" ;;
        "no Claude catalog") rm "$H/.claude-plugin/marketplace.json" ;;
        "no implement-loop core") rm "$H/.agents/skills/implement-loop-core/SKILL.md" ;;
        "no canonical review") rm "$H/ci/REVIEW.md" ;;
        "canonical review is a directory") rm "$H/ci/REVIEW.md"; mkdir "$H/ci/REVIEW.md" ;;
        "private reference/") mkdir "$H/reference" ;;
        "private .agents/memory/") mkdir "$H/.agents/memory" ;;
        "extension needs a newer core") echo 'requires-core: 9' >"$W/.agents/implement-loop.config" ;;
        "no extension config") rm "$W/.agents/implement-loop.config" ;;
        home*)
          # nexus-home has no extension: it follows Cloud's, checked out beside it.
          home=true; cfg=../nexus-cloud-console/.agents/implement-loop.config
          rm "$W/.agents/implement-loop.config"; mkdir -p "$TMP/ws/nexus-cloud-console/.agents"
          req=3; case $name in *newer*) req=9 ;; esac
          echo "requires-core: $req" >"$TMP/ws/nexus-cloud-console/.agents/implement-loop.config" ;;
      esac
      : >"$TMP/env"; : >"$TMP/nxil.log"; rc=0
      (cd "$W" && PIN="$sha" HOME_BUILD="$home" NEXUS_TOOLING=../nexus-home GITHUB_ENV="$TMP/env" bash -e "$TMP/step.sh") >"$TMP/stdout" 2>&1 || rc=$?
      if [ "$want" = pass ] && [ "$rc" -eq 0 ] && [ "$(cat "$TMP/env")" = "NEXUS_HOME=$(cd "$H" && pwd -P)" ] &&
         grep -qF "Nexus tooling pinned to $sha" "$TMP/stdout" &&
         { [ "$name" = "no extension config" ] || [ "$(cat "$TMP/nxil.log")" = "check-core --config $cfg" ]; }; then
        ok "tooling check: $name -> pass, NEXUS_HOME exported"
      elif [ "$want" = fail ] && [ "$rc" -ne 0 ] && ! grep -q NEXUS_HOME "$TMP/env"; then
        ok "tooling check: $name -> fail"
      else
        bad "tooling check: $name -> exit $rc, want $want; env: $(cat "$TMP/env"); nx-il: $(cat "$TMP/nxil.log")"
      fi
    done
  fi

  # The appended rule must reach claude as one argument: the action's arg parser expands
  # $VAR inside double quotes and splits on a stray quote.
  args="$(awk '/^ *claude_args: >-$/ { f = 1; next } f { if ($0 !~ /^            /) exit; print }' "$C")"
  if grep -qF -- '--append-system-prompt "' <<<"$args" && [ "$(tr -cd '"' <<<"$args" | wc -c)" -eq 2 ] &&
     ! grep -q '[$`]' <<<"${args//'${{'/}" && grep -qF 'implement-loop' <<<"$args" &&
     grep -qF 'starts no other loop' <<<"$args" && grep -qF 'a review someone asked for' <<<"$args"; then
    ok "claude_args appends the implement-loop rule as one argument"
  else
    bad "claude_args lacks a single quoted --append-system-prompt rule with the loop guard and review scope"
  fi

  # The handoff keeps one controller, makes workers read the selected skills in full from
  # their installed source and record it, takes TDD applicability from the core, and
  # forbids installs during the task. Folded YAML lines are joined before matching.
  flat="$(tr '\n' ' ' <<<"$args" | tr -s ' ')"
  missing=""
  for p in 'is the one controller' 'no other executor' 'read its whole SKILL.md and the resources it names' \
           'record the skill and the path you read it from' 'implement-loop-core/references/superpowers.md' \
           'never install, upgrade or update a plugin, marketplace or skill' 'npm ci' 'carry forward' \
           'not on PATH' 'never a copy in the repository being changed'; do
    grep -qF -- "$p" <<<"$flat" || missing="$missing [$p]"
  done
  if [ -z "$missing" ]; then
    ok "claude_args hands off to one controller with full skill reads, source, TDD policy and no installs"
  else
    bad "claude_args handoff lacks:$missing"
  fi
  # nexus-home has no extension of its own: its rule names Cloud's, from the Cloud checkout.
  if grep -qF "then \${{ github.event.repository.name == 'nexus-home' && '../nexus-cloud-console/' || '' }}.agents/skills/implement-loop/SKILL.md" <<<"$flat"; then
    ok "claude_args names Cloud's extension in nexus-home and the repo's own elsewhere"
  else
    bad "claude_args does not switch the extension path to ../nexus-cloud-console/ in nexus-home"
  fi
  # In nexus-home the workspace's .claude/skills link to the candidate's shared skills on
  # pull request runs, so Home loads user settings only: the pinned plugins, not the repo's.
  if grep -qxF "            \${{ github.event.repository.name == 'nexus-home' && '--setting-sources user' || '' }}" <<<"$args"; then
    ok "claude_args loads only user settings in nexus-home"
  else
    bad "claude_args does not pass --setting-sources user in nexus-home"
  fi

  # Builds take the model and effort for their size; mentions keep Claude Code's default.
  pick="$(grep -o "github.event.label.name == 'factory:small'.*--model.*|| ''" <<<"$args" || true)"
  for c in "small|issues|labeled|factory:small|--model sonnet --effort medium" \
           "medium|issues|labeled|factory:medium|--model opus --effort high" \
           "fix-ci|pull_request|labeled|factory:fix-ci|--model opus --effort high" \
           "mention|issue_comment|created||"; do
    IFS='|' read -r name ev act label want <<<"$c"
    got="$(node "$TMP/value.mjs" "$pick" "{\"event_name\":\"$ev\",\"event\":{\"action\":\"$act\",\"label\":{\"name\":\"$label\"}}}" 2>&1)" || got="error: $got"
    if [ -n "$pick" ] && [ "$got" = "$want" ]; then ok "claude_args model: $name -> '${got}'"; else bad "claude_args model: $name -> '${got}', want '$want'"; fi
  done

  # The checkout restriction lifts only for the factory's own PRs (author nexus-factory-writer[bot],
  # or claude[bot] before SPEC-194).
  restrict="$(sed -n 's/^ *restrict_untrusted_prs: \${{ *\(.*\) *}}$/\1/p' "$C")"
  for c in "factory PR mention|{\"issue\":{\"pull_request\":{},\"user\":{\"login\":\"nexus-factory-writer[bot]\"}}}|false" \
           "factory PR review|{\"pull_request\":{\"user\":{\"login\":\"nexus-factory-writer[bot]\"}}}|false" \
           "older factory PR mention|{\"issue\":{\"pull_request\":{},\"user\":{\"login\":\"claude[bot]\"}}}|false" \
           "older factory PR review|{\"pull_request\":{\"user\":{\"login\":\"claude[bot]\"}}}|false" \
           "member PR mention|{\"issue\":{\"pull_request\":{},\"user\":{\"login\":\"someone\"}}}|true" \
           "member PR review|{\"pull_request\":{\"user\":{\"login\":\"someone\"}}}|true" \
           "other bot PR|{\"pull_request\":{\"user\":{\"login\":\"dependabot[bot]\"}}}|true" \
           "issue build|{\"issue\":{\"user\":{\"login\":\"nexus-factory[bot]\"}}}|true"; do
    IFS='|' read -r name ev want <<<"$c"
    got="$(node "$TMP/value.mjs" "$restrict" "{\"event\":$ev}" 2>&1)" || got="error: $got"
    if [ -n "$restrict" ] && [ "$got" = "$want" ]; then ok "restrict_untrusted_prs: $name -> $got"; else bad "restrict_untrusted_prs: $name -> '$got', want '$want'"; fi
  done
else
  echo "skip claude.yml (not adopted)"
fi

R="$WF/factory-route.yml"
if [ -f "$R" ]; then
  rule "$R" skip "factory:small (claude.yml)" issues '"action":"labeled","label":{"name":"factory:small"},"issue":{"assignees":[]}'
  rule "$R" run "unassigned factory:large" issues '"action":"labeled","label":{"name":"factory:large"},"issue":{"assignees":[]}'
  rule "$R" skip "assigned factory:large" issues '"action":"labeled","label":{"name":"factory:large"},"issue":{"assignees":[{"login":"a"}]}'
  # SPEC-140: a worker's claim (factory:building) is left alone, as is an assigned manual build.
  rule "$R" skip "factory:large being built" issues '"action":"labeled","label":{"name":"factory:large"},"issue":{"assignees":[],"labels":[{"name":"factory:building"},{"name":"factory:large"}]}'
  rule "$R" run "queued factory:large" issues '"action":"labeled","label":{"name":"factory:large"},"issue":{"assignees":[],"labels":[{"name":"factory:queued"},{"name":"factory:large"}]}'
  rule "$R" skip "factory:medium (claude.yml)" issues '"action":"labeled","label":{"name":"factory:medium"},"issue":{"assignees":[]}'

  # spec <labels>: run "Read the spec label" and print the SPEC it exported.
  spec() {
    : >"$TMP/env"
    GH_LABELS="$1" GITHUB_ENV="$TMP/env" bash -e "$TMP/spec.sh"
    sed -n 's/^SPEC=//p' "$TMP/env"
  }
  if script "$R" "Read the spec label" GITHUB_ENV; then
    cp "$TMP/step.sh" "$TMP/spec.sh"
    # factory:large never builds: it hands the spec to the owner, or says none exists.
    if script "$R" "Hand large builds to the owner" needs:owner; then
      # nexus-home has no implement-loop of its own, so its large builds run from Cloud's.
      for c in "valid|[$SPEC]|/implement-loop SPEC-086|o/r" "none|[]|nothing to build yet|o/r" \
               "valid, repo|[$SPEC]|From a checkout of \`o/r\`|o/r" \
               "valid, nexus-home|[$SPEC]|From a checkout of \`o/nexus-cloud-console\`|o/nexus-home"; do
        IFS='|' read -r name labels text repo <<<"$c"
        s="$(spec "$labels")"; : >"$GH_STUB_LOG"; rc=0
        REPO="$repo" SPEC="$s" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
        # SPEC-140: only a work order with a spec is queued for the worker.
        queued=$(grep -c 'issue edit 9 .*--add-label factory:queued' "$GH_STUB_LOG" || true)
        if [ "$rc" -eq 0 ] && [ "$queued" = "$([ -n "$s" ] && echo 1 || echo 0)" ] && grep -qF "$text" "$GH_STUB_LOG" && grep -q 'add-label needs:owner' "$GH_STUB_LOG" && ! grep -q assignees "$GH_STUB_LOG"; then
          ok "large route: $name spec label -> owner comment, queued=$queued"
        else
          bad "large route: $name spec label -> exit $rc; log: $(tr '\n' ' ' <"$GH_STUB_LOG")"
        fi
      done
    fi
  fi
else
  echo "skip factory-route.yml (not adopted)"
fi

I="$WF/factory-intake.yml"
if [ -f "$I" ]; then
  # Manual runs pass the spec (and a size unless auto); pushes pass their commit range.
  if script "$I" "Open work-order issues" nx-intake; then
    mkdir -p "$TMP/repo" "$TMP/nexus-home/bin"
    printf '#!/usr/bin/env bash\necho "$*" >"%s"\n' "$TMP/args" >"$TMP/nexus-home/bin/nx-intake"
    chmod +x "$TMP/nexus-home/bin/nx-intake"
    for c in "workflow_dispatch|SPEC-086|auto|--spec SPEC-086" \
             "workflow_dispatch|SPEC-086|small|--spec SPEC-086 --size small" \
             "push|||--before b1 --after a1"; do
      IFS='|' read -r ev sp size want <<<"$c"
      : >"$TMP/args"
      (cd "$TMP/repo" && EVENT="$ev" SPEC="$sp" SIZE="$size" BEFORE=b1 AFTER=a1 bash -e "$TMP/step.sh") >/dev/null 2>&1 || true
      if [ "$(cat "$TMP/args")" = "$want" ]; then ok "intake: $ev $size -> $want"; else bad "intake: $ev $size -> '$(cat "$TMP/args")', want '$want'"; fi
    done
  fi
else
  echo "skip factory-intake.yml (not adopted)"
fi

exit "$fail"
