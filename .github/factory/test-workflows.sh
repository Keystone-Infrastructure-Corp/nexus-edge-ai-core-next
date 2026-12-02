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

# The `run: |` block of the step named $2 in workflow $1, de-indented.
step() {
  awk -v want="- name: $2" '
    index($0, want) && substr($0, index($0, want)) == want { f = 1; next }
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
# missing property throws, which fails the case loudly.
cat >"$TMP/eval.mjs" <<'JS'
const [expr, ctx] = process.argv.slice(2);
const low = (v) => String(v ?? '').toLowerCase();
const contains = (a, b) => (Array.isArray(a) ? a.some((v) => low(v) === low(b)) : low(a).includes(low(b)));
const fromJSON = (s) => JSON.parse(s);
const toJSON = (v) => JSON.stringify(v, null, 2);
const f = new Function('github', 'contains', 'fromJSON', 'toJSON', `return (${expr});`);
console.log(Boolean(f(JSON.parse(ctx), contains, fromJSON, toJSON)));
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

# Stub gh: log each call; `pr view` prints GH_FORK (every call fails when GH_FAIL=1);
# `issue view` applies the caller's --jq to GH_LABELS; `api` to GH_COMMENTS (the
# server's `since` filter is not applied: fixtures are post-start).
mkdir -p "$TMP/bin"
cat >"$TMP/bin/gh" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf 'gh %s\n' "$*" >>"$GH_STUB_LOG"
[ "${GH_FAIL:-0}" = 1 ] && exit 1
jq=""; prev=""
for a in "$@"; do [ "$prev" = --jq ] && jq="$a"; prev="$a"; done
case "$1 $2" in
  "pr view") printf '%s\n' "$GH_FORK" ;;
  "issue view") printf '%s' "{\"labels\":$GH_LABELS}" | jq -r "$jq" ;;
  api*) printf '%s' "$GH_COMMENTS" | jq -r "$jq" ;;
esac
STUB
chmod +x "$TMP/bin/gh"
export PATH="$TMP/bin:$PATH" GH_STUB_LOG="$TMP/gh.log" REPO=o/r PR=5 ISSUE=9 GITHUB_RUN_ID=77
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
  rule "$C" run "factory:medium label" issues '"action":"labeled","label":{"name":"factory:medium"}'
  rule "$C" run "factory:small label" issues '"action":"labeled","label":{"name":"factory:small"}'
  rule "$C" skip "factory:large label" issues '"action":"labeled","label":{"name":"factory:large"}'
  rule "$C" run "factory:fix-ci, same-repo PR" pull_request "\"action\":\"labeled\",\"label\":{\"name\":\"factory:fix-ci\"},$SAME"
  rule "$C" skip "factory:fix-ci, fork PR" pull_request "\"action\":\"labeled\",\"label\":{\"name\":\"factory:fix-ci\"},$FORK"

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
      GITHUB_EVENT_NAME=issues GH_LABELS="$labels" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
      if [ "$((rc != 0))" = "$want" ] && { [ -z "$text" ] || grep -qF "$text" "$TMP/out"; }; then
        ok "build prompt: $name spec label -> exit $rc"
      else
        bad "build prompt: $name spec label -> exit $rc, want failure=$want"
      fi
    done
    : >"$TMP/out"
    GITHUB_EVENT_NAME=pull_request BRANCH=fix-x GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1 || true
    if grep -qF 'implement-loop' "$TMP/out" && grep -qF 'on a fresh origin/fix-x' "$TMP/out" &&
       grep -qF 'never rebase' "$TMP/out" && grep -qF 'git push origin HEAD:fix-x' "$TMP/out" &&
       grep -qF 'If the push is rejected or you stop short' "$TMP/out" &&
       ! grep -qF 'origin/main' "$TMP/out"; then
      ok "fix-ci prompt runs implement-loop on the PR branch and fast-forwards it"
    else
      bad "fix-ci prompt lacks implement-loop on a fresh origin/fix-x, never rebase, the fast-forward push or the rejected-push comment, or names origin/main"
    fi
  fi

  # An unattended build is told it may push, and records when it started.
  if script "$C" "Write the build prompt" GITHUB_OUTPUT; then
    : >"$TMP/out"
    GITHUB_EVENT_NAME=issues GH_LABELS="[$SPEC]" GITHUB_OUTPUT="$TMP/out" bash -e "$TMP/step.sh" >/dev/null 2>&1 || true
    if grep -qF 'authorizes pushing that branch' "$TMP/out" && grep -qF 'Ending without that comment fails the build' "$TMP/out" &&
       grep -qF 'comment on #9 with the pull request link' "$TMP/out" &&
       grep -qF 'Start that closing comment, and no other comment, with the line factory-done:77' "$TMP/out" &&
       grep -Eq '^started=[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}Z$' "$TMP/out"; then
      ok "build prompt authorizes the push, names the run marker and records its start"
    else
      bad "build prompt lacks the push authorization, the fail-the-build warning, the run marker or started="
    fi
  fi

  # A build passes only with its own closing comment: by claude[bot], created during the
  # run, carrying this run's marker. Anything else fails and is reported on #N.
  if script "$C" "Check the build left its closing comment" "gh api"; then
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
    : >"$GH_STUB_LOG"; rc=0
    N=9 STARTED="$T0" RESULT=success RUN_URL=u GH_FAIL=1 bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
    if [ "$rc" -ne 0 ] && grep -q 'issue comment 9 .*could not be checked' "$GH_STUB_LOG"; then
      ok "outcome check: a failed comment lookup is reported on the work order"
    else
      bad "outcome check: a failed comment lookup is not reported; log: $(tr '\n' ' ' <"$GH_STUB_LOG")"
    fi
  fi

  # The outcome is its own job, so it reports a build that failed, timed out or was
  # cancelled, and it skips label events the build job ignored (a plain `bug` label).
  oj="$(awk '/^  outcome:$/ { f = 1 } f' "$C")"
  if grep -qF 'needs: claude' <<<"$oj" &&
     grep -qF "if: always() && github.event.action == 'labeled' && needs.claude.result != 'skipped'" <<<"$oj" &&
     grep -qF 'started: ${{ steps.prompt.outputs.started }}' "$C"; then
    ok "outcome job runs after the build job however it ended, never for a skipped build"
  else
    bad "outcome job lacks needs: claude, the always()/labeled/not-skipped condition, or the started output"
  fi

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
  # the three mandatory plugins, and checks that source before Claude starts.
  pin="$(sed -n 's/^      NEXUS_HOME_SHA: *//p' "$C")"
  nh="$(awk '/repository: \$\{\{ github.repository_owner \}\}\/nexus-home$/ { f = 1 } f && /^      - / { exit } f' "$C")"
  if [[ $pin =~ ^[0-9a-f]{40}$ ]] && grep -qF 'ref: ${{ env.NEXUS_HOME_SHA }}' <<<"$nh"; then
    ok "nexus-home checkout is pinned to a full commit"
  else
    bad "nexus-home checkout lacks ref: \${{ env.NEXUS_HOME_SHA }} with a full 40-hex job pin (got '$pin')"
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
  m=$(ln_of 'run: mv .nexus-home ../nexus-home'); k=$(ln_of '- name: Check the Nexus tooling source'); a=$(ln_of 'uses: anthropics/claude-code-action')
  if [ -n "$m" ] && [ -n "$k" ] && [ -n "$a" ] && [ "$m" -lt "$k" ] && [ "$k" -lt "$a" ]; then
    ok "the tooling source is checked after it is moved and before Claude starts"
  else
    bad "the tooling check must sit between the nexus-home move and the claude-code-action step (lines '$m' '$k' '$a')"
  fi

  # The check fails a source at another commit, without its factory policy, catalog,
  # core or canonical review file, or carrying private paths, and an extension that needs
  # a newer core. On success it exports the physical source path as NEXUS_HOME.
  if script "$C" "Check the Nexus tooling source" NEXUS_HOME_SHA; then
    H="$TMP/ws/nexus-home"; W="$TMP/ws/repo"
    for c in "complete|pass" "wrong revision|fail" "no factory routing|fail" "no dependency manifest|fail" \
             "no Claude catalog|fail" "no implement-loop core|fail" "no canonical review|fail" \
             "canonical review is a directory|fail" "private reference/|fail" \
             "private .agents/memory/|fail" "extension needs a newer core|fail" "no extension config|pass"; do
      IFS='|' read -r name want <<<"$c"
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
      esac
      : >"$TMP/env"; : >"$TMP/nxil.log"; rc=0
      (cd "$W" && NEXUS_HOME_SHA="$sha" GITHUB_ENV="$TMP/env" bash -e "$TMP/step.sh") >/dev/null 2>&1 || rc=$?
      if [ "$want" = pass ] && [ "$rc" -eq 0 ] && [ "$(cat "$TMP/env")" = "NEXUS_HOME=$(cd "$H" && pwd -P)" ] &&
         { [ "$name" = "no extension config" ] || [ "$(cat "$TMP/nxil.log")" = "check-core --config .agents/implement-loop.config" ]; }; then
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
           'not on PATH'; do
    grep -qF -- "$p" <<<"$flat" || missing="$missing [$p]"
  done
  if [ -z "$missing" ]; then
    ok "claude_args hands off to one controller with full skill reads, source, TDD policy and no installs"
  else
    bad "claude_args handoff lacks:$missing"
  fi

  # Builds take the model and effort for their size; mentions keep Claude Code's default.
  pick="$(grep -o "github.event.label.name == 'factory:small'.*--model.*|| ''" <<<"$args" || true)"
  printf '%s\n' 'const [e, c] = process.argv.slice(2); console.log(new Function("github", `return (${e});`)(JSON.parse(c)));' >"$TMP/value.mjs"
  for c in "small|issues|labeled|factory:small|--model sonnet --effort medium" \
           "medium|issues|labeled|factory:medium|--model opus --effort high" \
           "fix-ci|pull_request|labeled|factory:fix-ci|--model opus --effort high" \
           "mention|issue_comment|created||"; do
    IFS='|' read -r name ev act label want <<<"$c"
    got="$(node "$TMP/value.mjs" "$pick" "{\"event_name\":\"$ev\",\"event\":{\"action\":\"$act\",\"label\":{\"name\":\"$label\"}}}" 2>&1)" || got="error: $got"
    if [ -n "$pick" ] && [ "$got" = "$want" ]; then ok "claude_args model: $name -> '${got}'"; else bad "claude_args model: $name -> '${got}', want '$want'"; fi
  done
else
  echo "skip claude.yml (not adopted)"
fi

R="$WF/factory-route.yml"
if [ -f "$R" ]; then
  rule "$R" skip "factory:small (claude.yml)" issues '"action":"labeled","label":{"name":"factory:small"},"issue":{"assignees":[]}'
  rule "$R" run "unassigned factory:large" issues '"action":"labeled","label":{"name":"factory:large"},"issue":{"assignees":[]}'
  rule "$R" skip "assigned factory:large" issues '"action":"labeled","label":{"name":"factory:large"},"issue":{"assignees":[{"login":"a"}]}'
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
      for c in "valid|[$SPEC]|/implement-loop SPEC-086" "none|[]|nothing to build yet"; do
        IFS='|' read -r name labels text <<<"$c"
        s="$(spec "$labels")"; : >"$GH_STUB_LOG"; rc=0
        SPEC="$s" bash -e "$TMP/step.sh" >/dev/null 2>&1 || rc=$?
        if [ "$rc" -eq 0 ] && grep -qF "$text" "$GH_STUB_LOG" && grep -q 'add-label needs:owner' "$GH_STUB_LOG" && ! grep -q assignees "$GH_STUB_LOG"; then
          ok "large route: $name spec label -> owner comment"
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
