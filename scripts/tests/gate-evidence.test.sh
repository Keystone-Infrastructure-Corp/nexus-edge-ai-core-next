#!/usr/bin/env bash
# Offline test for .github/scripts/gate-evidence.sh (SPEC-099 Phase 2): the artifact name is the home
# factory's gate_artifact convention, the payload binds context/head/run/status, bad input is refused.
set -u
script="$(cd "$(dirname "$0")/../.." && pwd)/.github/scripts/gate-evidence.sh"
fail=0
check() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: want [$3] got [$2]"; fail=1; fi; }
run() { # run <context> <status> [GATE_HEAD]; sets $tmp, $rc
  tmp=$(mktemp -d)
  RUNNER_TEMP=$tmp GITHUB_OUTPUT=$tmp/out GITHUB_RUN_ID=77 GITHUB_RUN_ATTEMPT=2 \
    GATE_HEAD="${3-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa}" sh "$script" "$1" "$2" 2>/dev/null
  rc=$?
}
head=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa

run "ui (playwright e2e)" success
name=gate-fc548fc197ede5c9cd231855860efe25 # first 32 hex of SHA-256(context), as nexus-home policy.gate_artifact
check "exit 0" "$rc" 0
check "output names the artifact" "$(sed -n 1p "$tmp/out")" "name=$name"
check "output names the file" "$(sed -n 2p "$tmp/out")" "path=$tmp/$name.json"
check "payload" "$(cat "$tmp/$name.json")" \
  "{\"context\":\"ui (playwright e2e)\",\"head\":\"$head\",\"run_id\":\"77\",\"run_attempt\":\"2\",\"status\":\"success\"}"

run "ui (playwright e2e)" failure
check "failure status is recorded" "$(grep -c '"status":"failure"' "$tmp/$name.json")" 1

run 'a"b' success; check "quote refused" "$rc" 1
run 'a\b' success; check "backslash refused" "$rc" 1
run "x" 'su"c'; check "quote in status refused" "$rc" 1
run "x" success ""; check "empty head refused (any nonzero; dash exits 2)" "$([ "$rc" -ne 0 ] && echo nonzero)" nonzero

exit "$fail"
