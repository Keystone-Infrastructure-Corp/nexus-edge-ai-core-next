#!/bin/sh
# Writes one gate's result file and names its artifact: gate- + first 32 hex of SHA-256(context, UTF-8),
# the convention of nexus-home factory/runtime/policy.py `gate_artifact`. Usage: GATE_HEAD=<pr head or sha> gate-evidence.sh <context> <job status>
set -eu
context=$1 status=$2
case $context$status in *'"'* | *'\'*) echo "gate-evidence: refusing a quote or backslash" >&2; exit 1 ;; esac
name=gate-$(printf %s "$context" | { sha256sum 2>/dev/null || shasum -a 256; } | cut -c1-32)
path=${RUNNER_TEMP:?}/$name.json
printf '{"context":"%s","head":"%s","run_id":"%s","run_attempt":"%s","status":"%s"}\n' \
  "$context" "${GATE_HEAD:?}" "$GITHUB_RUN_ID" "$GITHUB_RUN_ATTEMPT" "$status" >"$path"
printf 'name=%s\npath=%s\n' "$name" "$path" >>"${GITHUB_OUTPUT:?}"
