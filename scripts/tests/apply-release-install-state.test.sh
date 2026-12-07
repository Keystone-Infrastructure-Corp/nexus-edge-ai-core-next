#!/usr/bin/env bash
# `install.sh --rollback` reads previous_good_version from install-state.json,
# but a cloud OTA never runs the installer. Runs the real applier's post-health
# `prune` against a temp prefix and config dir and checks it leaves the file
# naming what is on disk. The host-mount escape (read-only /etc inside the
# engine's sandbox) only runs on Linux under systemd; here the dir is writable.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
applier="$here/../../deploy/nexus-apply-release"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
export NEXUS_PREFIX="$work/opt" NEXUS_CONFIG_DIR="$work/etc"
state="$NEXUS_CONFIG_DIR/install-state.json"

fail() { echo "FAIL: $*" >&2; exit 1; }
key() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get(sys.argv[2]))' "$state" "$1"; }
# The lookup scripts/install.sh --rollback does, verbatim.
rollback_target() {
    python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("previous_good_version") or "")' "$state"
}
prune() { bash "$applier" prune "$1" >"$work/log" 2>&1 || fail "prune $1 exited non-zero: $(cat "$work/log")"; }

# Releases B and C on disk, current -> C; the state file still says what the
# installer wrote before two OTAs: current A, no previous.
fixture() {
    rm -rf "$NEXUS_PREFIX" "$NEXUS_CONFIG_DIR"
    mkdir -p "$NEXUS_PREFIX/releases/B/scripts" "$NEXUS_PREFIX/releases/C/scripts" "$NEXUS_CONFIG_DIR"
    # Every release ships its applier; a tree without one is ambiguous to the
    # applier's mode check (SPEC-111), so these model SPEC-111 releases.
    printf '#!/bin/sh\n# nexus-helper-epoch: 1\n' > "$NEXUS_PREFIX/releases/B/scripts/nexus-apply-release"
    cp "$NEXUS_PREFIX/releases/B/scripts/nexus-apply-release" "$NEXUS_PREFIX/releases/C/scripts/"
    ln -s "$NEXUS_PREFIX/releases/C" "$NEXUS_PREFIX/current"
    cat > "$state" <<'JSON'
{"channel": "beta", "current_version": "A", "installed_at": 1700000000,
 "previous_good_version": null, "systemd_unit_sha256": "abc123"}
JSON
    chmod 0640 "$state"
}

# 1. After the post-health prune the file names C as current and B as the
#    rollback target, keeps its other keys and its mode.
fixture
prune B
[[ "$(key current_version)" == "C" ]] || fail "current_version: want C, got $(key current_version)"
[[ "$(key previous_good_version)" == "B" ]] || fail "previous_good_version: want B, got $(key previous_good_version)"
[[ "$(key channel)" == "beta" ]] || fail "channel not preserved"
[[ "$(key installed_at)" == "1700000000" ]] || fail "installed_at not preserved"
[[ "$(key systemd_unit_sha256)" == "abc123" ]] || fail "systemd_unit_sha256 not preserved"
mode="$(python3 -c 'import os,sys; print(oct(os.stat(sys.argv[1]).st_mode & 0o777))' "$state")"
[[ "$mode" == "0o640" ]] || fail "mode not preserved: $mode"
[[ "$(rollback_target)" == "B" && -d "$NEXUS_PREFIX/releases/B" ]] \
    || fail "--rollback lookup: want B on disk, got '$(rollback_target)'"

# 2. A keep version with no release dir is never recorded as the rollback target.
fixture
prune A
[[ "$(key current_version)" == "C" ]] || fail "current_version: want C, got $(key current_version)"
[[ -z "$(rollback_target)" ]] || fail "--rollback lookup named a missing release: $(rollback_target)"

# 3. No config dir: the prune still succeeds and creates nothing.
fixture
rm -rf "$NEXUS_CONFIG_DIR"
prune B
[[ ! -e "$NEXUS_CONFIG_DIR" ]] || fail "prune created $NEXUS_CONFIG_DIR"

# 4. A cloud rollback (reflip) is never followed by a prune: the file must name
#    the release now current, with no rollback target. systemd-run/systemctl are
#    stubbed so no real service is touched.
fixture
mkdir -p "$work/bin"
printf '#!/bin/sh\nexit 0\n' > "$work/bin/systemd-run"
cp "$work/bin/systemd-run" "$work/bin/systemctl"
chmod +x "$work/bin/systemd-run" "$work/bin/systemctl"
PATH="$work/bin:$PATH" bash "$applier" reflip B >"$work/log" 2>&1 || fail "reflip B exited non-zero: $(cat "$work/log")"
[[ "$(key current_version)" == "B" ]] || fail "reflip current_version: want B, got $(key current_version)"
[[ -z "$(rollback_target)" ]] || fail "reflip left a rollback target: $(rollback_target)"
[[ "$(key channel)" == "beta" ]] || fail "reflip dropped channel"

# 5. The post-health prune also reaps claim dirs an interrupted apply left.
fixture
mkdir -p "$NEXUS_PREFIX/.apply.stale1/tree"
prune B
[[ ! -e "$NEXUS_PREFIX/.apply.stale1" ]] || fail "prune left a stale claim dir"

echo "apply-release-install-state: ok"
