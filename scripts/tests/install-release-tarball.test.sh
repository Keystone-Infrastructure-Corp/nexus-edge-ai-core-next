#!/usr/bin/env bash
# `install.sh --tarball` must install from the tarball, never from a tree
# already at releases/<version> (SPEC-111 review I1): an OTA applied by an older
# applier may have planted that tree, and the installer copies the root helpers
# out of it. Runs extract_release_tarball against a temp prefix with an
# existing dir, a symlink and nothing at the target, and checks the helper
# bytes, root ownership and traversal mode. Linux only, as root (CI runs it
# under sudo; locally use a throwaway container).
set -euo pipefail

[[ "$(uname -s)" == "Linux" && "$EUID" -eq 0 ]] \
    || { echo "FAIL: run as root on Linux (sudo in CI, or a container)" >&2; exit 1; }

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/install-common.sh
source "$here/../lib/install-common.sh"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
chmod 0755 "$work"
releases="$work/opt/releases"
target="$releases/0.2.0"

failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }

# The release as release.yml packs it, owned by a non-root uid like CI's.
d="$(mktemp -d)"
mkdir -p "$d/v0.2.0/scripts" "$d/v0.2.0/bin"
printf 'from the tarball\n' > "$d/v0.2.0/scripts/nexus-apply-release"
printf '#!/bin/sh\n' > "$d/v0.2.0/bin/nexus-engine"
chmod 0755 "$d/v0.2.0/scripts/nexus-apply-release" "$d/v0.2.0/bin/nexus-engine"
tar --owner=1001 --group=1001 --numeric-owner -C "$d" -czf "$work/release.tar.gz" v0.2.0
rm -rf "$d"

planted() { # a tree an earlier OTA left, with its own helper
    mkdir -p "$1/scripts"
    printf 'planted\n' > "$1/scripts/nexus-apply-release"
}

check() { # <case>
    local c="$1"
    [[ -d "$target" && ! -L "$target" ]] || fail "$c: $target is not a real directory"
    [[ "$(cat "$target/scripts/nexus-apply-release" 2>/dev/null)" == "from the tarball" ]] \
        || fail "$c: helper bytes did not come from the tarball"
    [[ -z "$(find "$target" ! -uid 0 -print -quit)" ]] || fail "$c: tree not root-owned"
    [[ "$(stat -c %a "$target")" == 755 ]] || fail "$c: release dir mode $(stat -c %a "$target"), want 755"
    [[ -z "$(find "$releases" -mindepth 1 -maxdepth 1 -name '.*' -print -quit)" ]] \
        || fail "$c: scratch dirs left in releases/"
}

run() { extract_release_tarball "$work/release.tar.gz" "$target" >"$work/log" 2>&1 || fail "$1: exited non-zero: $(cat "$work/log")"; }

rm -rf "$work/opt"
run fresh
check fresh

rm -rf "$work/opt"
mkdir -p "$releases"
planted "$target"
run existing-dir
check existing-dir

rm -rf "$work/opt"
mkdir -p "$releases"
planted "$work/elsewhere"
ln -s "$work/elsewhere" "$target"
run symlink
check symlink
[[ "$(cat "$work/elsewhere/scripts/nexus-apply-release")" == planted ]] \
    || fail "symlink: wrote through the link to $work/elsewhere"

if (( failures )); then
    echo "install-release-tarball: $failures failure(s)" >&2
    exit 1
fi
echo "install-release-tarball: ok"
