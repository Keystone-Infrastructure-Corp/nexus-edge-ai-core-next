#!/usr/bin/env bash
# The root applier must authenticate the release bytes it installs itself
# (BUG-394): the engine verifies the signed manifest as `nexus`, but sudo lets
# `nexus` call the applier directly, so a compromised service account could
# otherwise stage any archive and have root extract it and run helpers from it.
#
# Runs the real applier as root against a temp prefix and config dir, with the
# staged inputs owned by an unprivileged uid (the nexus account's role). The
# release key is embedded in the applier, so the fixture applier carries a test
# key in its place. Every rejected case must leave no side effect: no extracted
# tree, `current` unchanged, no restart. systemd-run/systemctl are stubbed.
# Linux only, as root (CI runs it under sudo; locally use a throwaway
# container), and never on a host with an installed applier.
set -euo pipefail

[[ "$(uname -s)" == "Linux" && "$EUID" -eq 0 ]] \
    || { echo "FAIL: run as root on Linux (sudo in CI, or a container)" >&2; exit 1; }
[[ ! -e /usr/local/sbin/nexus-apply-deps ]] \
    || { echo "FAIL: refusing to run on a host with an installed applier" >&2; exit 1; }

# CI runs this under sudo; the applier ignores every NEXUS_* override when
# SUDO_USER is set, so the fixture invocations must not inherit it.
unset SUDO_USER SUDO_UID SUDO_GID SUDO_COMMAND

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
chmod 0755 "$work"
install -d -m 0755 "$work/sbin" "$work/bin" "$work/src" "$work/keys" "$work/journald"
applier="$work/sbin/nexus-apply-release"
export NEXUS_PREFIX="$work/opt" NEXUS_CONFIG_DIR="$work/etc" NEXUS_SBIN_DIR="$work/sbin"
export NEXUS_JOURNALD_DIR="$work/journald"
staging="$NEXUS_PREFIX/staging"
state="$NEXUS_CONFIG_DIR/install-state.json"
effects="$work/side-effects.log"
real_openssl="$(command -v openssl)"

for stub in systemd-run systemctl; do
    printf '#!/bin/sh\necho "%s $*" >> "%s"\nexit 0\n' "$stub" "$effects" > "$work/bin/$stub"
    chmod +x "$work/bin/$stub"
done

failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }

openssl genpkey -algorithm ed25519 -out "$work/keys/signing.pem" 2>/dev/null
openssl genpkey -algorithm ed25519 -out "$work/keys/other.pem" 2>/dev/null
openssl pkey -in "$work/keys/signing.pem" -pubout -out "$work/keys/signing.pub.pem"

# The SPEC-111 applier with the test key in place of the embedded release key.
spec111="$work/spec111-applier"
python3 -I - "$here/../../deploy/nexus-apply-release" "$work/keys/signing.pub.pem" "$spec111" <<'PY'
import re, sys
src, key, out = sys.argv[1:]
pem = open(key).read().strip()
text, n = re.subn(r"-----BEGIN PUBLIC KEY-----\n.*?\n-----END PUBLIC KEY-----",
                  lambda m: pem, open(src).read(), flags=re.S)
if n != 1:
    sys.exit("the applier must embed exactly one PEM public key")
open(out, "w").write(text)
PY
chmod 0755 "$spec111"
# A pre-SPEC-111 applier: no nexus-helper-epoch line.
printf '#!/bin/sh\necho pre-epoch applier\n' > "$work/old-applier"

# A release tree <version>/ with a marker naming its flavour, packed like
# release.yml does (single bare-version top-level dir). It carries the SPEC-111
# applier unless another one is named.
make_release() { # <out.tar.gz> <version> <marker> [<applier>]
    local d
    d="$(mktemp -d)"
    mkdir -p "$d/$2/bin" "$d/$2/lib" "$d/$2/scripts"
    install -m 0755 "${4:-$spec111}" "$d/$2/scripts/nexus-apply-release"
    printf '%s\n' "$2" > "$d/$2/VERSION"
    printf '%s\n' "$3" > "$d/$2/marker"
    printf '#!/bin/sh\necho %s\n' "$3" > "$d/$2/bin/nexus-engine"
    printf 'lib\n' > "$d/$2/lib/libx.so.1"
    ln -s libx.so.1 "$d/$2/lib/libx.so"
    tar --owner=0 --group=0 --numeric-owner -C "$d" -czf "$1" "$2"
    rm -rf "$d"
}

# A hand-built archive for shapes GNU tar will not create: <out> <spec...>,
# each spec `file:<name>[:<octal mode>]`, `sym:<name>:<target>` or
# `hard:<name>:<target>`.
make_raw_archive() {
    python3 -I - "$@" <<'PY'
import io, sys, tarfile
out, specs = sys.argv[1], sys.argv[2:]
with tarfile.open(out, "w:gz") as tf:
    for spec in specs:
        kind, name, *rest = spec.split(":")
        info = tarfile.TarInfo(name)
        if kind == "file":
            data = b"evil\n"
            info.size = len(data)
            info.mode = int(rest[0], 8) if rest else 0o644
            tf.addfile(info, io.BytesIO(data))
            continue
        info.type = tarfile.SYMTYPE if kind == "sym" else tarfile.LNKTYPE
        info.linkname = rest[0]
        tf.addfile(info)
PY
}

sha256() { sha256sum "$1" | cut -d' ' -f1; }

# The canonical manifest bytes of crates/nexus-engine/src/cloud_update.rs
# (canonical_bytes): compact, sorted-key JSON, no trailing newline.
make_manifest() { # <out> <version> <sha256>
    printf '{"artifact_sha256":"%s","artifact_url":"https://example.test/engine.tar.gz","channel":"stable","max_wire_v":1,"min_engine_version_to_apply":null,"min_wire_v":1,"version":"%s"}' \
        "$3" "$2" > "$1"
}

sign() { # <manifest> <out.sig> [<key>]  -> base64 signature, as the payload carries it
    "$real_openssl" pkeyutl -sign -inkey "${3:-$work/keys/signing.pem}" -rawin \
        -in "$1" -out "$1.bin"
    base64 -w0 "$1.bin" > "$2"
}

# A release tree already on disk, carrying the given applier.
tree() { # <version> <applier>
    install -d -m 0755 "$NEXUS_PREFIX/releases/$1/scripts"
    install -m 0755 "$2" "$NEXUS_PREFIX/releases/$1/scripts/nexus-apply-release"
}

# Fresh prefix: release 0.1.0 is current and the rollback target, a SPEC-111
# tree (strict mode) or, with `legacy`, a pre-SPEC-111 one. No key file exists
# anywhere: the applier embeds it. install-state.json is root-owned, as the
# installer writes it. The SPEC-111 applier and deps wrapper are installed.
fixture() { # [legacy]
    rm -rf "$NEXUS_PREFIX" "$NEXUS_CONFIG_DIR" "$effects"
    install -d -m 0755 "$NEXUS_PREFIX" "$NEXUS_PREFIX/releases" "$NEXUS_CONFIG_DIR"
    install -d -m 0750 -o 65534 -g 65534 "$staging"
    if [[ "${1:-}" == legacy ]]; then tree 0.1.0 "$work/old-applier"; else tree 0.1.0 "$spec111"; fi
    printf 'rollback target\n' > "$NEXUS_PREFIX/releases/0.1.0/marker"
    ln -s "$NEXUS_PREFIX/releases/0.1.0" "$NEXUS_PREFIX/current"
    printf '{"current_version": "0.1.0", "previous_good_version": null}\n' > "$state"
    chmod 0644 "$state"
    install -m 0755 "$spec111" "$applier"
    install -m 0755 "$here/../../deploy/nexus-apply-deps" "$work/sbin/nexus-apply-deps"
    rm -f "$work/sbin/nexus-diag"
}

# Stage as the service account would: files owned by the unprivileged uid.
stage() { # <tarball> [<manifest> <sig>]
    install -m 0640 -o 65534 -g 65534 "$1" "$staging/update.tar.gz"
    if [[ $# -ge 3 ]]; then
        install -m 0640 -o 65534 -g 65534 "$2" "$staging/update.manifest.json"
        install -m 0640 -o 65534 -g 65534 "$3" "$staging/update.manifest.sig"
    fi
}

rc=0
apply() { rc=0; PATH="$work/bin:$PATH" bash "$applier" apply "$1" >"$work/log" 2>&1 || rc=$?; return "$rc"; }
reflip() { rc=0; PATH="$work/bin:$PATH" bash "$applier" reflip "$1" >"$work/log" 2>&1 || rc=$?; return "$rc"; }
prune() { rc=0; PATH="$work/bin:$PATH" bash "$applier" prune "$1" >"$work/log" 2>&1 || rc=$?; return "$rc"; }
current_is() { [[ "$(readlink "$NEXUS_PREFIX/current")" == "$NEXUS_PREFIX/releases/$1" ]]; }
recorded_previous_good() {
    python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1])).get("previous_good_version") or "")' "$state"
}

no_side_effects() { # <case> <version...>
    local name="$1" v
    shift
    for v in "$@"; do
        [[ ! -e "$NEXUS_PREFIX/releases/$v" ]] || fail "$name: extracted releases/$v"
    done
    [[ "$(readlink "$NEXUS_PREFIX/current")" == "$NEXUS_PREFIX/releases/0.1.0" ]] \
        || fail "$name: current moved to $(readlink "$NEXUS_PREFIX/current")"
    [[ "$(cat "$NEXUS_PREFIX/releases/0.1.0/marker")" == "rollback target" ]] \
        || fail "$name: rollback target changed"
    [[ ! -s "$effects" ]] || fail "$name: restart requested: $(cat "$effects")"
    [[ -z "$(find "$work" -name escaped -print -quit)" ]] || fail "$name: wrote outside the release root"
}

expect_rejected() { # <case> <version> [<more versions that must not appear>...]
    local name="$1" v="$2"
    shift
    if apply "$v"; then
        fail "$name: apply $v exited 0: $(tr '\n' ' ' < "$work/log")"
    fi
    no_side_effects "$name" "$@"
}

src="$work/src"
make_release "$src/good.tar.gz" 0.2.0 good
make_manifest "$src/good.json" 0.2.0 "$(sha256 "$src/good.tar.gz")"
sign "$src/good.json" "$src/good.sig"

# --- unsigned_release_has_no_privileged_side_effects --------------------------
fixture
stage "$src/good.tar.gz"
expect_rejected unsigned 0.2.0

# --- altered archive (bytes differ from the signed digest) --------------------
fixture
make_release "$src/evil.tar.gz" 0.2.0 evil
stage "$src/evil.tar.gz" "$src/good.json" "$src/good.sig"
expect_rejected altered-archive 0.2.0

# --- altered manifest (signature no longer covers it) -------------------------
fixture
make_release "$src/v3.tar.gz" 0.3.0 good
make_manifest "$src/altered.json" 0.3.0 "$(sha256 "$src/v3.tar.gz")"
stage "$src/v3.tar.gz" "$src/altered.json" "$src/good.sig"
expect_rejected altered-manifest 0.3.0

# --- wrong version (signed for 0.2.0, invoked and packed as 0.3.0) ------------
fixture
make_manifest "$src/wrongv.json" 0.2.0 "$(sha256 "$src/v3.tar.gz")"
sign "$src/wrongv.json" "$src/wrongv.sig"
stage "$src/v3.tar.gz" "$src/wrongv.json" "$src/wrongv.sig"
expect_rejected wrong-version 0.3.0 0.2.0

# --- wrong digest (signed digest names another archive) -----------------------
fixture
make_manifest "$src/wrongd.json" 0.3.0 "$(sha256 "$src/good.tar.gz")"
sign "$src/wrongd.json" "$src/wrongd.sig"
stage "$src/v3.tar.gz" "$src/wrongd.json" "$src/wrongd.sig"
expect_rejected wrong-digest 0.3.0

# --- signed by a key the box does not trust -----------------------------------
fixture
sign "$src/good.json" "$src/other.sig" "$work/keys/other.pem"
stage "$src/good.tar.gz" "$src/good.json" "$src/other.sig"
expect_rejected untrusted-key 0.2.0
[[ "$rc" == 1 ]] || fail "untrusted-key: exit $rc, want 1 (a bad signature is not a missing trust anchor)"

# --- staged input is a symlink (root must not follow it) ----------------------
fixture
install -d -m 0700 "$work/rootonly"
cp "$src/good.tar.gz" "$work/rootonly/good.tar.gz"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
rm -f "$staging/update.tar.gz"
ln -s "$work/rootonly/good.tar.gz" "$staging/update.tar.gz"
expect_rejected staged-symlink 0.2.0

# --- helper prerequisites fail closed, with their own exit code (3) -----------
# The applier holds the release key, so it is the trust anchor.
expect_untrusted() { # <case> <version>: rejected, and with the trust exit code
    expect_rejected "$@"
    [[ "$rc" == 3 ]] || fail "$1: exit $rc, want 3 (trust prerequisite)"
}
fixture
chmod 0775 "$applier"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
expect_untrusted writable-applier 0.2.0

# The deps wrapper runs as root after verification; it must be trusted too.
fixture
install -m 0775 /dev/null "$work/sbin/nexus-apply-deps"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
expect_untrusted writable-deps-wrapper 0.2.0

# The helper dir is trusted even when the applier runs from elsewhere.
fixture
install -d -m 0755 "$work/alt"
install -m 0755 "$spec111" "$work/alt/nexus-apply-release"
chmod 0775 "$work/sbin"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
saved_applier="$applier"
applier="$work/alt/nexus-apply-release"
expect_untrusted writable-sbin-dir 0.2.0
applier="$saved_applier"
chmod 0755 "$work/sbin"

# --- under sudo the test-only NEXUS_* overrides are ignored -------------------
fixture
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
rc=0
SUDO_USER=nexus PATH="$work/bin:$PATH" bash "$applier" apply 0.2.0 >"$work/log" 2>&1 || rc=$?
[[ "$rc" != 0 ]] || fail "sudo-override: apply honoured NEXUS_PREFIX under sudo"
no_side_effects sudo-override 0.2.0

# --- signed archives that try to leave releases/<version>/ ---------------------
escape_case() { # <case> <version> <spec...>
    local name="$1" v="$2"
    shift 2
    fixture
    make_raw_archive "$src/$name.tar.gz" "$@"
    make_manifest "$src/$name.json" "$v" "$(sha256 "$src/$name.tar.gz")"
    sign "$src/$name.json" "$src/$name.sig"
    stage "$src/$name.tar.gz" "$src/$name.json" "$src/$name.sig"
    expect_rejected "$name" "$v"
}
escape_case traversal-entry 0.4.0 "file:0.4.0/VERSION" "file:0.4.0/../../escaped"
escape_case absolute-entry 0.4.0 "file:0.4.0/VERSION" "file:$work/escaped"
escape_case other-release-entry 0.4.0 "file:0.4.0/VERSION" "file:0.1.0/marker"
escape_case absolute-symlink 0.4.0 "file:0.4.0/VERSION" "sym:0.4.0/out:$work" "file:0.4.0/out/escaped"
escape_case escaping-symlink 0.4.0 "file:0.4.0/VERSION" "sym:0.4.0/out:../.." "file:0.4.0/out/escaped"
escape_case escaping-hardlink 0.4.0 "file:0.4.0/VERSION" "hard:0.4.0/h:0.1.0/marker"
escape_case setuid-entry 0.4.0 "file:0.4.0/VERSION" "file:0.4.0/bin/su:4755"
escape_case world-writable-entry 0.4.0 "file:0.4.0/VERSION" "file:0.4.0/bin/w:0666"

# --- staged_release_replacement_cannot_change_verified_bytes ------------------
# An openssl shim swaps the staged archive while the signature is being
# checked; the applier must install the bytes it claimed and verified.
fixture
make_release "$src/swap.tar.gz" 0.2.0 evil
cat > "$work/bin/openssl" <<EOF
#!/bin/sh
cp "$src/swap.tar.gz" "$staging/update.tar.gz" 2>/dev/null || true
exec "$real_openssl" "\$@"
EOF
chmod +x "$work/bin/openssl"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
apply 0.2.0 || fail "swap: valid apply failed: $(tr '\n' ' ' < "$work/log")"
[[ "$(cat "$NEXUS_PREFIX/releases/0.2.0/marker" 2>/dev/null)" == "good" ]] \
    || fail "swap: installed bytes are not the verified ones"
rm -f "$work/bin/openssl"

# --- older_signed_release_cannot_downgrade_the_root_helpers -------------------
# Every older release is signed with the same key, so a replayed one must not
# put back helpers from before a security fix: refresh_appliers refuses any
# helper whose epoch is below the running applier's or the installed one's.
make_helper_release() { # <out.tar.gz> <version> <applier source>
    local d
    d="$(mktemp -d)"
    mkdir -p "$d/$2/scripts"
    printf '%s\n' "$2" > "$d/$2/VERSION"
    cp "$3" "$d/$2/scripts/nexus-apply-release"
    printf '#!/bin/sh\necho pre-epoch deps\n' > "$d/$2/scripts/nexus-apply-deps"
    printf '#!/bin/sh\necho pre-epoch diag\n' > "$d/$2/scripts/nexus-diag"
    chmod 0755 "$d/$2/scripts/"*
    tar --owner=0 --group=0 --numeric-owner -C "$d" -czf "$1" "$2"
    rm -rf "$d"
}
signed_stage() { # <tarball> <version>
    make_manifest "$1.json" "$2" "$(sha256 "$1")"
    sign "$1.json" "$1.sig"
    stage "$1" "$1.json" "$1.sig"
}
make_helper_release "$src/old.tar.gz" 0.0.9 "$work/old-applier"

# In legacy mode (`current` predates SPEC-111) an older release still applies,
# but its helpers do not. Strict mode refuses it outright (below).
fixture legacy
signed_stage "$src/old.tar.gz" 0.0.9
apply 0.0.9 || fail "downgrade: an older release must still apply in legacy mode: $(tr '\n' ' ' < "$work/log")"
cmp -s "$applier" "$spec111" || fail "downgrade: installed applier replaced by a pre-epoch one"
cmp -s "$work/sbin/nexus-apply-deps" "$here/../../deploy/nexus-apply-deps" \
    || fail "downgrade: pre-epoch nexus-apply-deps installed"
[[ ! -e "$work/sbin/nexus-diag" ]] || fail "downgrade: pre-epoch nexus-diag installed"

# A malformed epoch counts as below the floor, never as a pass: `08` is not
# valid bash arithmetic and a 20-digit value overflows.
for bad in 08 99999999999999999999; do
    printf '#!/bin/sh\n# nexus-helper-epoch: %s\necho malformed\n' "$bad" > "$src/bad-applier"
    make_helper_release "$src/bad.tar.gz" 0.0.8 "$src/bad-applier"
    fixture legacy
    signed_stage "$src/bad.tar.gz" 0.0.8
    apply 0.0.8 || fail "epoch $bad: apply failed: $(tr '\n' ' ' < "$work/log")"
    cmp -s "$applier" "$spec111" || fail "epoch $bad: installed applier replaced"
    # In strict mode a malformed epoch is below 1, so the release is refused.
    fixture
    signed_stage "$src/bad.tar.gz" 0.0.8
    expect_rejected "strict-epoch-$bad" 0.0.8
done

# Control: a same-epoch applier fix still reaches the box.
fixture
cp "$spec111" "$src/fixed-applier"
echo '# a same-epoch fix' >> "$src/fixed-applier"
make_helper_release "$src/fixed.tar.gz" 0.3.0 "$src/fixed-applier"
signed_stage "$src/fixed.tar.gz" 0.3.0
apply 0.3.0 || fail "same-epoch: apply failed: $(tr '\n' ' ' < "$work/log")"
cmp -s "$applier" "$src/fixed-applier" || fail "same-epoch: applier fix not refreshed"

# --- sandboxed_refresh_reaches_a_read_only_sbin_dir (BUG-386) -----------------
# The engine runs the applier under ProtectSystem=full: the sbin dir is
# read-only to it and only systemd-run reaches the host mounts. Reproduce that
# with a private mount namespace whose sbin dir is a read-only bind, and a
# systemd-run that runs its command back in this script's namespace.
fixture
signed_stage "$src/fixed.tar.gz" 0.3.0
install -d -m 0755 "$work/host-bin"
cat > "$work/host-bin/systemd-run" <<EOF
#!/bin/bash
echo "systemd-run \$*" >> "$effects"
# Real systemd-run may expand these in its argv.
for a in "\$@"; do [[ "\$a" == *[\\\$%]* ]] && { echo "systemd-run would expand: \$a" >&2; exit 99; }; done
while [[ "\${1:-}" == --* ]]; do
    case "\$1" in --setenv=*) export "\${1#--setenv=}" ;; esac
    shift
done
exec nsenter --mount=/proc/$$/ns/mnt -- "\$@"
EOF
chmod 0755 "$work/host-bin/systemd-run"
rc=0
PATH="$work/host-bin:$work/bin:$PATH" unshare --mount --propagation private bash -c \
    'mount --bind "$1" "$1" && mount -o remount,ro,bind "$1" && exec bash "$2" apply 0.3.0' \
    _ "$work/sbin" "$applier" >"$work/log" 2>&1 || rc=$?
(( rc == 0 )) || fail "read-only sbin: apply failed: $(tr '\n' ' ' < "$work/log")"
cmp -s "$applier" "$src/fixed-applier" \
    || fail "read-only sbin: applier fix not refreshed: $(grep -m1 'refresh' "$work/log" || true)"
[[ "$(stat -c '%u %a' "$applier")" == "0 755" ]] || fail "read-only sbin: refreshed applier not root 0755"
[[ -z "$(find "$work/sbin" -name '.nexus-*' -print -quit)" ]] || fail "read-only sbin: staging file left behind"

# Cores still running a pre-BUG-386 applier stage inside the sandbox; they can
# take this fix by OTA only because every applier since #254 installs the
# release's unit on the host mounts, and that unit makes the sbin dir writable.
grep -qE '^ReadWritePaths=.*[ =]-?/usr/local/sbin( |$)' "$here/../../deploy/systemd/nexus-engine.service" \
    || fail "engine unit: ReadWritePaths lacks /usr/local/sbin, so old appliers cannot refresh by OTA"

# --- strict_apply_refuses_a_pre_spec111_target --------------------------------
# A replayed older release is still signed, but once `current` is SPEC-111
# aware it would put back an engine that stages no manifest: refused before
# any side effect.
fixture
signed_stage "$src/old.tar.gz" 0.0.9
expect_rejected strict-pre-spec111-target 0.0.9
cmp -s "$applier" "$spec111" || fail "strict-pre-spec111-target: installed applier replaced"

# --- strict mode is the default on anything ambiguous -------------------------
# `current` pointing outside releases/ (or not a link) is never legacy: an
# unsigned apply stays refused.
fixture
install -d -m 0755 "$work/elsewhere"
ln -sfn "$work/elsewhere" "$NEXUS_PREFIX/current"
stage "$src/good.tar.gz"
apply 0.2.0 && fail "ambiguous-current: unsigned apply accepted: $(tr '\n' ' ' < "$work/log")"
[[ ! -e "$NEXUS_PREFIX/releases/0.2.0" && ! -s "$effects" ]] || fail "ambiguous-current: side effect"

# --- strict_reflip_only_to_the_recorded_rollback_target -----------------------
# A pre-SPEC-111 tree still on disk that is not the root-recorded rollback
# target must not become `current` again: that would reopen legacy mode.
fixture
tree 0.0.5 "$work/old-applier"
reflip 0.0.5 && fail "strict-reflip: reflip to a pre-SPEC-111 non-target accepted"
current_is 0.1.0 || fail "strict-reflip: current moved to $(readlink "$NEXUS_PREFIX/current")"
[[ ! -s "$effects" ]] || fail "strict-reflip: restart requested"
# The same tree named by an untrusted (group-writable) state file: refused.
fixture
tree 0.0.5 "$work/old-applier"
printf '{"current_version": "0.1.0", "previous_good_version": "0.0.5"}\n' > "$state"
chmod 0664 "$state"
reflip 0.0.5 && fail "strict-reflip: an untrusted install-state named the target"
current_is 0.1.0 || fail "strict-reflip-untrusted: current moved"
# Control: reflips between SPEC-111 trees are unchanged.
fixture
tree 0.1.1 "$spec111"
reflip 0.1.1 || fail "strict-reflip: SPEC-111 reflip refused: $(tr '\n' ' ' < "$work/log")"
current_is 0.1.1 || fail "strict-reflip: SPEC-111 reflip did not flip"

# A strict prune cannot name a lingering pre-SPEC-111 tree as the rollback
# target, so it cannot be reflipped to afterwards.
fixture
tree 0.0.5 "$work/old-applier"
prune 0.0.5 || fail "strict-prune: exited $rc"
[[ ! -e "$NEXUS_PREFIX/releases/0.0.5" ]] || fail "strict-prune: kept a pre-SPEC-111 non-target"
[[ "$(recorded_previous_good)" != 0.0.5 ]] || fail "strict-prune: recorded 0.0.5 as previous_good"

# --- existing appliance: old applier -> first SPEC-111 release -> next OTA ----
# A pre-SPEC-111 applier, modelled on its `apply`: it extracts the staged
# archive unauthenticated, refreshes the root helpers from it, runs the deps
# wrapper before the flip, then flips `current`. The engine it serves stages
# no manifest.
cat > "$work/pre-spec111-applier" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
v="$2" p="$NEXUS_PREFIX" s="$NEXUS_SBIN_DIR"
tar --no-same-owner -xzf "$p/staging/update.tar.gz" -C "$p/releases"
for n in nexus-apply-release nexus-apply-deps nexus-diag; do
    [[ -r "$p/releases/$v/scripts/$n" ]] || continue
    cp "$p/releases/$v/scripts/$n" "$s/.$n.new" && chmod 0755 "$s/.$n.new" && mv -f "$s/.$n.new" "$s/$n"
done
[[ -x "$s/nexus-apply-deps" ]] && "$s/nexus-apply-deps" "$p/releases/$v" --no-prune
ln -sfn "$p/releases/$v" "$p/current"
EOF
make_release "$src/first.tar.gz" 0.5.0 first
# The first SPEC-111 release carries the real deps wrapper too.
d="$(mktemp -d)"
tar -xzf "$src/first.tar.gz" -C "$d"
install -m 0755 "$here/../../deploy/nexus-apply-deps" "$d/0.5.0/scripts/nexus-apply-deps"
tar --owner=0 --group=0 --numeric-owner -C "$d" -czf "$src/first.tar.gz" 0.5.0
rm -rf "$d"
make_release "$src/next.tar.gz" 0.6.0 next

transition() { # leaves current -> 0.5.0, applied by the pre-SPEC-111 applier
    fixture legacy
    install -m 0755 "$work/pre-spec111-applier" "$applier"
    stage "$src/first.tar.gz"
    PATH="$work/bin:$PATH" bash "$applier" apply 0.5.0 >"$work/log" 2>&1 \
        || fail "transition: old applier failed: $(tr '\n' ' ' < "$work/log")"
}
transition
cmp -s "$applier" "$spec111" || fail "transition: the SPEC-111 applier was not installed by the OTA"
current_is 0.5.0 || fail "transition: current not flipped to the first SPEC-111 release"
[[ "$(recorded_previous_good)" == 0.1.0 ]] \
    || fail "transition: rollback target not recorded before the flip (got '$(recorded_previous_good)')"
[[ -z "$(find "$NEXUS_CONFIG_DIR" "$NEXUS_PREFIX" -name '*.pem' -print -quit)" ]] \
    || fail "transition: a key file exists; the applier must not need one"
# The next OTA is staged by the first SPEC-111 engine (signed) and
# authenticated by the key embedded in the refreshed applier.
stage "$src/next.tar.gz"
apply 0.6.0 && fail "next-ota: unsigned apply accepted after the transition"
signed_stage "$src/next.tar.gz" 0.6.0
apply 0.6.0 || fail "next-ota: signed apply failed: $(tr '\n' ' ' < "$work/log")"
current_is 0.6.0 || fail "next-ota: current not flipped"
# The residual window closes: that apply recorded 0.5.0 as the rollback
# target, so the pre-SPEC-111 tree can no longer become current.
[[ "$(recorded_previous_good)" == 0.5.0 ]] || fail "window: next apply did not record 0.5.0"
reflip 0.1.0 && fail "window: reflip to the pre-SPEC-111 tree accepted after the next apply"
current_is 0.6.0 || fail "window: current moved"

# The post-health prune of the first SPEC-111 release keeps its recorded
# pre-SPEC-111 rollback target.
transition
prune 0.1.0 || fail "transition-prune: exited $rc"
[[ -d "$NEXUS_PREFIX/releases/0.1.0" ]] || fail "transition-prune: removed the recorded rollback target"
[[ "$(recorded_previous_good)" == 0.1.0 ]] || fail "transition-prune: rollback target not kept in install-state"

# Re-running deps for the release already current (only a direct call can)
# must not clear the recorded rollback target.
transition
printf '{"current_version": "0.5.0", "previous_good_version": "0.1.0"}\n' > "$state"
"$work/sbin/nexus-apply-deps" "$NEXUS_PREFIX/releases/0.5.0" --no-prune >"$work/log" 2>&1 \
    || fail "same-version deps: exited non-zero"
[[ "$(recorded_previous_good)" == 0.1.0 ]] || fail "same-version deps: cleared the rollback target"

# --- crash-loop rollback of the first SPEC-111 release, then a forward OTA ----
transition
: > "$effects"
reflip 0.1.0 || fail "crash-loop: reflip to the recorded rollback target refused: $(tr '\n' ' ' < "$work/log")"
current_is 0.1.0 || fail "crash-loop: current not back on 0.1.0"
# Back on the pre-SPEC-111 engine, which stages only the archive.
rm -f "$staging"/update.*
stage "$src/next.tar.gz"
apply 0.6.0 || fail "crash-loop: the next forward OTA failed: $(tr '\n' ' ' < "$work/log")"
current_is 0.6.0 || fail "crash-loop: forward OTA did not flip"

# --- PR #458 review: ambiguous trees are strict, roots checked before repair --
# A current tree without its applier, or with a group-writable path, is
# ambiguous: never legacy.
fixture legacy
rm -rf "$NEXUS_PREFIX/releases/0.1.0/scripts"
stage "$src/good.tar.gz"
expect_rejected legacy-tree-without-applier 0.2.0
for p in "" /scripts /scripts/nexus-apply-release; do
    fixture legacy
    chmod g+w "$NEXUS_PREFIX/releases/0.1.0$p"
    stage "$src/good.tar.gz"
    expect_rejected "group-writable-legacy-tree$p" 0.2.0
done

# An untrusted releases/ root is refused (exit 3), not repaired first.
fixture
chown 65534 "$NEXUS_PREFIX/releases"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
expect_untrusted foreign-owned-releases-dir 0.2.0
[[ "$(stat -c %u "$NEXUS_PREFIX/releases")" == 65534 ]] \
    || fail "foreign-owned-releases-dir: ownership repaired before the trust check"

# The deps wrapper records the rollback target, so it is required.
fixture
rm -f "$work/sbin/nexus-apply-deps"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
expect_untrusted missing-deps-wrapper 0.2.0

# Failing to record the rollback target stops the apply before the flip.
fixture
rm -f "$state"
mkdir "$state"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
apply 0.2.0 && fail "unrecorded-target: apply succeeded without recording the rollback target"
current_is 0.1.0 || fail "unrecorded-target: current flipped"
[[ ! -s "$effects" ]] || fail "unrecorded-target: restart requested"

# `current` outside releases/ is never recorded as the rollback target, even
# when a same-named tree exists in releases/.
fixture
install -d -m 0755 "$work/elsewhere/0.1.0"
ln -sfn "$work/elsewhere/0.1.0" "$NEXUS_PREFIX/current"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
apply 0.2.0 || fail "out-of-tree-current: signed apply failed: $(tr '\n' ' ' < "$work/log")"
[[ -z "$(recorded_previous_good)" ]] \
    || fail "out-of-tree-current: recorded $(recorded_previous_good) as the rollback target"

# --- valid signed release installs (success path control) ---------------------
fixture
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
if apply 0.2.0; then
    [[ "$(cat "$NEXUS_PREFIX/releases/0.2.0/marker")" == "good" ]] || fail "valid: wrong marker"
    [[ "$(readlink "$NEXUS_PREFIX/releases/0.2.0/lib/libx.so")" == "libx.so.1" ]] \
        || fail "valid: in-tree symlink not kept"
    [[ "$(readlink "$NEXUS_PREFIX/current")" == "$NEXUS_PREFIX/releases/0.2.0" ]] \
        || fail "valid: current not flipped"
    [[ -d "$NEXUS_PREFIX/releases/0.1.0" ]] || fail "valid: rollback target removed"
    grep -q '^systemd-run ' "$effects" || fail "valid: no restart scheduled"
    [[ "$(stat -c %u "$NEXUS_PREFIX/releases/0.2.0/marker")" == "0" ]] || fail "valid: tree not root-owned"
    [[ -z "$(find "$NEXUS_PREFIX" -maxdepth 1 -name '.apply.*' -print -quit)" ]] \
        || fail "valid: claimed copy left behind"
else
    fail "valid: apply failed: $(tr '\n' ' ' < "$work/log")"
fi

if (( failures )); then
    echo "apply-release-authenticity: $failures failure(s)" >&2
    exit 1
fi
echo "apply-release-authenticity: ok"
