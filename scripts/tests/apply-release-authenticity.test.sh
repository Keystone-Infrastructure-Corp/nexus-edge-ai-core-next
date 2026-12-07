#!/usr/bin/env bash
# The root applier must authenticate the release bytes it installs itself
# (BUG-394): the engine verifies the signed manifest as `nexus`, but sudo lets
# `nexus` call the applier directly, so a compromised service account could
# otherwise stage any archive and have root extract it and run helpers from it.
#
# Runs the real applier as root against a temp prefix and config dir, with the
# staged inputs owned by an unprivileged uid (the nexus account's role). Every
# rejected case must leave no side effect: no extracted tree, `current`
# unchanged, no restart. systemd-run/systemctl are stubbed. Linux only, as
# root (CI runs it under sudo; locally use a throwaway container), and never
# on a host with an installed applier.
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
install -d -m 0755 "$work/sbin" "$work/bin" "$work/src" "$work/keys"
install -m 0755 "$here/../../deploy/nexus-apply-release" "$work/sbin/nexus-apply-release"
applier="$work/sbin/nexus-apply-release"
export NEXUS_PREFIX="$work/opt" NEXUS_CONFIG_DIR="$work/etc" NEXUS_SBIN_DIR="$work/sbin"
staging="$NEXUS_PREFIX/staging"
trust_key="$NEXUS_CONFIG_DIR/release-signing-ed25519-v1.pem"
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

# A release tree <version>/ with a marker naming its flavour, packed like
# release.yml does (single bare-version top-level dir).
make_release() { # <out.tar.gz> <version> <marker>
    local d
    d="$(mktemp -d)"
    mkdir -p "$d/$2/bin" "$d/$2/lib"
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

# Fresh prefix: release 0.1.0 is current and the rollback target; the trust key
# is root-owned 0644 in the config dir.
fixture() {
    rm -rf "$NEXUS_PREFIX" "$NEXUS_CONFIG_DIR" "$effects"
    install -d -m 0755 "$NEXUS_PREFIX" "$NEXUS_PREFIX/releases" "$NEXUS_CONFIG_DIR"
    install -d -m 0750 -o 65534 -g 65534 "$staging"
    mkdir -p "$NEXUS_PREFIX/releases/0.1.0"
    printf 'rollback target\n' > "$NEXUS_PREFIX/releases/0.1.0/marker"
    ln -s "$NEXUS_PREFIX/releases/0.1.0" "$NEXUS_PREFIX/current"
    install -m 0644 "$work/keys/signing.pub.pem" "$trust_key"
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

# --- trust-key prerequisites fail closed, with their own exit code (3) --------
expect_untrusted() { # <case> <version>: rejected, and with the trust exit code
    expect_rejected "$@"
    [[ "$rc" == 3 ]] || fail "$1: exit $rc, want 3 (trust prerequisite)"
}
fixture
rm -f "$trust_key"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
expect_untrusted missing-trust-key 0.2.0

fixture
chmod 0664 "$trust_key"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
expect_untrusted writable-trust-key 0.2.0

fixture
mv "$trust_key" "$work/keys/linked.pem"
ln -s "$work/keys/linked.pem" "$trust_key"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
expect_untrusted symlinked-trust-key 0.2.0

fixture
chown 65534 "$trust_key"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
expect_untrusted foreign-owned-trust-key 0.2.0

fixture
chmod 0775 "$applier"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
expect_untrusted writable-applier 0.2.0
chmod 0755 "$applier"

# The deps wrapper runs as root after verification; it must be trusted too.
fixture
install -m 0775 /dev/null "$work/sbin/nexus-apply-deps"
stage "$src/good.tar.gz" "$src/good.json" "$src/good.sig"
expect_untrusted writable-deps-wrapper 0.2.0
rm -f "$work/sbin/nexus-apply-deps"

# The helper dir is trusted even when the applier runs from elsewhere.
fixture
install -d -m 0755 "$work/alt"
install -m 0755 "$applier" "$work/alt/nexus-apply-release"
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
cp "$applier" "$work/current-applier"
printf '#!/bin/sh\necho pre-epoch applier\n' > "$src/old-applier"

fixture
make_helper_release "$src/old.tar.gz" 0.0.9 "$src/old-applier"
signed_stage "$src/old.tar.gz" 0.0.9
apply 0.0.9 || fail "downgrade: an older signed release must still apply: $(tr '\n' ' ' < "$work/log")"
cmp -s "$applier" "$work/current-applier" || fail "downgrade: installed applier replaced by a pre-epoch one"
[[ ! -e "$work/sbin/nexus-apply-deps" ]] || fail "downgrade: pre-epoch nexus-apply-deps installed"
[[ ! -e "$work/sbin/nexus-diag" ]] || fail "downgrade: pre-epoch nexus-diag installed"
install -m 0755 "$work/current-applier" "$applier"

# A malformed epoch counts as below the floor, never as a pass: `08` is not
# valid bash arithmetic and a 20-digit value overflows.
for bad in 08 99999999999999999999; do
    fixture
    printf '#!/bin/sh\n# nexus-helper-epoch: %s\necho malformed\n' "$bad" > "$src/bad-applier"
    make_helper_release "$src/bad.tar.gz" 0.0.8 "$src/bad-applier"
    signed_stage "$src/bad.tar.gz" 0.0.8
    apply 0.0.8 || fail "epoch $bad: apply failed: $(tr '\n' ' ' < "$work/log")"
    cmp -s "$applier" "$work/current-applier" || fail "epoch $bad: installed applier replaced"
    install -m 0755 "$work/current-applier" "$applier"
    rm -f "$work/sbin/nexus-apply-deps" "$work/sbin/nexus-diag"
done

# Control: a same-epoch applier fix still reaches the box.
fixture
cp "$work/current-applier" "$src/fixed-applier"
echo '# a same-epoch fix' >> "$src/fixed-applier"
make_helper_release "$src/fixed.tar.gz" 0.3.0 "$src/fixed-applier"
signed_stage "$src/fixed.tar.gz" 0.3.0
apply 0.3.0 || fail "same-epoch: apply failed: $(tr '\n' ' ' < "$work/log")"
cmp -s "$applier" "$src/fixed-applier" || fail "same-epoch: applier fix not refreshed"
install -m 0755 "$work/current-applier" "$applier"
rm -f "$work/sbin/nexus-apply-deps" "$work/sbin/nexus-diag"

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
