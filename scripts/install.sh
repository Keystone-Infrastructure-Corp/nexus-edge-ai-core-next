#!/usr/bin/env bash
# scripts/install.sh — bare-metal installer for the Nexus engine.
#
# Two invocation modes:
#
#   1. From inside an extracted release tarball (the usual case
#      driven by scripts/bootstrap.sh):
#
#         cd /opt/nexus/releases/0.2.0
#         sudo ./scripts/install.sh
#
#   2. From a clone of this repo, against a release tarball you
#      downloaded yourself:
#
#         sudo scripts/install.sh \
#             --tarball ~/Downloads/nexus-edge-v0.2.0-linux-x86_64.tar.gz
#
# Either way the script:
#
#   * verifies the tarball's .sha256 sidecar (mode 2 only),
#   * extracts it under /opt/nexus/releases/<version>/ if not already
#     present,
#   * verifies every file's sha256 against MANIFEST.json,
#   * creates the `nexus` system user + /etc/nexus + /var/lib/nexus
#     on first run,
#   * GENERATES /etc/nexus/nexus.toml from the detected hardware via
#     `nexus-probe emit-config` (capability-based: inference EP order,
#     decode mode, threads, workers, preset, bus capacity). Regenerates
#     by default on every re-run, backing up the previous file to
#     nexus.toml.bak.<ts> first; pass --keep-config to preserve a
#     hand-tuned file,
#   * installs the systemd unit,
#   * atomically flips /opt/nexus/current to the new release,
#   * (re)starts nexus-engine.service and waits for /api/v1/health.
#
# Idempotent: the generated config is deterministic from the box's
# hardware, so re-running on unchanged hardware reproduces the same
# nexus.toml (the timestamped header comment aside). Pass
# --force-profile <name> to pin the inference profile, or --keep-config
# to skip regeneration entirely.
#
# This file lives inside the tarball at scripts/install.sh and is
# also tracked in the repo at scripts/install.sh — the two are
# identical (release workflow copies the latter into the tarball).

set -euo pipefail

# Resolve our own directory so `source ./lib/install-common.sh` works
# whether the script was invoked from `/opt/nexus/releases/.../` or
# from a checkout.
SCRIPT_DIR="$( cd "$(dirname "${BASH_SOURCE[0]}")" && pwd )"
# shellcheck source=lib/install-common.sh
. "$SCRIPT_DIR/lib/install-common.sh"

# --- Arg parsing --------------------------------------------------------------

FORCE_PROFILE=""
TARBALL=""
VERSION=""
KEEP_CONFIG=0
NO_START=0
ROLLBACK=0
SKIP_SYSTEM_PREP=0
# Per-step prep flags. Default ON so a fresh install is a one-liner;
# operators with hardened base images can opt out individually.
export NEXUS_PREP_DEPS="${NEXUS_PREP_DEPS:-1}"
export NEXUS_PREP_SWAP="${NEXUS_PREP_SWAP:-1}"
export NEXUS_PREP_FIREWALL="${NEXUS_PREP_FIREWALL:-1}"
export NEXUS_PREP_NICS="${NEXUS_PREP_NICS:-1}"
export NEXUS_PREP_AUTO_UPDATES="${NEXUS_PREP_AUTO_UPDATES:-0}"
export NEXUS_INSTALL_DRIVERS="${NEXUS_INSTALL_DRIVERS:-1}"

# Path to a file containing the initial admin password (one line,
# 0600 recommended). When set, install.sh hands the file to
# `nexus-engine set-admin-password` before starting the service,
# skipping the UI's first-run-setup step. Removed after use.
ADMIN_PASSWORD_FILE="${ADMIN_PASSWORD_FILE:-${NEXUS_ADMIN_PASSWORD_FILE:-}}"
# Deprecated alias: the installer is unattended by default now
# (first-run setup happens in the UI). Kept as a no-op so existing
# Ansible playbooks don't break.
UNATTENDED="${UNATTENDED:-${NEXUS_UNATTENDED:-0}}"

usage() {
    cat <<EOF
Usage: $0 [options]

Options:
  --force-profile {intel-igpu|intel-npu|amd-vulkan|amd-rocm|hailo|nvidia|cpu}
                                  Pin the inference profile instead of
                                  auto-detecting. Scales CPU/RAM-derived
                                  knobs to the box but forces the inference
                                  EP order + decode for the named profile.
                                  Omit to let nexus-probe pick from detected
                                  hardware (the normal case).
  --keep-config                   Skip config (re)generation and preserve an
                                  existing /etc/nexus/nexus.toml untouched.
                                  Use on a box whose nexus.toml you have
                                  hand-tuned. By default install.sh
                                  REGENERATES the config from detected
                                  hardware on every run (backing up the old
                                  file to nexus.toml.bak.<ts> first).
  --tarball <path>                Install from a .tar.gz on disk (defaults
                                  to assuming we're already inside an
                                  extracted release).
  --version <vX.Y.Z>              Override the version string (defaults to
                                  the VERSION file inside the release).
  --no-start                      Install everything but don't enable or
                                  start the systemd unit.
  --unattended                    Deprecated no-op. The installer is now
                                  unattended by default — the operator
                                  sets the initial admin password in the
                                  UI on first visit. Pass
                                  --admin-password-file to pre-stage it.
  --admin-password-file <PATH>    Read the initial admin password from
                                  this file (one line, mode 0600
                                  recommended) and apply it before
                                  starting the engine, skipping the UI's
                                  first-run-setup form. install.sh
                                  shreds the file after use.
  --rollback                      Flip /opt/nexus/current to the
                                  previous_good_version recorded in
                                  install-state.json and restart.

Host-preparation flags (all ON by default — opt out per-step):
  --skip-system-prep              Skip ALL host prep (apt installs, swap,
                                  ufw rules). Use when running against
                                  a pre-hardened base image.
  --no-deps                       Skip apt-installing GStreamer runtime +
                                  chrony + ufw + jq.
  --no-swap                       Don't create /swapfile if no swap exists.
  --no-firewall                   Don't add ufw allow rules for 80 + 8089
                                  (only relevant when ufw is already active).
  --no-nics                       Don't bring up wired NICs that no renderer
                                  owns. By default install.sh enables every
                                  such port with DHCP (netplan
                                  60-nexus-<iface>.yaml, optional: true, a
                                  route-metric above the primary) so a
                                  second NIC is addressable and visible in
                                  the console. The port holding the default
                                  route is never touched.
  --enable-auto-updates           Install + enable unattended-upgrades for
                                  security patches (off by default; auto-
                                  reboots are disabled either way).
  --no-drivers                    Skip accelerator driver auto-install.
                                  By default install.sh lspci-probes the
                                  box and installs the matching driver
                                  stack. Recognised hardware:
                                    * Intel UHD / Iris Xe / Arc iGPU
                                    * Intel Arc A-series dGPU
                                    * Intel NPU (Meteor/Arrow/Lunar Lake)
                                    * AMD Radeon iGPU/dGPU (Mesa VA-API)
                                    * Hailo-8 / 8L M.2 (HailoRT .debs;
                                      see --hailo-deb-url below)
                                    * NVIDIA GPU (proprietary driver +
                                      CUDA runtime + CUDA ONNX Runtime)
                                  If the Intel NPU needs an HWE kernel
                                  upgrade, or the NVIDIA driver needs to
                                  displace nouveau, install.sh stages it
                                  and exits asking for a reboot.
  --hailo-deb-url <url>           HailoRT runtime .deb presigned URL
                                  (right-click the developer-zone link).
                                  Skips the interactive paste prompt.
                                  Env: NEXUS_HAILO_DEB_URL.
  --hailo-pcie-deb-url <url>      HailoRT PCIe driver .deb presigned URL.
                                  Env: NEXUS_HAILO_PCIE_DEB_URL.
                                  When neither flag/env is set and stdin
                                  is a TTY install.sh prompts; otherwise
                                  operators stage .debs manually under
                                  \$NEXUS_HAILO_DEB_DIR (default
                                  /opt/nexus/vendor/hailo).

  -h, --help                      This message.

Environment:
  NEXUS_PREFIX     install root (default /opt/nexus)
  NEXUS_CONFIG_DIR config dir    (default /etc/nexus)
  NEXUS_STATE_DIR  state dir     (default /var/lib/nexus)
  NEXUS_PREP_*     per-step prep toggles (same as flags above, env form)
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --force-profile)      FORCE_PROFILE="$2"; shift 2 ;;
        --keep-config)        KEEP_CONFIG=1; shift ;;
        --tarball)            TARBALL="$2"; shift 2 ;;
        # Strip a leading 'v' so the release directory name matches
        # the bare version the OTA path (nexus-apply-release) and
        # the engine's own reported version use. bootstrap.sh forwards
        # its (tag-shaped) --version straight through; the tag itself
        # is only needed for the download URL, which is resolved
        # before install.sh ever runs.
        --version)            VERSION="${2#v}"; shift 2 ;;
        --no-start)           NO_START=1; shift ;;
        --unattended)         UNATTENDED=1; shift ;;
        --admin-password-file) ADMIN_PASSWORD_FILE="$2"; shift 2 ;;
        --rollback)           ROLLBACK=1; shift ;;
        --skip-system-prep)   SKIP_SYSTEM_PREP=1; shift ;;
        --no-deps)            export NEXUS_PREP_DEPS=0; shift ;;
        --no-swap)            export NEXUS_PREP_SWAP=0; shift ;;
        --no-firewall)        export NEXUS_PREP_FIREWALL=0; shift ;;
        --no-nics)            export NEXUS_PREP_NICS=0; shift ;;
        --enable-auto-updates) export NEXUS_PREP_AUTO_UPDATES=1; shift ;;
        --no-drivers)         export NEXUS_INSTALL_DRIVERS=0; shift ;;
        --hailo-deb-url)      export NEXUS_HAILO_DEB_URL="$2"; shift 2 ;;
        --hailo-pcie-deb-url) export NEXUS_HAILO_PCIE_DEB_URL="$2"; shift 2 ;;
        -h|--help)            usage; exit 0 ;;
        *)                    err "unknown option: $1"; usage; exit 2 ;;
    esac
done

# install_drivers() (AMD EP gating) and emit_config() in
# install-common.sh both read these — export so the sourced helpers
# see them regardless of subshell boundaries.
export FORCE_PROFILE KEEP_CONFIG

# Validate --force-profile early with a friendly error rather than
# letting nexus-probe reject it after the long driver install.
if [[ -n "$FORCE_PROFILE" ]]; then
    case "$FORCE_PROFILE" in
        intel-igpu|intel-npu|amd-vulkan|amd-rocm|hailo|nvidia|cpu) ;;
        *) die "unknown --force-profile: $FORCE_PROFILE (expected one of: intel-igpu, intel-npu, amd-vulkan, amd-rocm, hailo, nvidia, cpu)" ;;
    esac
fi

# --- Pre-flight ---------------------------------------------------------------

require_root "$@"
require_linux_x86_64
require_cmd curl tar sha256sum systemctl install useradd python3

distro_id="$(detect_distro_id)"
if [[ "$distro_id" != "ubuntu" && "$distro_id" != "debian" ]]; then
    warn "distro '$distro_id' is not Ubuntu/Debian — proceeding anyway, YMMV"
fi

# --- Rollback path (no extract / no manifest verify needed) -------------------

if (( ROLLBACK )); then
    state_file="$NEXUS_CONFIG_DIR/install-state.json"
    [[ -r "$state_file" ]] || die "no install-state.json — nothing to roll back to"
    previous="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("previous_good_version") or "")' "$state_file")"
    [[ -n "$previous" ]] || die "previous_good_version unset in $state_file — nothing to roll back to"
    [[ -d "$NEXUS_PREFIX/releases/$previous" ]] \
        || die "previous_good release dir missing: $NEXUS_PREFIX/releases/$previous"

    log "rolling back to $previous"
    current="$(swap_current_symlink "$previous")"
    # Swap previous_good <-> current_version in the state file so a
    # second --rollback is reversible.
    write_install_state "$previous" "$current"
    systemctl restart nexus-engine
    wait_for_health 60 || die "engine did not become healthy after rollback"
    log "rollback complete: now running $previous"
    exit 0
fi

# --- Locate or extract the release directory ----------------------------------

# Cases:
#   (a) --tarball given: extract to NEXUS_PREFIX/releases/<VERSION>/
#   (b) --tarball not given but we're inside an extracted release
#       (VERSION file present alongside scripts/): use SCRIPT_DIR/..
#   (c) --tarball not given but we're inside a checkout (no VERSION
#       file): error — operator should download a tarball.

RELEASE_DIR=""

if [[ -n "$TARBALL" ]]; then
    [[ -r "$TARBALL" ]] || die "tarball not readable: $TARBALL"
    sha_file="${TARBALL}.sha256"
    [[ -r "$sha_file" ]] || die "expected sha256 sidecar next to tarball: $sha_file"
    verify_sha256 "$TARBALL" "$sha_file"

    # Pull VERSION out of the tarball without doing a full extract.
    # The file holds the release tag (e.g. v0.1.220); strip a leading
    # 'v' so the release directory name matches the bare version the
    # OTA path and the engine itself use.
    extracted_version="$(tar -xzOf "$TARBALL" --wildcards '*/VERSION' 2>/dev/null | head -n1)"
    [[ -n "$extracted_version" ]] || die "tarball is missing VERSION file"
    VERSION="${VERSION:-${extracted_version#v}}"

    RELEASE_DIR="$NEXUS_PREFIX/releases/$VERSION"
    install -d -o root -g root -m 0755 "$NEXUS_PREFIX/releases"
    log "extracting $TARBALL -> $RELEASE_DIR"
    tmpdir="$(mktemp -d -p "$NEXUS_PREFIX/releases" .extract.XXXXXX)"
    # Strip the top-level dir baked into the tarball so we land
    # directly at $RELEASE_DIR/{bin,lib,share,...}.
    tar -xzf "$TARBALL" -C "$tmpdir" --strip-components=1
    chown -R root:root "$tmpdir"
    # `mktemp -d` creates the dir with mode 0700, and `mv`
    # preserves that mode. Without this chmod the `nexus` system
    # user can't traverse $RELEASE_DIR to reach bin/nexus-engine
    # and systemd reports status=203/EXEC ("Permission denied")
    # on every start. Inner files keep the 0755 the CI staged.
    chmod 0755 "$tmpdir"
    # Never install from a tree already on disk: an OTA applied by an
    # older applier may have put it there unauthenticated, and this run
    # installs the root helpers and the OTA trust key from it (SPEC-111).
    if [[ -e "$RELEASE_DIR" || -L "$RELEASE_DIR" ]]; then
        log "replacing existing $RELEASE_DIR with the tarball's contents"
        replaced="$(mktemp -d -p "$NEXUS_PREFIX/releases" .replaced.XXXXXX)"
        mv -T "$RELEASE_DIR" "$replaced/tree"
        mv -T "$tmpdir" "$RELEASE_DIR"
        rm -rf -- "$replaced"
    else
        mv -T "$tmpdir" "$RELEASE_DIR"
    fi
else
    if [[ -r "$SCRIPT_DIR/../VERSION" ]]; then
        src_dir="$( cd "$SCRIPT_DIR/.." && pwd )"
        # Same tag-vs-bare-version note as the --version flag above:
        # the VERSION file holds the release tag.
        VERSION="${VERSION:-$(cat "$src_dir/VERSION")}"
        VERSION="${VERSION#v}"
        canonical="$NEXUS_PREFIX/releases/$VERSION"

        if [[ "$src_dir" == "$canonical" ]]; then
            # Already in place (re-run from /opt/nexus/releases/<v>/).
            RELEASE_DIR="$src_dir"
            log "installing from extracted release: $RELEASE_DIR (version $VERSION)"
        else
            # Running from a staging dir (e.g. /tmp/nexus-edge-vX.Y.Z/).
            # swap_current_symlink unconditionally points
            # /opt/nexus/current -> releases/<version>, so the release
            # tree MUST live there or the unit fails with 203/EXEC on
            # the first restart. Move (or copy across filesystems) it
            # into place before continuing.
            if [[ -e "$canonical" ]]; then
                die "release dir already exists: $canonical — remove it or pass --tarball to skip in-place install"
            fi
            install -d -o root -g root -m 0755 "$NEXUS_PREFIX/releases"
            log "staging $src_dir -> $canonical"
            if ! mv "$src_dir" "$canonical" 2>/dev/null; then
                # Cross-filesystem (e.g. /tmp on tmpfs, /opt on disk).
                # Fall back to copy + remove so the result still owns
                # the same bytes the operator extracted.
                cp -a "$src_dir" "$canonical"
                rm -rf "$src_dir"
            fi
            chown -R root:root "$canonical"
            chmod 0755 "$canonical"
            RELEASE_DIR="$canonical"
            log "installing from staged release: $RELEASE_DIR (version $VERSION)"
        fi
    else
        die "no --tarball given and no VERSION file alongside scripts/ — \
either run from inside an extracted release or pass --tarball <path>"
    fi
fi

# If the extracted release lives outside $NEXUS_PREFIX/releases/<VERSION>/
# (e.g. operator ran `sudo /tmp/nexus-edge-vX/scripts/install.sh`), stage
# it into the canonical location before continuing. swap_current_symlink
# points /opt/nexus/current at releases/<VERSION> unconditionally, so the
# target must exist under $NEXUS_PREFIX/releases/ or systemd hits 203/EXEC.
canonical_release_dir="$NEXUS_PREFIX/releases/$VERSION"
if [[ "$RELEASE_DIR" != "$canonical_release_dir" ]]; then
    if [[ -d "$canonical_release_dir" ]]; then
        log "canonical release dir already exists: $canonical_release_dir (re-using)"
    else
        install -d -o root -g root -m 0755 "$NEXUS_PREFIX/releases"
        log "staging $RELEASE_DIR -> $canonical_release_dir"
        tmpdir="$(mktemp -d -p "$NEXUS_PREFIX/releases" .stage.XXXXXX)"
        # cp -a preserves permissions/symlinks; trailing /. copies
        # directory contents (not the dir itself) into tmpdir.
        cp -a "$RELEASE_DIR/." "$tmpdir/"
        mv "$tmpdir" "$canonical_release_dir"
        chown -R root:root "$canonical_release_dir"
        chmod 0755 "$canonical_release_dir"
    fi
    RELEASE_DIR="$canonical_release_dir"
fi

[[ -d "$RELEASE_DIR/bin" ]]            || die "release $RELEASE_DIR missing bin/"
[[ -d "$RELEASE_DIR/etc-templates" ]]  || die "release $RELEASE_DIR missing etc-templates/"
[[ -d "$RELEASE_DIR/share" ]]          || die "release $RELEASE_DIR missing share/"

# Single staged nexus-probe binary, shared by install_drivers /
# verify_accelerators (hardware detection via `accel-tags`) and
# emit_config (config generation) so detection lives in exactly one place.
NEXUS_PROBE_BIN="$RELEASE_DIR/bin/nexus-probe"
export NEXUS_PROBE_BIN

# --- Verify every file in the release ----------------------------------------

verify_manifest_files "$RELEASE_DIR"

# --- Verify the operator-key Ed25519 signature -------------------------------
#
# Optional today (loud warning if absent — see verify_signature()
# notes in install-common.sh) so the first-cut release tarball that
# ships before the GH signing secret is onboarded still installs.
# Set NEXUS_REQUIRE_SIGNATURE=1 to flip this to strict.

verify_signature "$RELEASE_DIR"

# --- Host prep (idempotent) ---------------------------------------------------

if (( SKIP_SYSTEM_PREP )); then
    log "--skip-system-prep: leaving apt prereqs / swap / ufw rules alone"
else
    system_prep
fi

# --- Accelerator drivers (idempotent; lspci-probed) ---------------------------
# Runs BEFORE ensure_user so a Lunar Lake box that needs an HWE
# kernel reboot exits cleanly without staging the engine half-way.
# Honours --no-drivers / NEXUS_INSTALL_DRIVERS=0.

install_drivers

# --- User + dirs --------------------------------------------------------------

ensure_user
ensure_dirs
ensure_accelerator_groups

# --- Post-install accelerator verification -----------------------------------
# Re-probes the userspace stack we just installed to confirm the
# OpenVINO plugins will actually find a device. Catches the class
# of bug where a partial install left vainfo happy but intel-opencl-icd
# missing — the engine would then silently fall back to the CPU EP
# and report success. Non-fatal: produces a loud banner with a fix.
verify_accelerators

# --- Generate config from detected hardware -----------------------------------
# Replaces the old tier-template copy. nexus-probe builds a complete,
# capability-derived nexus.toml (ep_priority, decode mode, threads,
# workers, preset, bus capacity) from the box's hardware and writes the
# bare-metal pack_path/ui_root directly. Regenerates by default (with a
# timestamped backup of any existing file); --keep-config opts out.
# install_drivers ran above, so the VA GStreamer stack is present before
# emit-config probes for hardware decode.
emit_config "$RELEASE_DIR" "$FORCE_PROFILE"

# --- systemd unit -------------------------------------------------------------

install_systemd_unit "$RELEASE_DIR"

# --- journald size cap --------------------------------------------------------
# Bound the persistent journal so engine logs can't fill the edge disk.

install_journald_cap "$RELEASE_DIR"

# --- OTA sudoers allowlist ----------------------------------------------------

install_update_sudoers "$RELEASE_DIR"

# --- OTA runtime-dependency wrapper -------------------------------------------
# Root-owned installer (/usr/local/sbin/nexus-apply-deps) that the OTA apply
# path runs to install a new release's declared apt deps (share/apt-
# requirements.txt) without an operator ever touching the box.

install_apply_deps_wrapper "$RELEASE_DIR"

# --- OTA release applier (single privileged entrypoint) -----------------------
# Root-owned applier (/usr/local/sbin/nexus-apply-release) — the ONE command
# the nexus-update sudoers rule grants. Does extract → deps → flip → restart
# (apply), plus rollback (reflip) and post-health prune. Installing it is what
# lets the sudoers grant stay a frozen, argv-independent wildcard.

install_apply_release_wrapper "$RELEASE_DIR"
install_release_trust_key "$RELEASE_DIR"

# --- Remote-support diagnostic wrapper (ADR-066) ------------------------------
# Root-owned wrapper (/usr/local/sbin/nexus-diag) — the ONE command the support
# login may run as root, and only on boxes where remote access is enabled. The
# matching sudoers grant is written by nexus-apply-release during ssh-ca-install
# rather than here, so it reaches already-deployed boxes over the air.

install_diag_wrapper "$RELEASE_DIR"
install_diag_sudoers "$RELEASE_DIR"

# --- Atomic swap --------------------------------------------------------------

previous="$(swap_current_symlink "$VERSION")"
write_install_state "$VERSION" "$previous"

# --- Initial admin password ---------------------------------------------------
# Unattended-by-default. The first time the engine boots against
# an empty DB it logs an info-level pointer at the operator-facing
# first-run setup form (UI route `/login`, API endpoint
# `POST /api/v1/auth/first-run-setup`). The operator visits the UI
# and chooses the initial admin password there.
#
# Power-user escape hatch: `--admin-password-file <PATH>` (or env
# `NEXUS_ADMIN_PASSWORD_FILE`) lets Ansible / packer / CI pre-stage
# the password and skip the UI step. install.sh hands the file to
# the dedicated `nexus-engine set-admin-password` CLI (reads stdin /
# --password-file only, never argv) BEFORE systemd starts; the
# engine then sees `count_users() > 0` and the UI's first-run form
# never appears. install.sh shreds the file after use.
ADMIN_PASSWORD_SET=0
DB_PATH="${NEXUS_STATE_DIR}/nexus.db"
set_admin_password_from_file() {
    local pw_file="$1"
    if [[ ! -r "$pw_file" ]]; then
        die "--admin-password-file: cannot read $pw_file"
    fi
    log "applying initial admin password from $pw_file"
    if sudo -u "$NEXUS_SERVICE_USER" \
        "$RELEASE_DIR/bin/nexus-engine" set-admin-password \
            --config "$NEXUS_CONFIG_DIR/nexus.toml" \
            --password-file "$pw_file"; then
        # Shred the file so the password doesn't linger on disk.
        # Best-effort: any failure here is non-fatal (the operator
        # is responsible for the file they pointed us at).
        if command -v shred >/dev/null 2>&1; then
            shred -u "$pw_file" 2>/dev/null || rm -f "$pw_file"
        else
            rm -f "$pw_file"
        fi
        ADMIN_PASSWORD_SET=1
        return 0
    fi
    return 1
}

if [[ -n "$ADMIN_PASSWORD_FILE" ]]; then
    set_admin_password_from_file "$ADMIN_PASSWORD_FILE" \
        || die "failed to apply admin password from $ADMIN_PASSWORD_FILE"
elif [[ -e "$DB_PATH" ]]; then
    log "existing $DB_PATH detected; preserving any existing admin user(s)"
fi

# --- TLS bootstrap (M-HTTPS Phase 1) -----------------------------------------
#
# If the generated config declares an `https_bind` listener, mint
# a self-signed leaf at the configured cert/key paths when none is
# already present. Idempotent: subsequent installs preserve any
# existing PEM (operator-installed or cloud-issued). Failure is
# loud but non-fatal — the engine starts in plain-HTTP mode if
# the cert is missing, so a bug here can't brick the appliance.
if grep -q '^https_bind' "$NEXUS_CONFIG_DIR/nexus.toml" 2>/dev/null; then
    log "config has [server].https_bind set; ensuring TLS material is present"
    # Run as root: /etc/nexus/tls/ is root:nexus 2750 so the
    # service user can read the PEMs (key is 0640) but not
    # write into the directory. The cert PEM (0644) and key
    # PEM (0640) inherit the nexus group via the setgid bit.
    if ! "$RELEASE_DIR/bin/nexus-engine" tls init \
            --config "$NEXUS_CONFIG_DIR/nexus.toml"; then
        warn "tls init failed; engine will fall back to plain HTTP. Re-run as root: nexus-engine tls init --config $NEXUS_CONFIG_DIR/nexus.toml"
    fi
fi

# --- Re-assert state ownership before service start --------------------------
#
# Belt-and-suspenders for any historical or future root-invoked
# `nexus-engine` subcommand that touches the state dir (`tls init`,
# `enroll`, `set-admin-password` if mis-invoked without sudo -u).
# The serve-path engine auto-provisions `admin-secret` on first boot
# as the `nexus` user, so a fresh box does NOT need this — but boxes
# upgraded from versions <= v0.1.69 may have a root-owned
# `admin-secret` left over from when `auth_bootstrap::apply()` ran
# in the common early CLI path. Without this chown those boxes
# crash-loop on EACCES:
#
#   Error: reading admin secret from /var/lib/nexus/state/admin-secret
#   Caused by: Permission denied (os error 13)
#
# Idempotent on every re-install; the install-common.sh `ensure_dirs`
# helper also runs a recursive chown earlier, but only for files that
# existed at that point.
chown -R "$NEXUS_SERVICE_USER:$NEXUS_SERVICE_GROUP" \
    "$NEXUS_STATE_DIR/state" "$NEXUS_STATE_DIR/clips"

# --- Start the service --------------------------------------------------------

if (( NO_START )); then
    log "--no-start given; leaving systemd unit disabled"
    log "to start later: sudo systemctl enable --now nexus-engine"
    exit 0
fi

if systemctl is-active --quiet nexus-engine; then
    log "restarting nexus-engine.service"
    systemctl restart nexus-engine
else
    log "enabling + starting nexus-engine.service"
    systemctl enable --now nexus-engine
fi

if ! wait_for_health 60; then
    err "engine did not become healthy within 60s"
    err "recent logs:"
    journalctl -u nexus-engine -n 40 --no-pager >&2 || true
    err "to roll back: sudo $0 --rollback"
    exit 1
fi

# --- Runtime EP attachment check ----------------------------------------------
# The engine logs `ep_registered=["openvino(GPU)", ...]` once it has
# successfully attached the OpenVINO EP to a device. On boxes where
# the userspace verification above passed but OpenVINO still falls
# back to CPU at runtime (e.g. ABI mismatch between bundled OV and
# host libze1), this surfaces the problem at install time instead of
# the operator discovering it via `intel_gpu_top` showing 0% busy.
verify_engine_runtime_eps

log ""
log "================================================================"
log "  nexus-engine $VERSION installed and healthy."
log "  UI:    http://$(hostname -f 2>/dev/null || hostname)/"
log "  API:   http://$(hostname -f 2>/dev/null || hostname):8089/api/v1/health"
log ""

# --- First-boot admin credentials --------------------------------------------
# Three cases handled here, in order of preference:
#   1. We applied --admin-password-file earlier. Banner just confirms.
#   2. The engine reports `first_run_pending: true` — the DB has
#      no admin row yet. Banner points the operator at the UI's
#      first-run setup form.
#   3. The DB already had an admin row (re-install over an
#      existing state dir). Banner explains how to recover.
RECOVERY_CMD="sudo -u $NEXUS_SERVICE_USER /opt/nexus/current/bin/nexus-engine \\
      set-admin-password --config $NEXUS_CONFIG_DIR/nexus.toml"
# Ask the engine itself via its public /auth/info endpoint —
# that's the canonical signal the UI uses too. Default to false
# on any parse failure so the banner falls through to the
# "DB already populated" branch (the conservative choice; the
# operator can still set the password via the CLI).
first_run_pending="$(
    curl -fsS http://127.0.0.1:8089/api/v1/auth/info 2>/dev/null \
        | python3 -c 'import json,sys; print(json.load(sys.stdin).get("first_run_pending", False))' \
        2>/dev/null \
        || echo False
)"
if (( ADMIN_PASSWORD_SET )); then
    log "  Admin user: admin"
    log "  Password:   (set during install from --admin-password-file)"
    log ""
    log "  To rotate or recover the admin password later, run:"
    log "    $RECOVERY_CMD"
elif [[ "$first_run_pending" == "True" ]]; then
    HOST="$(hostname -f 2>/dev/null || hostname)"
    log "  ┌─────────────────────────────────────────────────────────────"
    log "  │  FIRST-RUN SETUP REQUIRED                                   "
    log "  │                                                             "
    log "  │  No admin user exists yet. Open the UI and choose the       "
    log "  │  initial admin password:                                    "
    log "  │                                                             "
    log "  │    http://${HOST}/login                                     "
    log "  │                                                             "
    log "  │  WARNING: anyone with network access to this device can     "
    log "  │  claim the admin account until you complete setup. Do it    "
    log "  │  now, or restrict network access first.                     "
    log "  └─────────────────────────────────────────────────────────────"
    log ""
    log "  To pre-stage the password instead (e.g. from Ansible), re-run"
    log "  install.sh with --admin-password-file <path-to-0600-file>."
else
    log "  Admin password unchanged (DB already had an admin user)."
    log "  To rotate or recover the admin password, run:"
    log "    $RECOVERY_CMD"
fi

log ""
log "  Smoke-test:"
log "    sudo -u $NEXUS_SERVICE_USER /opt/nexus/current/bin/nexus-doctor"

# --- Phase 1.15 — clock-sync posture hint ------------------------------------
# `apt install chrony` happened in system_prep but chrony can take 30-90 s
# to lock onto a source on a fresh box. If the operator is going to
# enroll in the next few minutes, the `nexus-engine enroll` precheck
# will refuse on an unsynced clock — show the current state now so
# they aren't surprised at the enroll banner.
log ""
if command -v chronyc >/dev/null 2>&1; then
    leap_line=$(chronyc tracking 2>/dev/null | awk -F': *' '/Leap status/ {print $2}')
    if [[ "$leap_line" == "Normal" ]]; then
        log "  Clock sync: chronyc tracking → Leap status: Normal ✓"
    else
        warn "  Clock sync: chronyc tracking → Leap status: ${leap_line:-unknown}"
        warn "  'nexus-engine enroll' WILL REFUSE to enroll until the clock"
        warn "  is synchronized. Wait 60-90s and rerun 'chronyc tracking', or"
        warn "  override with NEXUS_TIME_SYNC_OVERRIDE=allow_unsynced (offline"
        warn "  labs / GPS / PTP only — cloud will reject ±30 s skew RPCs)."
    fi
else
    warn "  Clock sync: chronyc not on PATH (chrony install failed?)"
fi

# --- Phase 6.14b — filesystem posture hint (secrets at rest) -----------------
# Mount-option hardening (`nodev,nosuid`) is defence-in-depth on top
# of the mode-locked secret directories (`/etc/nexus/tls` is
# `2750 root:nexus`, `/var/lib/nexus` is `0750 nexus:nexus`). Ubuntu
# Server's stock single-root-mount layout has neither flag on `/`,
# and that's not actually broken — surface the gap so an operator
# who *can* carve a hardened mount knows the contract.
log ""
posture_warn=0
for secret_path in "$NEXUS_CONFIG_DIR/tls" "$NEXUS_STATE_DIR"; do
    if ! findmnt --noheadings --target "$secret_path" --output OPTIONS >/dev/null 2>&1; then
        continue
    fi
    opts=$(findmnt --noheadings --target "$secret_path" --output OPTIONS 2>/dev/null | head -1)
    missing=""
    [[ "$opts" == *nodev* ]]  || missing+=" nodev"
    [[ "$opts" == *nosuid* ]] || missing+=" nosuid"
    if [[ -z "$missing" ]]; then
        log "  Secret-dir posture: $secret_path on a mount with nodev,nosuid ✓"
    else
        warn "  Secret-dir posture: $secret_path is on a mount missing:$missing"
        posture_warn=1
    fi
done
if (( posture_warn )); then
    warn "  Add nodev,nosuid to the /etc/fstab line covering the secret paths,"
    warn "  then 'sudo mount -o remount <mountpoint>'. Safe to ignore on"
    warn "  single-root-mount appliances where the operator is the only local"
    warn "  user — file modes (0750/2750) already keep the secrets private."
fi
log "================================================================"
