//! Release trees must end root-owned and free of macOS metadata (BUG-338).
//!
//! GNU tar run as root restores the archive's owners, and CI packs as the
//! runner's uid 1001, which on an appliance is `nexus-remote` — the support
//! login that is deliberately not in sudo (ADR-066). It then owned
//! `bin/nexus-engine` and the scripts `refresh_appliers` copies into
//! /usr/local/sbin as root. Nothing on a box reports ownership, so this asserts
//! over the shipped shell instead.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};

fn read(rel: &str) -> String {
    let path: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask/ always has a parent")
        .join(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

/// Code lines (comments dropped) that run `tar` with an extract flag.
fn tar_extracts(src: &str) -> Vec<&str> {
    src.lines()
        .map(str::trim)
        .filter(|l| !l.starts_with('#'))
        .filter(|l| {
            l.split_whitespace()
                .skip_while(|w| *w != "tar")
                .any(|f| f.starts_with('-') && !f.starts_with("--") && f.contains('x'))
        })
        .collect()
}

#[test]
fn applier_extracts_without_archive_owners_and_chowns_every_release() {
    let applier = read("deploy/nexus-apply-release");
    let extracts = tar_extracts(&applier);
    assert!(
        !extracts.is_empty(),
        "expected the applier to extract the staged tarball"
    );
    for line in extracts {
        assert!(
            line.contains("--no-same-owner"),
            "root-run extract keeps the archive's owners: {line}"
        );
    }
    // Releases already on disk (rollback targets) were extracted by older
    // appliers with the CI uid; the next apply must take them back too.
    assert!(
        applier.contains(r#"chown -hR root:root "$releases_dir""#),
        "do_apply must chown the whole releases dir to root"
    );
}

#[test]
fn prune_takes_back_release_trees_without_following_symlinks() {
    let applier = read("deploy/nexus-apply-release");
    let body = applier
        .split("do_prune() {")
        .nth(1)
        .and_then(|rest| rest.split("\n}\n").next())
        .expect("do_prune body");
    // The OTA that first ships the fix is applied by the OLD applier, which
    // never chowns; the post-health prune runs the refreshed one.
    let chown = body
        .lines()
        .map(str::trim)
        .find(|l| !l.starts_with('#') && l.contains(r#"chown -hR root:root "$releases_dir""#))
        .expect("do_prune must chown the releases dir to root, with -h");
    assert!(
        !chown.contains("die"),
        "prune must never fail the caller: {chown}"
    );
}

#[test]
fn release_tarball_is_packed_as_root_and_verified() {
    let wf = read(".github/workflows/release.yml");
    let pack = wf
        .lines()
        .find(|l| l.contains(r#"tar "#) && l.contains(r#""${name}.tar.gz" "$topdir""#))
        .expect("release.yml must pack ${name}.tar.gz from $topdir");
    for flag in ["--owner=0", "--group=0", "--numeric-owner"] {
        assert!(
            pack.contains(flag),
            "release tarball packed without {flag}: {pack}"
        );
    }
    assert!(
        wf.contains("- name: verify tarball owners and metadata"),
        "release.yml must fail the release on a non-root entry or macOS metadata"
    );
}

#[test]
fn tts_payload_drops_macos_metadata() {
    let wf = read(".github/workflows/release.yml");
    let line = wf
        .lines()
        .find(|l| l.contains("models/tts.tar") && l.contains("-xf"))
        .expect("release.yml must extract models/tts.tar");
    for pat in [
        "--exclude='._*'",
        "--exclude='.DS_Store'",
        "--exclude='__MACOSX'",
    ] {
        assert!(
            line.contains(pat),
            "tts.tar extract keeps macOS metadata ({pat}): {line}"
        );
    }
}

/// SPEC-111. The applier refuses every `apply` without its root-owned trust
/// key, so the release must ship it and only the installer may install it.
#[test]
fn release_ships_the_applier_trust_key_and_only_the_installer_installs_it() {
    let key = "release-signing-ed25519-v1.pem";
    let wf = read(".github/workflows/release.yml");
    assert!(
        wf.contains(&format!("cp deploy/{key} \\\n"))
            && wf.contains(&format!("\"$R/etc-templates/{key}\"")),
        "release.yml must ship deploy/{key} under etc-templates/"
    );
    let common = read("scripts/lib/install-common.sh");
    assert!(
        common.contains("install -o root -g root -m 0644 \"$src\" \"$target\"")
            && common.contains(&format!("local target=\"$NEXUS_CONFIG_DIR/{key}\"")),
        "install-common.sh must install the key root-owned into the config dir"
    );
    assert!(
        read("scripts/install.sh").contains("install_release_trust_key \"$RELEASE_DIR\""),
        "install.sh must install the trust key"
    );
    let applier = read("deploy/nexus-apply-release");
    assert!(
        applier.contains(&format!("trust_key=\"$config_dir/{key}\"")),
        "the applier must read the key the installer writes"
    );
    // The applier verifies with the key but never writes it.
    assert!(
        !applier.lines().any(|l| l.contains("$trust_key")
            && (l.contains("install ") || l.contains("cp ") || l.contains("mv "))),
        "the applier must never install or replace its own trust key"
    );
    let apply = applier
        .split("do_apply() {")
        .nth(1)
        .and_then(|rest| rest.split("\n}\n").next())
        .expect("do_apply body");
    let claim = apply
        .find("claim_verified_release")
        .expect("do_apply must authenticate the release");
    let extract = apply
        .find("tar --no-same-owner")
        .expect("do_apply must extract");
    assert!(
        claim < extract,
        "do_apply must authenticate before extracting"
    );
}

/// SPEC-111 review I1. `install.sh --tarball` used to reuse an existing
/// `releases/<version>/`, a tree an earlier unauthenticated OTA may have
/// planted, and install the trust key and root helpers from it. With a tarball
/// the installer must always extract that tarball.
#[test]
fn installer_with_a_tarball_always_extracts_it() {
    let install = read("scripts/install.sh");
    let branch = install
        .split("if [[ -n \"$TARBALL\" ]]; then")
        .nth(1)
        .and_then(|rest| rest.split("\nelse\n").next())
        .expect("install.sh --tarball branch");
    assert!(
        branch.contains("tar -xzf \"$TARBALL\""),
        "the --tarball branch must extract the tarball"
    );
    assert!(
        !branch.contains("re-using, skipping extract"),
        "the --tarball branch must never install from an existing release dir"
    );
}

/// SPEC-111 review C1. The applier refuses a release's helper below its own
/// epoch, so the three root helpers must declare one and move together.
#[test]
fn root_helpers_share_one_security_epoch() {
    let epoch = |rel: &str| {
        read(rel)
            .lines()
            .find_map(|l| l.strip_prefix("# nexus-helper-epoch: "))
            .and_then(|n| n.parse::<u32>().ok())
            .unwrap_or_else(|| panic!("{rel} must declare `# nexus-helper-epoch: N`"))
    };
    let applier = epoch("deploy/nexus-apply-release");
    assert!(applier >= 1, "the SPEC-111 applier is epoch 1 or later");
    for rel in ["deploy/nexus-apply-deps", "deploy/nexus-diag"] {
        assert_eq!(epoch(rel), applier, "{rel} must share the applier's epoch");
    }
}
