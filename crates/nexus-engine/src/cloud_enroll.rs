//! `nexus-engine enroll` — one-shot enrollment flow against
//! cloud-side `enrollment-svc /v1/enroll`.
//!
//! Sequence:
//! 1. Generate a per-core ECDSA P-256 keypair + PKCS#10 CSR locally.
//! 2. Derive a stable hardware fingerprint.
//! 3. POST `EnrollmentRequest { code, csr_pem, fingerprint }` to the
//!    configured `--cloud-host`.
//! 4. Persist the returned bundle (mTLS leaf + CA chain + entitlement
//!    JWT + signing-key forward-compat fields) into the local
//!    `cloud_enrollment` row, replacing any previous enrollment.
//! 5. Print a one-line success banner.
//! 6. Restart `nexus-engine.service` if it is running, so the engine
//!    loads the new enrollment and opens the WSS tunnel (BUG-201).
//!
//! Lives in its own module so the serve path's startup graph stays
//! untouched.

use anyhow::{anyhow, Context, Result};
use nexus_cloud_client::{
    generate_keypair_and_csr, generate_server_keypair_and_csr, prove_key, EnrollmentClient,
    EnrollmentRequest,
};
use nexus_config::Config;
use nexus_store::cloud::CloudEnrollment;
use nexus_store::Store;
use tracing::{info, warn};

use crate::plate_key::PlateKeyStore;
use crate::plate_list_store::PlateListStore;
use crate::time_sync;

/// CLI args for `nexus-engine enroll`.
#[derive(Debug, Clone, clap::Args)]
pub struct EnrollArgs {
    /// Short single-use enrollment code minted from the cloud console
    /// ("Add Core" flow). E.g. `XJ4K-PMQ7-9NAB`.
    #[arg(long)]
    pub code: String,

    /// Cloud-console base URL. Must include scheme.
    /// E.g. `https://cloud.example`.
    #[arg(long)]
    pub cloud_host: String,

    /// Human-friendly label baked into the CSR's CommonName.
    /// Defaults to the local hostname.
    #[arg(long)]
    pub label: Option<String>,

    /// Phase 2 · Step 2.9 / ARCHITECTURE §21.2 — replay the local
    /// motion-clip backlog into the cloud after enrollment. On the
    /// next `nexus-engine serve` boot the engine waits for the WSS
    /// tunnel to come up and then re-sends every clip recorded
    /// since `now - history_days` as a `clip_replicated` envelope
    /// with `attached_history: true`. The cloud renders an
    /// "imported" badge and suppresses notify-svc fan-out for these.
    ///
    /// Default: off. Most M7-migration customers will not want
    /// pre-cloud noise in their fresh console.
    #[arg(long, default_value_t = false)]
    pub keep_history: bool,

    /// Phase 2 · Step 2.9 — how many days of local history to replay
    /// when `--keep-history` is set. Defaults to 30 (the same number
    /// the spec calls out in ARCHITECTURE.md §21.2). Capped at 365
    /// to keep the replay window bounded; values above 365 are
    /// clamped with a warning.
    #[arg(long, default_value_t = 30)]
    pub history_days: u32,
}

/// Run the enrollment subcommand. Loads the store from `cfg.store`,
/// hits enrollment-svc, persists, exits.
#[expect(
    clippy::print_stderr,
    reason = "`enroll` is a one-shot operator subcommand that runs before telemetry is initialised; the banner must reach the terminal even when telemetry is routed to a file"
)]
pub async fn run_enroll(cfg: &Config, args: &EnrollArgs) -> Result<()> {
    let store = Store::open(&cfg.store).await.context("open local store")?;
    let enrolled = perform_enrollment(
        &store,
        &args.code,
        &args.cloud_host,
        args.label.as_deref(),
        args.keep_history,
        args.history_days,
        None,
        &PlateKeyStore::load(&cfg.runtime.state_dir),
        &PlateListStore::new(&cfg.runtime.state_dir),
    )
    .await?;
    // Banner. Use eprintln so it shows up even if telemetry is
    // routed to a file.
    eprintln!(
        "nexus-engine: enrolled as core_id={} gateway_url={}",
        enrolled.core_id, enrolled.gateway_url,
    );
    // A running engine reads its enrollment once, when the tunnel starts,
    // so it keeps the previous one (or none) until it restarts. Restart it
    // here so a successful `enroll` leaves an engine running the new one.
    restart_engine_if_running(engine_is_running, restart_engine)
}

/// The root-owned applier — the only command the pinned
/// `/etc/sudoers.d/nexus-update` rule grants the `nexus` user.
const APPLY_RELEASE_WRAPPER: &str = "/usr/local/sbin/nexus-apply-release";

/// Applier mode that restarts `nexus-engine.service`.
const ENGINE_RESTART_MODE: &str = "engine-restart";

#[expect(
    clippy::print_stderr,
    reason = "part of the `enroll` operator banner — see `run_enroll`"
)]
fn restart_engine_if_running(
    is_running: impl FnOnce() -> bool,
    restart: impl FnOnce() -> Result<()>,
) -> Result<()> {
    if !is_running() {
        eprintln!(
            "nexus-engine: nexus-engine.service is not active; the engine loads this enrollment when it next starts"
        );
        return Ok(());
    }
    restart().context(
        "enrollment is saved, but the running engine could not be restarted to load it — \
         run `sudo systemctl restart nexus-engine` (do not re-run enroll: the code is spent)",
    )?;
    eprintln!("nexus-engine: restarted nexus-engine.service; the core comes online once its tunnel connects");
    Ok(())
}

fn engine_is_running() -> bool {
    std::process::Command::new("systemctl")
        .args(["is-active", "--quiet", "nexus-engine"])
        .status()
        .is_ok_and(|s| s.success())
}

fn restart_argv() -> [&'static str; 3] {
    ["-n", APPLY_RELEASE_WRAPPER, ENGINE_RESTART_MODE]
}

fn restart_engine() -> Result<()> {
    let status = std::process::Command::new("sudo")
        .args(restart_argv())
        .status()
        .context("spawn sudo")?;
    anyhow::ensure!(
        status.success(),
        "`sudo -n {APPLY_RELEASE_WRAPPER} {ENGINE_RESTART_MODE}` failed ({status})"
    );
    Ok(())
}

/// Engine-side enrollment flow shared between the
/// `nexus-engine enroll` CLI subcommand and the
/// `POST /v1/admin/cloud/enroll` HTTP handler.
///
/// Generates a fresh per-core ECDSA P-256 keypair + CSR, derives a stable
/// hardware fingerprint, POSTs the enrollment request to
/// `<cloud_host>/v1/enroll`, and persists the response into the local
/// `cloud_enrollment` row (replacing any previous enrollment).
///
/// The returned [`CloudEnrollment`] is the persisted row, useful for
/// the HTTP handler that wants to echo `core_id`/`gateway_url`/
/// `enrolled_at` back to the operator without a follow-up SELECT.
///
/// `library` is the running engine's talk-down library, if any: its lock is
/// held around the library reset so an in-flight fleet push cannot undo it.
///
/// `plate_keys` and `plate_lists` are the running engine's plate stores, or ones
/// opened on the same state folder: the previous org's key, lists and spooled
/// sightings are removed.
///
/// # Errors
///
/// * Time-sync gate fails (clock not synced, no `NEXUS_TIME_SYNC_OVERRIDE`).
/// * CSR generation fails.
/// * Cloud-side `/v1/enroll` returns a non-2xx status or a malformed body.
/// * The previous org's plate key, lists or spool cannot be removed.
/// * Persisting the `cloud_enrollment` row fails.
#[allow(clippy::too_many_arguments)]
pub async fn perform_enrollment(
    store: &Store,
    code: &str,
    cloud_host: &str,
    label: Option<&str>,
    keep_history: bool,
    history_days: u32,
    library: Option<&crate::talkdown::library::Library>,
    plate_keys: &PlateKeyStore,
    plate_lists: &PlateListStore,
) -> Result<CloudEnrollment> {
    // Phase 1.15 — refuse to enroll a box whose clock isn't synced.
    // The actor_token verifier has a ±30 s skew window; a freshly
    // imaged appliance with a stale RTC will mint tokens the cloud
    // rejects on every mutating RPC. Surface this NOW while a human
    // is watching the console. `NEXUS_TIME_SYNC_OVERRIDE=allow_unsynced`
    // bypasses for offline-lab / PTP / GPS sources.
    let ts = time_sync::require_synchronized().map_err(|e| anyhow!(e))?;
    info!(
        time_sync_state = %ts.state.as_str(),
        time_skew_ms = ?ts.skew_ms,
        "clock sync verified — proceeding with enrollment"
    );

    let label = label
        .map(str::to_string)
        .unwrap_or_else(|| hostname_or("nexus-edge"));

    // 1. Local keypair + CSR.
    let csr = generate_keypair_and_csr(&label).context("generate CSR")?;
    info!(label = %label, "generated local ECDSA P-256 keypair + CSR");

    // 1b. v0.1.36 (M-HTTPS Phase 3) — second keypair + CSR for the
    //     engine's local HTTPS *server* leaf. The cloud signs both
    //     CSRs in one round-trip (mTLS client + serverAuth server),
    //     so the engine can stand up a browser-trusted HTTPS
    //     listener as soon as the operator imports the cloud's CA
    //     root once. The cloud will return `server_cert_pem = None`
    //     if it can't mint (older cloud, signing failure), and the
    //     engine then falls back to its self-signed leaf in tls.rs.
    let (server_csr, server_dns_sans, server_ip_sans) = build_server_csr(&label)?;
    info!(
        dns_sans = ?server_dns_sans,
        ip_sans = ?server_ip_sans,
        "generated local server CSR for HTTPS listener",
    );

    // 2. Hardware fingerprint. Best-effort; the cloud accepts any
    //    stable opaque string today. Salt with the CSR's public key
    //    SHA-256 so even a perfectly cloned VM ends up with a distinct
    //    fingerprint per enrollment attempt.
    let fingerprint = compute_fingerprint(&csr.csr_pem);
    info!(fingerprint = %fingerprint, "derived hardware fingerprint");

    // 2b. An enrolled box says which core it already is (BUG-424).
    let (previous_cert_pem, previous_key_proof_pem) =
        previous_enrollment(store, code).await.unzip();

    // 3. POST.
    let client = EnrollmentClient::new(cloud_host);
    let req = EnrollmentRequest {
        code: code.to_string(),
        csr_pem: csr.csr_pem.clone(),
        fingerprint,
        server_csr_pem: Some(server_csr.csr_pem.clone()),
        server_dns_sans: server_dns_sans.clone(),
        server_ip_sans: server_ip_sans.iter().map(|ip| ip.to_string()).collect(),
        previous_cert_pem,
        previous_key_proof_pem,
    };
    let resp = client
        .enroll(&req)
        .await
        .context("POST /v1/enroll failed")?;
    info!(
        core_id = %resp.core_id,
        gateway_url = %resp.gateway_url,
        server_cert_minted = resp.server_cert_pem.is_some(),
        "enrollment accepted by cloud",
    );

    // 4. Persist. Phase 2 · Step 2.9 — when `keep_history` is set,
    //    record the replay cutoff alongside the enrollment so the
    //    next `serve` boot's attach-replay task knows to drain the
    //    local backlog through the cloud outbox. The JWT's `iat` is
    //    approximately `now()` (the cloud just minted it), so we
    //    don't bother parsing the JWT — `Utc::now() - history_days`
    //    is within milliseconds of `iat - history_days` and the
    //    cloud-side `ON CONFLICT (core_id, edge_clip_id) DO UPDATE`
    //    upsert tolerates any minor over-replay.
    let attach_replay_after = if keep_history {
        let mut days = history_days;
        if days > 365 {
            tracing::warn!(history_days = days, "history_days capped at 365; clamping");
            days = 365;
        }
        let cutoff = chrono::Utc::now() - chrono::Duration::days(i64::from(days));
        info!(
            history_days = days,
            cutoff = %cutoff.to_rfc3339(),
            "keep_history set: local clip backlog since cutoff will be replayed on next serve"
        );
        Some(cutoff)
    } else {
        None
    };

    let persisted = CloudEnrollment {
        core_id: resp.core_id.clone(),
        gateway_url: resp.gateway_url.clone(),
        cert_pem: resp.cert_pem,
        private_key_pem: csr.private_key_pem,
        ca_chain_pem: resp.ca_chain_pem,
        entitlement_jwt: resp.entitlement_jwt,
        signing_key_pem: resp.entitlement_signing_key_pem,
        signing_kid: resp.entitlement_signing_kid,
        enrolled_at: chrono::Utc::now(),
        attach_replay_after,
        // v0.1.36 — only persist the server keypair when the cloud
        // actually returned a signed leaf. Without that, the engine
        // would have a private key with no matching cert and the
        // tls.rs preference logic would treat it as configured-but-
        // broken.
        server_cert_pem: resp.server_cert_pem.clone(),
        server_private_key_pem: resp
            .server_cert_pem
            .as_ref()
            .map(|_| server_csr.private_key_pem),
        // Remote shell — the cloud's SSH CA public key. Persisted verbatim;
        // validation and installation happen in `crate::ssh_ca` when the
        // appliance actually has `[remote_access] enabled = true`. Storing it
        // unconditionally means flipping the local opt-in later does not
        // require a re-enrollment.
        ssh_ca_public_key: resp.ssh_ca_public_key,
    };
    if persisted.server_cert_pem.is_none() {
        warn!(
            "cloud did not return a server cert; the engine will continue \
             using its self-signed HTTPS leaf (operators will see the usual \
             browser TLS warning until the cloud is upgraded to v0.1.36+)"
        );
    }
    // After the cloud accepted, so a refused code costs nothing; before the row
    // is stored, so a failure leaves the box in the old org, and a tunnel that
    // starts on the row cannot have its new key removed.
    let changing = plate_keys.changing.lock().await;
    let took_keys = plate_keys.takes_keys();
    let stored = async {
        remove_plate_data(store, plate_keys, plate_lists).await?;
        store
            .set_cloud_enrollment(&persisted)
            .await
            .context("persist cloud_enrollment row")
    }
    .await;
    if stored.is_err() && took_keys {
        // Still in the old org: its cloud may send the key and the lists again.
        // Not so a box that had left it, whose tunnel is up until the restart.
        plate_keys.resume_enrolment();
        plate_lists.resume_enrolment();
    }
    drop(changing);
    stored?;
    // A previous org's talk-down library and revision would make every push
    // from this enrolment stale.
    let _sync = match library {
        Some(lib) => Some(lib.lock().await),
        None => None,
    };
    store
        .reset_talkdown_fleet_library()
        .await
        .context("reset the talk-down fleet library")?;
    Ok(persisted)
}

/// Removes the org's plate key and spooled sightings (SPEC-253), its plate
/// lists and the record of suppressed alerts (SPEC-255). The key goes first: a
/// sighting the plate worker still writes meanwhile is then cleared with the
/// rest, or refused by the worker. The uplink clears what the frame loop still
/// records of suppressed alerts, and what could not be cleared here.
///
/// Every step runs, also after one failed; the first error is returned.
pub async fn remove_plate_data(
    store: &Store,
    plate_keys: &PlateKeyStore,
    plate_lists: &PlateListStore,
) -> Result<()> {
    let key = plate_keys.remove().context("remove the plate key");
    let removals = plate_keys.removals();
    let lists = plate_lists.remove().context("remove the plate list");
    let spool = store
        .plate_spool_clear()
        .await
        .context("clear the plate spool");
    let suppressions = store
        .clear_plate_suppressions()
        .await
        .context("clear the suppressed plate alerts");
    let cleared = spool.and(suppressions);
    if cleared.is_ok() {
        plate_keys.spool_cleared(removals);
    }
    key.and(lists).and(cleared.map(drop))
}

/// The certificate of this box's current enrollment, with proof that the box
/// holds its key. The fingerprint is new at every enrollment, so without this
/// the cloud takes an enrolled box for new hardware and adds a second core.
///
/// `None` when the box is not enrolled. A failure is also `None`: enrolling as
/// new hardware beats refusing to enroll.
async fn previous_enrollment(store: &Store, code: &str) -> Option<(String, String)> {
    let previous = store
        .get_cloud_enrollment()
        .await
        .inspect_err(|e| warn!(error = %e, "cannot read the previous enrollment"))
        .ok()??;
    let proof = prove_key(&previous.private_key_pem, code)
        .inspect_err(|e| warn!(error = %e, "cannot prove the previous enrollment"))
        .ok()?;
    Some((previous.cert_pem, proof))
}

fn hostname_or(default: &str) -> String {
    hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .unwrap_or_else(|| default.to_string())
}

/// v0.1.36 (M-HTTPS Phase 3) — build the local server CSR + collect
/// the SAN list the cloud needs to re-assert on the leaf. Shares the
/// SAN derivation with [`crate::tls::derive_local_sans`] so the
/// cloud-issued cert advertises exactly the same names the self-
/// signed bootstrap leaf did.
fn build_server_csr(
    label: &str,
) -> Result<(
    nexus_cloud_client::CsrBundle,
    Vec<String>,
    Vec<std::net::IpAddr>,
)> {
    let (dns_sans, ip_sans) = crate::tls::derive_local_sans();
    let bundle = generate_server_keypair_and_csr(label, &dns_sans, &ip_sans)
        .context("generate server CSR")?;
    Ok((bundle, dns_sans, ip_sans))
}

fn compute_fingerprint(csr_pem: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(csr_pem.as_bytes());
    if let Some(hn) = hostname::get().ok().and_then(|h| h.into_string().ok()) {
        h.update(hn.as_bytes());
    }
    let digest = h.finalize();
    format!("sha256:{}", hex_lower(&digest))
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[cfg(test)]
mod restart_tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn a_running_engine_is_restarted() {
        let restarted = Cell::new(false);
        restart_engine_if_running(
            || true,
            || {
                restarted.set(true);
                Ok(())
            },
        )
        .expect("restart succeeded");
        assert!(
            restarted.get(),
            "a running engine keeps its old enrollment until restarted"
        );
    }

    #[test]
    fn a_stopped_engine_is_left_alone() {
        restart_engine_if_running(|| false, || panic!("must not restart a stopped engine"))
            .expect("nothing to do");
    }

    #[test]
    fn a_failed_restart_fails_the_command_and_names_the_manual_fix() {
        let err =
            restart_engine_if_running(|| true, || Err(anyhow!("sudo: a password is required")))
                .expect_err("the core would stay offline, so enroll must not exit 0");
        let msg = format!("{err:#}");
        assert!(msg.contains("sudo systemctl restart nexus-engine"), "{msg}");
        assert!(msg.contains("do not re-run enroll"), "{msg}");
    }

    /// `sudo -n <wrapper> <mode>` is what the frozen `nexus-update` grant
    /// (`nexus-apply-release *`) matches; `-n` fails fast instead of
    /// prompting for a password the `nexus` user does not have.
    #[test]
    fn restart_argv_is_pinned_to_the_granted_wrapper() {
        assert_eq!(
            restart_argv(),
            [
                "-n",
                "/usr/local/sbin/nexus-apply-release",
                "engine-restart"
            ]
        );
    }

    /// The mode `enroll` invokes must be one the root-owned applier
    /// dispatches, and that mode must restart the engine.
    #[test]
    fn the_applier_dispatches_the_engine_restart_mode() {
        let applier = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/nexus-apply-release"
        ));
        assert!(
            applier.contains(&format!(
                "    {ENGINE_RESTART_MODE})      do_engine_restart ;;"
            )),
            "deploy/nexus-apply-release does not dispatch `{ENGINE_RESTART_MODE}`"
        );
        let body = applier
            .split("do_engine_restart() {")
            .nth(1)
            .and_then(|rest| rest.split("\n}").next())
            .expect("deploy/nexus-apply-release defines do_engine_restart");
        assert!(
            body.contains("systemctl restart nexus-engine"),
            "do_engine_restart does not restart nexus-engine: {body}"
        );
    }
}

#[cfg(test)]
pub(crate) mod previous_enrollment_tests {
    use super::*;
    use crate::plate_uplink::tests::{suppress, suppressed};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    async fn open_store(dir: &std::path::Path) -> Store {
        Store::open(&nexus_config::StoreConfig {
            url: format!("sqlite://{}/store.db?mode=rwc", dir.display()),
            ..Default::default()
        })
        .await
        .unwrap()
    }

    /// A cloud that answers every enrollment with `status`, and with a
    /// complete bundle.
    pub(crate) async fn cloud(status: u16) -> MockServer {
        std::env::set_var("NEXUS_TIME_SYNC_OVERRIDE", "allow_unsynced");
        let cloud = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/enroll"))
            .respond_with(
                ResponseTemplate::new(status).set_body_json(serde_json::json!({
                    "cert_pem": "issued-leaf",
                    "ca_chain_pem": "ca",
                    "entitlement_jwt": "jwt",
                    "gateway_url": "wss://gateway.test/v1/tunnel",
                    "core_id": "core-1",
                })),
            )
            .mount(&cloud)
            .await;
        cloud
    }

    /// Installs a plate key, spools one sighting (SPEC-253) and records one
    /// suppressed alert (SPEC-255).
    async fn hold_plate_data(store: &Store, keys: &PlateKeyStore) {
        use crate::plate_key::tests::{hmac, seal_public, update};
        // As the tunnel does when it starts on the stored enrollment.
        keys.begin_enrolment(chrono::Utc::now());
        keys.install(&update(1, &hmac(1), &seal_public(1))).unwrap();
        store
            .plate_spool_upsert(&crate::plate_uplink::tests::item("s-1", 1))
            .await
            .unwrap();
        suppress(store, "e-1").await;
    }

    /// SPEC-253: a box that enrolls again may belong to another org. A refused
    /// attempt leaves the box in the old one, so it costs neither.
    #[tokio::test]
    async fn only_an_accepted_re_enrollment_removes_the_plate_key_and_the_spool() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = open_store(tmp.path()).await;
        let keys = PlateKeyStore::load(tmp.path());
        let lists = PlateListStore::new(tmp.path());
        let enroll = |host: String| {
            let (store, keys, lists) = (&store, &keys, &lists);
            async move {
                perform_enrollment(
                    store,
                    "CODE",
                    &host,
                    Some("box"),
                    false,
                    30,
                    None,
                    keys,
                    lists,
                )
                .await
            }
        };
        let accepting = cloud(200).await;
        enroll(accepting.uri()).await.unwrap();
        hold_plate_data(&store, &keys).await;

        let refusing = cloud(403).await;
        enroll(refusing.uri()).await.unwrap_err();
        assert_eq!(keys.version(), 1);
        assert_eq!(store.plate_spool_oldest(10).await.unwrap().len(), 1);
        assert_eq!(suppressed(&store).await, ["e-1"]);

        enroll(accepting.uri()).await.unwrap();
        assert!(keys.current().is_none());
        assert!(!tmp.path().join("plate-key.json").exists());
        assert_eq!(store.plate_spool_oldest(10).await.unwrap(), Vec::new());
        assert_eq!(suppressed(&store).await, [""; 0]);
    }

    /// SPEC-253: no new enrollment is stored beside a key file that is still
    /// there.
    #[tokio::test]
    async fn a_plate_key_that_cannot_be_removed_fails_the_enrollment() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = open_store(tmp.path()).await;
        // A folder in the file's place cannot be deleted as a file.
        std::fs::create_dir(tmp.path().join("plate-key.json")).unwrap();
        let keys = PlateKeyStore::load(tmp.path());
        let lists = PlateListStore::new(tmp.path());
        let cloud = cloud(200).await;
        let host = cloud.uri();
        let enroll = || {
            perform_enrollment(
                &store,
                "CODE",
                &host,
                Some("box"),
                false,
                30,
                None,
                &keys,
                &lists,
            )
        };
        let err = enroll().await.unwrap_err();
        assert!(format!("{err:#}").contains("plate key"), "{err:#}");
        assert!(store.get_cloud_enrollment().await.unwrap().is_none());
        // Still in the old org, whose cloud may send the key again.
        assert!(keys.takes_keys());
        // A box that had left it, its tunnel still up, stays out.
        keys.remove().unwrap_err();
        enroll().await.unwrap_err();
        assert!(!keys.takes_keys());
    }

    /// SPEC-255: every removal runs though an earlier one fails, and the first
    /// error is the one returned.
    #[tokio::test]
    async fn one_failed_removal_does_not_stop_the_others() {
        use crate::plate_list_store::tests::{enrolled, list, put_file};
        for blocked in ["plate-key.json", "plate-list.json"] {
            let tmp = tempfile::TempDir::new().unwrap();
            let store = open_store(tmp.path()).await;
            let keys = PlateKeyStore::load(tmp.path());
            let lists = PlateListStore::new(tmp.path());
            hold_plate_data(&store, &keys).await;
            put_file(tmp.path(), enrolled(1), &list(3, 1));
            lists.begin_enrolment(enrolled(1));
            assert_eq!(lists.version(), 3);
            std::fs::remove_file(tmp.path().join(blocked)).unwrap();
            // A folder in the file's place cannot be deleted as a file.
            std::fs::create_dir(tmp.path().join(blocked)).unwrap();

            let err = remove_plate_data(&store, &keys, &lists).await.unwrap_err();
            let what = blocked.trim_end_matches(".json").replace('-', " ");
            assert!(format!("{err:#}").contains(&what), "{err:#}");
            assert!(keys.current().is_none() && lists.current().is_none());
            for file in ["plate-key.json", "plate-list.json"] {
                assert_eq!(tmp.path().join(file).exists(), file == blocked);
            }
            assert_eq!(store.plate_spool_oldest(10).await.unwrap(), Vec::new());
            assert_eq!(suppressed(&store).await, [""; 0]);
        }
    }

    /// SPEC-255: a table that could not be cleared does not keep the other
    /// one's rows, and no key is taken before both are clear.
    #[tokio::test]
    async fn a_failed_clear_does_not_stop_the_other_and_no_key_is_taken() {
        use crate::plate_uplink::tests::{BREAK_DELETES, BREAK_SUPPRESSION_DELETES};
        for (broken, what, spooled, suppressions) in [
            (BREAK_DELETES, "plate spool", 1, 0),
            (BREAK_SUPPRESSION_DELETES, "suppressed plate alerts", 0, 1),
        ] {
            let tmp = tempfile::TempDir::new().unwrap();
            let store = open_store(tmp.path()).await;
            let keys = PlateKeyStore::load(tmp.path());
            let lists = PlateListStore::new(tmp.path());
            hold_plate_data(&store, &keys).await;
            sqlx::query(broken).execute(store.pool()).await.unwrap();

            let err = remove_plate_data(&store, &keys, &lists).await.unwrap_err();
            assert!(format!("{err:#}").contains(what), "{err:#}");
            assert_eq!(
                store.plate_spool_oldest(10).await.unwrap().len(),
                spooled,
                "{what}"
            );
            assert_eq!(suppressed(&store).await.len(), suppressions, "{what}");
            assert!(!keys.spool_is_clean(), "{what}");
        }
    }

    /// SPEC-255: what a crash at any point of a re-enrolment leaves on disk is
    /// the old org's list under the old row, or no list under the new one.
    #[tokio::test]
    async fn a_re_enrolment_cut_short_never_puts_the_old_list_in_the_new_org() {
        use crate::plate_list_store::tests::{enrolled, list, put_file};
        let tmp = tempfile::TempDir::new().unwrap();
        let store = open_store(tmp.path()).await;
        let (old, new) = (enrolled(1), enrolled(2));
        let restart = |enrolled_at| {
            let lists = PlateListStore::new(tmp.path());
            lists.begin_enrolment(enrolled_at);
            lists.version()
        };
        put_file(tmp.path(), enrolled(1), &list(3, 1));
        let keys = PlateKeyStore::load(tmp.path());
        keys.remove().unwrap();
        assert_eq!(restart(old), 3);
        let lists = PlateListStore::new(tmp.path());
        remove_plate_data(&store, &keys, &lists).await.unwrap();
        assert_eq!(restart(old), 0);
        // The running engine's tunnel, still on the old enrolment, wrote it
        // after the `enroll` command's removal.
        put_file(tmp.path(), enrolled(1), &list(3, 1));
        assert_eq!(restart(new), 0);
        assert!(!tmp.path().join("plate-list.json").exists());
    }

    /// SPEC-253: an enrolment waits for another change to be done with the key
    /// store, and one that then fails does not undo that change.
    #[tokio::test]
    async fn enrolment_changes_take_turns() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = open_store(tmp.path()).await;
        let keys = PlateKeyStore::load(tmp.path());
        let lists = PlateListStore::new(tmp.path());
        // A folder in the key file's place cannot be deleted as a file.
        std::fs::create_dir(tmp.path().join("plate-key.json")).unwrap();
        let cloud = cloud(200).await;
        let host = cloud.uri();
        let mut enrol = std::pin::pin!(perform_enrollment(
            &store,
            "CODE",
            &host,
            Some("box"),
            false,
            30,
            None,
            &keys,
            &lists
        ));
        let other = keys.changing.lock().await;
        let wait = std::time::Duration::from_millis(500);
        assert!(tokio::time::timeout(wait, &mut enrol).await.is_err());
        assert!(keys.takes_keys());
        keys.remove().unwrap_err();
        drop(other);
        enrol.await.unwrap_err();
        assert!(!keys.takes_keys());
    }

    /// BUG-424: the first enrollment has nothing to prove. The second, on the
    /// same box, sends the first one's certificate and a proof made with a key
    /// other than the new one, and a key it cannot read does not stop it.
    #[tokio::test]
    async fn an_enrolled_box_proves_which_core_it_is() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = open_store(tmp.path()).await;
        let cloud = cloud(200).await;
        let keys = PlateKeyStore::load(tmp.path());
        let lists = PlateListStore::new(tmp.path());

        let host = cloud.uri();
        let enroll = |code: &'static str| {
            perform_enrollment(
                &store,
                code,
                &host,
                Some("box"),
                false,
                30,
                None,
                &keys,
                &lists,
            )
        };
        let first = enroll("CODE-1").await.unwrap();
        let second = enroll("CODE-2").await.unwrap();
        assert_ne!(first.private_key_pem, second.private_key_pem);
        store
            .set_cloud_enrollment(&CloudEnrollment {
                private_key_pem: "not a key".into(),
                ..second
            })
            .await
            .unwrap();
        enroll("CODE-3").await.expect("still enrolls");

        let sent: Vec<EnrollmentRequest> = cloud
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| r.body_json().unwrap())
            .collect();
        assert_eq!(sent[0].previous_cert_pem, None);
        assert_eq!(sent[0].previous_key_proof_pem, None);
        assert_eq!(sent[1].previous_cert_pem.as_deref(), Some("issued-leaf"));
        let proof = sent[1].previous_key_proof_pem.as_deref().unwrap();
        assert!(proof.contains("BEGIN CERTIFICATE REQUEST"), "{proof}");
        assert_eq!(sent[2].previous_cert_pem, None);
        assert_eq!(sent[2].previous_key_proof_pem, None);
    }
}
