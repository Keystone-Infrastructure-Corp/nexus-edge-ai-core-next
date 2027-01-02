//! The org's plate key on the box (SPEC-253): one 0600 file in the state
//! folder, never the database, a config file, a log line or the bundle.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use nexus_alpr::PlateKey;
use nexus_cloud_protocol::v1::PlateKeyUpdatePayload;
use parking_lot::Mutex;
use tracing::warn;

/// Why an install was refused. Carries no key material.
#[derive(Debug, thiserror::Error)]
pub enum PlateKeyError {
    #[error("key version must be 1 or more and fit u32")]
    Version,
    #[error("hmac key is not 32 bytes of standard base64")]
    HmacKey,
    #[error("seal public key is not 65 bytes of uncompressed SEC1 in standard base64")]
    SealKey,
    #[error("key file write failed: {0}")]
    Io(std::io::ErrorKind),
    #[error("the enrolment this tunnel runs on has ended")]
    EnrolmentEnded,
    #[error("the plate spool may still hold a previous org's sightings")]
    SpoolNotCleared,
}

const FILE: &str = "plate-key.json";
/// Never read as the key; removed before each install so a crashed one
/// cannot block the next.
const TMP: &str = "plate-key.json.tmp";

/// The file's content. Base64 as the cloud sent it.
#[derive(serde::Serialize, serde::Deserialize)]
struct KeyFile<'a> {
    version: u32,
    hmac_key_b64: &'a str,
    seal_public_key_b64: &'a str,
    /// The enrolment the key came under; see [`Held::enrolment`].
    enrolled_at_ms: Option<i64>,
}

struct Held {
    key: Option<Arc<PlateKey>>,
    /// When the enrolment the store is on was stored. New at each enrolment,
    /// also where the core's id stays the same.
    enrolment: Option<i64>,
    /// The [`PlateKeyStore::removals`] at which the plate spool and the record
    /// of suppressed alerts were last free of a previous org's rows. A key is
    /// taken only while that is now, so a key file at start also says that both
    /// are this org's.
    spool_clean_at: u64,
}

/// Shared (`Arc<PlateKeyStore>`): the tunnel installs, the plate worker and
/// the un-enrolment paths read and remove.
pub struct PlateKeyStore {
    dir: PathBuf,
    /// Held across a whole install so two installs never share the temp file.
    held: Mutex<Held>,
    /// The version of `held.key`, 0 for none. Changed under `held`, and read
    /// without it: a frame loop must not wait for an install's disk.
    version: AtomicU32,
    removals: AtomicU64,
    /// Set by [`Self::remove`]: the tunnel still runs on the ended enrolment,
    /// whose cloud would send the removed key again. Changed under `held`.
    ended: AtomicBool,
    /// Held by a call that changes the enrolment from its first look at
    /// [`Self::takes_keys`] until it is done or has put that back, so that one
    /// that fails cannot undo what another did; and while the tunnel reads the
    /// enrolment and begins it. A call dropped midway puts nothing back: no key
    /// is taken until the next start.
    pub changing: tokio::sync::Mutex<()>,
}

impl PlateKeyStore {
    /// Never fails: no readable, well-formed file means no key.
    pub fn load(state_dir: &Path) -> Self {
        let path = state_dir.join(FILE);
        let key = match std::fs::read(&path) {
            Ok(bytes) => {
                let key = serde_json::from_slice::<KeyFile>(&bytes)
                    .ok()
                    .and_then(|f| {
                        let key =
                            decode(f.version.into(), f.hmac_key_b64, f.seal_public_key_b64).ok()?;
                        Some((key, f.enrolled_at_ms))
                    });
                if key.is_none() {
                    // Never the parse error: it can quote the content.
                    warn!(file = %path.display(), "plate key file is malformed; holding no plate key");
                }
                key
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => {
                warn!(file = %path.display(), error = %e.kind(), "plate key file is unreadable; holding no plate key");
                None
            }
        };
        let (key, enrolment) = key.unzip();
        let version = key.as_ref().map_or(0, |k: &PlateKey| k.version);
        Self {
            dir: state_dir.to_path_buf(),
            held: Mutex::new(Held {
                key: key.map(Arc::new),
                enrolment: enrolment.flatten(),
                spool_clean_at: 0,
            }),
            version: AtomicU32::new(version),
            removals: AtomicU64::new(0),
            ended: AtomicBool::new(false),
            changing: tokio::sync::Mutex::default(),
        }
    }

    pub fn current(&self) -> Option<Arc<PlateKey>> {
        self.held.lock().key.clone()
    }

    /// [`Self::current`] with the enrolment it came under.
    pub fn current_of(&self) -> Option<(Arc<PlateKey>, Option<i64>)> {
        let held = self.held.lock();
        Some((held.key.clone()?, held.enrolment))
    }

    /// When the enrolment that keys are taken under was stored; `None` once it
    /// has ended.
    pub fn enrolment(&self) -> Option<i64> {
        let held = self.held.lock();
        held.enrolment.filter(|_| self.takes_keys())
    }

    /// 0 for no key.
    pub fn version(&self) -> u32 {
        self.version.load(Ordering::SeqCst)
    }

    /// How often [`Self::remove`] or [`Self::taint_spool`] ran. Two orgs' keys
    /// can share a version, so this, not the version, tells a sighting of a
    /// removed key. Read it before [`Self::current`].
    pub fn removals(&self) -> u64 {
        self.removals.load(Ordering::SeqCst)
    }

    /// The plate spool may hold a previous org's rows: no key is taken until
    /// [`Self::spool_cleared`].
    pub fn taint_spool(&self) {
        let _held = self.held.lock();
        self.removals.fetch_add(1, Ordering::SeqCst);
    }

    pub fn spool_is_clean(&self) -> bool {
        self.held.lock().spool_clean_at == self.removals()
    }

    /// The spool and the suppressed alerts were cleared after `removals` was
    /// read.
    pub fn spool_cleared(&self, removals: u64) {
        self.held.lock().spool_clean_at = removals;
    }

    /// The engine or its tunnel starts on the enrolment stored at
    /// `enrolled_at`: its org's key is welcome again. A key that came under
    /// another one goes. `nexus-engine enroll` removes the key from its own
    /// process, and the engine it then restarts could still have written the
    /// old one.
    pub fn begin_enrolment(&self, enrolled_at: DateTime<Utc>) {
        let mut held = self.held.lock();
        let enrolment = Some(enrolled_at.timestamp_millis());
        if held.key.is_some() && held.enrolment != enrolment {
            if let Err(e) = self.remove_held(&mut held) {
                warn!(error = %e.kind(), "plate key file of a replaced enrolment not deleted");
            }
        }
        held.enrolment = enrolment;
        self.ended.store(false, Ordering::SeqCst);
    }

    /// After a removal whose enrolment change failed: the box is still in the
    /// old org, whose cloud may send the key again.
    pub fn resume_enrolment(&self) {
        let _held = self.held.lock();
        self.ended.store(false, Ordering::SeqCst);
    }

    /// Whether the tunnel's cloud is still the one whose key belongs here.
    pub fn takes_keys(&self) -> bool {
        !self.ended.load(Ordering::SeqCst)
    }

    /// Validates, writes the file (0600 from creation), then swaps the key
    /// in memory. A refused or failed install keeps the old key.
    pub fn install(&self, update: &PlateKeyUpdatePayload) -> Result<(), PlateKeyError> {
        let key = decode(
            update.key_version,
            &update.hmac_key_b64,
            &update.seal_public_key_b64,
        )?;
        let mut held = self.held.lock();
        if !self.takes_keys() {
            return Err(PlateKeyError::EnrolmentEnded);
        }
        if held.spool_clean_at != self.removals() {
            return Err(PlateKeyError::SpoolNotCleared);
        }
        let tmp = self.dir.join(TMP);
        let io = |e: std::io::Error| PlateKeyError::Io(e.kind());
        match std::fs::remove_file(&tmp) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(io(e)),
            _ => {}
        }
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(&tmp).map_err(io)?;
        let content = KeyFile {
            version: key.version,
            hmac_key_b64: &update.hmac_key_b64,
            seal_public_key_b64: &update.seal_public_key_b64,
            enrolled_at_ms: held.enrolment,
        };
        serde_json::to_writer(&mut file, &content).map_err(|e| {
            PlateKeyError::Io(e.io_error_kind().unwrap_or(std::io::ErrorKind::Other))
        })?;
        file.sync_all().map_err(io)?;
        drop(file);
        std::fs::rename(&tmp, self.dir.join(FILE)).map_err(io)?;
        self.version.store(key.version, Ordering::SeqCst);
        held.key = Some(Arc::new(key));
        Ok(())
    }

    /// Forgets the key and deletes the file, a crashed install's temporary
    /// one too; no file is not an error. No key is taken again before
    /// [`Self::begin_enrolment`].
    pub fn remove(&self) -> std::io::Result<()> {
        self.remove_held(&mut self.held.lock())
    }

    fn remove_held(&self, held: &mut Held) -> std::io::Result<()> {
        held.key = None;
        self.version.store(0, Ordering::SeqCst);
        self.removals.fetch_add(1, Ordering::SeqCst);
        self.ended.store(true, Ordering::SeqCst);
        for name in [FILE, TMP] {
            match std::fs::remove_file(self.dir.join(name)) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        Ok(())
    }
}

fn decode(version: u64, hmac_b64: &str, seal_public_b64: &str) -> Result<PlateKey, PlateKeyError> {
    use base64::Engine;
    let b64 = base64::engine::general_purpose::STANDARD;
    let version = u32::try_from(version)
        .ok()
        .filter(|v| *v >= 1)
        .ok_or(PlateKeyError::Version)?;
    let seal_public: [u8; 65] = b64
        .decode(seal_public_b64)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .filter(|bytes: &[u8; 65]| bytes[0] == 0x04)
        .ok_or(PlateKeyError::SealKey)?;
    let mut key =
        PlateKey::new(version, [0; 32], seal_public).map_err(|_| PlateKeyError::SealKey)?;
    // Decoded straight into the zeroizing buffer, so no other copy exists.
    match b64.decode_slice(hmac_b64, &mut key.hmac[..]) {
        Ok(32) => Ok(key),
        _ => Err(PlateKeyError::HmacKey),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use base64::Engine;

    const P256_G: &str = "046b17d1f2e12c4247f8bce6e563a440f277037d812deb33a0f4a13945d898c2964fe342e2fe1a7f9b8ee7eb4a7c0f9e162bce33576b315ececbb6406837bf51f5";
    const VECTORS_RECIPIENT: &str = "040217e617f0b6443928278f96999e69a23a4f2c152bdf6d6cdf66e5b80282d4ed194a7debcb97712d2dda3ca85aa8765a56f45fc758599652f2897c65306e5794";

    fn b64(bytes: &[u8]) -> String {
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    pub(crate) fn hmac(seed: u8) -> Vec<u8> {
        (0..32).map(|i| i + seed).collect()
    }

    /// A valid P-256 point: the base point G for an even seed, the golden
    /// vectors' recipient key for an odd one.
    pub(crate) fn seal_public(seed: u8) -> Vec<u8> {
        hex::decode(if seed.is_multiple_of(2) {
            P256_G
        } else {
            VECTORS_RECIPIENT
        })
        .unwrap()
    }

    pub(crate) fn update(version: u64, hmac: &[u8], seal_public: &[u8]) -> PlateKeyUpdatePayload {
        PlateKeyUpdatePayload {
            key_version: version,
            hmac_key_b64: b64(hmac),
            seal_public_key_b64: b64(seal_public),
        }
    }

    fn files(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    fn assert_key(store: &PlateKeyStore, version: u32, seed: u8) {
        let key = store.current().expect("a key is held");
        assert_eq!(key.version, version);
        assert_eq!(store.version(), version);
        assert_eq!(key.hmac.to_vec(), hmac(seed));
        assert_eq!(key.seal_public.to_vec(), seal_public(seed));
    }

    #[test]
    fn an_installed_key_loads_back_from_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let store = PlateKeyStore::load(dir.path());
        store
            .install(&update(3, &hmac(1), &seal_public(1)))
            .unwrap();
        assert_key(&store, 3, 1);
        assert_key(&PlateKeyStore::load(dir.path()), 3, 1);
    }

    #[cfg(unix)]
    #[test]
    fn the_key_file_is_0600_and_alone_in_the_folder() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let store = PlateKeyStore::load(dir.path());
        store
            .install(&update(1, &hmac(0), &seal_public(0)))
            .unwrap();
        store
            .install(&update(2, &hmac(5), &seal_public(5)))
            .unwrap();
        let mode = std::fs::metadata(dir.path().join(FILE))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(files(dir.path()), vec![FILE.to_string()]);
    }

    #[test]
    fn a_bad_update_is_refused_and_the_old_key_stays() {
        let dir = tempfile::tempdir().unwrap();
        let store = PlateKeyStore::load(dir.path());
        store
            .install(&update(4, &hmac(2), &seal_public(2)))
            .unwrap();
        let mut not_uncompressed = seal_public(9);
        not_uncompressed[0] = 0x02;
        let mut off_the_curve = vec![0x04];
        off_the_curve.extend(1..=64u8);
        let bad_b64 = PlateKeyUpdatePayload {
            hmac_key_b64: "not base64!".into(),
            ..update(5, &hmac(9), &seal_public(9))
        };
        for (name, bad) in [
            ("short hmac", update(5, &hmac(9)[..31], &seal_public(9))),
            (
                "long hmac",
                update(5, &[hmac(9), vec![0]].concat(), &seal_public(9)),
            ),
            (
                "short public key",
                update(5, &hmac(9), &seal_public(9)[..64]),
            ),
            ("not 0x04", update(5, &hmac(9), &not_uncompressed)),
            ("off the curve", update(5, &hmac(9), &off_the_curve)),
            ("bad base64", bad_b64.clone()),
            ("version 0", update(0, &hmac(9), &seal_public(9))),
            (
                "version over u32",
                update(1 << 32, &hmac(9), &seal_public(9)),
            ),
        ] {
            assert!(store.install(&bad).is_err(), "{name} was accepted");
            assert_key(&store, 4, 2);
            assert_key(&PlateKeyStore::load(dir.path()), 4, 2);
        }
    }

    #[test]
    fn a_leftover_temporary_file_is_not_the_key_and_does_not_block_an_install() {
        let dir = tempfile::tempdir().unwrap();
        let store = PlateKeyStore::load(dir.path());
        store
            .install(&update(6, &hmac(3), &seal_public(3)))
            .unwrap();
        let stray = serde_json::json!({
            "version": 9,
            "hmac_key_b64": b64(&hmac(7)),
            "seal_public_key_b64": b64(&seal_public(7)),
        });
        std::fs::write(dir.path().join(format!("{FILE}.tmp")), stray.to_string()).unwrap();
        let reloaded = PlateKeyStore::load(dir.path());
        assert_key(&reloaded, 6, 3);
        reloaded
            .install(&update(7, &hmac(4), &seal_public(4)))
            .unwrap();
        assert_key(&PlateKeyStore::load(dir.path()), 7, 4);
    }

    /// The tunnel outlives the enrolment it runs on, and its cloud would
    /// send the removed key again.
    #[test]
    fn a_removed_key_is_not_taken_back_until_a_tunnel_starts_on_an_enrolment() {
        let dir = tempfile::tempdir().unwrap();
        let store = PlateKeyStore::load(dir.path());
        let key = update(2, &hmac(1), &seal_public(1));
        store.install(&key).unwrap();
        store.remove().unwrap();
        assert!(!store.takes_keys());
        assert!(matches!(
            store.install(&key),
            Err(PlateKeyError::EnrolmentEnded)
        ));
        assert!(store.current().is_none());
        assert_eq!(files(dir.path()), Vec::<String>::new());

        store.begin_enrolment(Utc::now());
        assert!(matches!(
            store.install(&key),
            Err(PlateKeyError::SpoolNotCleared)
        ));
        store.spool_cleared(store.removals());
        store.install(&key).unwrap();
        assert_key(&store, 2, 1);
    }

    /// `nexus-engine enroll` removes the key from its own process, and the
    /// running engine's tunnel, still on the old enrolment, writes it again.
    #[test]
    fn a_key_written_under_a_replaced_enrolment_is_dropped_at_the_next_start() {
        let dir = tempfile::tempdir().unwrap();
        let old = Utc::now();
        let engine = PlateKeyStore::load(dir.path());
        engine.begin_enrolment(old);
        PlateKeyStore::load(dir.path()).remove().unwrap();
        engine
            .install(&update(1, &hmac(1), &seal_public(1)))
            .unwrap();

        // A plain restart keeps it.
        let restarted = PlateKeyStore::load(dir.path());
        restarted.begin_enrolment(old);
        assert_key(&restarted, 1, 1);

        let next = PlateKeyStore::load(dir.path());
        next.begin_enrolment(old + chrono::TimeDelta::seconds(5));
        assert!(next.current().is_none());
        assert_eq!(files(dir.path()), Vec::<String>::new());
        assert!(next.takes_keys());
    }

    /// A frame loop asks at each frame, and an install waits for the disk.
    #[test]
    fn the_version_is_told_while_an_install_runs() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(PlateKeyStore::load(dir.path()));
        store
            .install(&update(3, &hmac(1), &seal_public(1)))
            .unwrap();
        let _installing = store.held.lock();
        let (told, version) = std::sync::mpsc::channel();
        let asked = store.clone();
        std::thread::spawn(move || told.send(asked.version()));
        let within = std::time::Duration::from_secs(5);
        assert_eq!(version.recv_timeout(within), Ok(3));
    }

    #[test]
    fn remove_deletes_the_file_and_a_malformed_file_is_no_key() {
        let dir = tempfile::tempdir().unwrap();
        let store = PlateKeyStore::load(dir.path());
        store
            .install(&update(2, &hmac(1), &seal_public(1)))
            .unwrap();
        // A crashed install's temporary file holds a key too.
        std::fs::write(dir.path().join(TMP), "{}").unwrap();
        store.remove().unwrap();
        assert!(store.current().is_none());
        assert_eq!(files(dir.path()), Vec::<String>::new());
        store.remove().unwrap();

        std::fs::write(
            dir.path().join(FILE),
            "{\"version\": 3, \"hmac_key_b64\": 1}",
        )
        .unwrap();
        let store = PlateKeyStore::load(dir.path());
        assert_eq!(store.version(), 0);
        assert!(store.current().is_none());
    }
}
