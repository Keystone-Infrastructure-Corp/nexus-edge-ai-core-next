//! The plate lists on the box (SPEC-255): the one file the cloud names, kept
//! 0600 in the state folder and in memory. It is used until another replaces
//! it or the enrolment it came under ends, with or without the cloud. Never in
//! a log line or an error: the download URL, the file's content or its hash.

use std::future::Future;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwapOption;
use chrono::{DateTime, Utc};
use nexus_alpr::lists::{PlateLists, MAX_FILE_BYTES};
use nexus_alpr::AlprError;
use nexus_cloud_protocol::v1::PlateListSyncPayload;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tracing::instrument::WithSubscriber as _;
use tracing::{info, warn};

/// Why a list was not taken. Carries no URL, hash or token.
#[derive(Debug, thiserror::Error)]
pub enum PlateListError {
    #[error("size is 0 or more than a list file may have")]
    Size,
    #[error("download url is not https")]
    Url,
    /// Never the HTTP library's own text: it can name the host.
    #[error("download failed: {0}")]
    Download(&'static str),
    #[error("download answered HTTP {0}")]
    Status(u16),
    #[error("file is not of the size the message names")]
    Length,
    #[error("file does not match its sha256")]
    Hash,
    #[error(transparent)]
    Content(#[from] AlprError),
    #[error("file has other versions than the message")]
    Versions,
    #[error("file has no valid first line")]
    Header,
    #[error("the enrolment it belongs to has ended")]
    EnrolmentEnded,
    #[error("list file access failed: {0}")]
    Io(std::io::ErrorKind),
}

impl From<std::io::Error> for PlateListError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e.kind())
    }
}

const FILE: &str = "plate-list.json";
/// Never read as the list; removed at start and before each write.
const TMP: &str = "plate-list.json.tmp";
/// More than the file's first line can need.
const MAX_HEADER_BYTES: u64 = 256;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// For the whole download.
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(60);

/// The file's first line. The cloud's bytes follow it unchanged.
#[derive(serde::Serialize, serde::Deserialize)]
struct Header<'a> {
    /// The enrolment the list came under: each org counts its versions from 0.
    enrolled_at_ms: i64,
    /// Of the bytes that follow, so that a damaged file is not used.
    sha256: &'a str,
}

/// Shared (`Arc<PlateListStore>`): the tunnel applies, the un-enrolment paths
/// remove.
pub struct PlateListStore {
    dir: PathBuf,
    /// `None` when it could not be built; every download then fails.
    client: Option<reqwest::Client>,
    lists: ArcSwapOption<PlateLists>,
    /// When the enrolment the store is on was stored. Held across every change
    /// of the file, of `lists` and of the two fields below.
    enrolment: Mutex<Option<i64>>,
    /// How often the enrolment began or ended. A download that began at
    /// another count is not written.
    changes: AtomicU64,
    /// No list is taken: [`Self::begin_enrolment`] has not run, or
    /// [`Self::remove`] has since.
    ended: AtomicBool,
    /// Held by the one [`Self::apply`] that runs.
    applying: tokio::sync::Mutex<()>,
    sync_failures: AtomicU64,
}

impl PlateListStore {
    /// Holds no list before [`Self::begin_enrolment`].
    pub fn new(state_dir: &Path) -> Self {
        Self::with_client(state_dir, client().build().ok())
    }

    fn with_client(state_dir: &Path, client: Option<reqwest::Client>) -> Self {
        Self {
            dir: state_dir.to_path_buf(),
            client,
            lists: ArcSwapOption::empty(),
            enrolment: Mutex::new(None),
            changes: AtomicU64::new(0),
            ended: AtomicBool::new(true),
            applying: tokio::sync::Mutex::default(),
            sync_failures: AtomicU64::new(0),
        }
    }

    pub fn current(&self) -> Option<Arc<PlateLists>> {
        self.lists.load_full()
    }

    /// 0 for no list.
    pub fn version(&self) -> u64 {
        self.current().map_or(0, |l| l.list_version())
    }

    /// Messages whose list was not taken.
    #[cfg_attr(not(test), allow(dead_code))] // read by tests; the count is logged
    pub fn plate_list_sync_failures(&self) -> u64 {
        self.sync_failures.load(Ordering::Relaxed)
    }

    /// The engine or its tunnel starts on the enrolment stored at
    /// `enrolled_at`. Its list on disk is in force at once; one that came under
    /// another enrolment goes, and so does a damaged one.
    pub fn begin_enrolment(&self, enrolled_at: DateTime<Utc>) {
        let mut enrolment = self.enrolment.lock();
        let began = enrolled_at.timestamp_millis();
        if *enrolment == Some(began) && !self.ended.load(Ordering::SeqCst) {
            return;
        }
        *enrolment = Some(began);
        self.changes.fetch_add(1, Ordering::SeqCst);
        self.ended.store(false, Ordering::SeqCst);
        if let Err(e) = remove_if_there(&self.dir.join(TMP)) {
            warn!(error = %e.kind(), "temporary plate list file not deleted");
        }
        let path = self.dir.join(FILE);
        let lists = match read(&path, began) {
            Ok(lists) => Some(Arc::new(lists)),
            Err(PlateListError::Io(std::io::ErrorKind::NotFound)) => None,
            Err(e) => {
                warn!(error = %e, "plate list file not used; holding no plate list");
                // Not one that only could not be read: it can be good.
                if !matches!(e, PlateListError::Io(_)) {
                    if let Err(e) = remove_if_there(&path) {
                        warn!(error = %e.kind(), "unused plate list file not deleted");
                    }
                }
                None
            }
        };
        self.lists.store(lists);
    }

    /// After a removal whose enrolment change failed: the box is still in the
    /// old org, whose cloud may send the list again.
    pub fn resume_enrolment(&self) {
        let _enrolment = self.enrolment.lock();
        self.ended.store(false, Ordering::SeqCst);
    }

    /// Forgets the list and deletes the file, a crashed write's temporary one
    /// too; no file is not an error. No list is taken again before
    /// [`Self::begin_enrolment`].
    pub fn remove(&self) -> std::io::Result<()> {
        let _enrolment = self.enrolment.lock();
        self.changes.fetch_add(1, Ordering::SeqCst);
        self.ended.store(true, Ordering::SeqCst);
        self.lists.store(None);
        // Both, also when the first fails.
        let removed = [FILE, TMP].map(|name| remove_if_there(&self.dir.join(name)));
        removed.into_iter().collect()
    }

    /// Downloads and checks the list `msg` names, and puts it in the place of
    /// the one held. Any failure leaves that one in force; the cloud sends the
    /// message again after the next heartbeat. A message that comes while
    /// another runs, after the enrolment ended or for the list already held is
    /// ignored.
    pub fn apply(
        self: &Arc<Self>,
        msg: &PlateListSyncPayload,
    ) -> impl Future<Output = Result<(), PlateListError>> + Send {
        // Read in the call, not at the first poll: the future can wait for its
        // turn while the core leaves one org and joins another.
        let changes = self.changes.load(Ordering::SeqCst);
        let ended = self.ended.load(Ordering::SeqCst);
        let (store, msg) = (Arc::clone(self), msg.clone());
        async move {
            let Ok(_one) = store.applying.try_lock() else {
                return Ok(());
            };
            let (version, key_version) = (msg.list_version, msg.key_version);
            let held = store.current();
            let held = held.map(|l| (l.list_version(), l.key_version()));
            if ended || held == Some((version, key_version)) {
                return Ok(());
            }
            let applied = store.replace(msg, changes).await;
            match &applied {
                Ok(()) => info!(version, key_version, "plate list applied"),
                Err(e) => {
                    let total = store.sync_failures.fetch_add(1, Ordering::Relaxed) + 1;
                    warn!(version, error = %e, total, "plate list not applied; the one held stays");
                }
            }
            applied
        }
    }

    async fn replace(
        self: &Arc<Self>,
        msg: PlateListSyncPayload,
        changes: u64,
    ) -> Result<(), PlateListError> {
        // The HTTP and TLS libraries log the host at debug level.
        let silent = tracing::subscriber::NoSubscriber::default();
        let file = self.download(&msg).with_subscriber(silent).await?;
        let store = Arc::clone(self);
        // Hashes and parses up to 2 MB, and waits for the disk.
        tokio::task::spawn_blocking(move || store.accept(&msg, &file, changes))
            .await
            .unwrap_or(Err(PlateListError::Io(std::io::ErrorKind::Interrupted)))
    }

    async fn download(&self, msg: &PlateListSyncPayload) -> Result<Vec<u8>, PlateListError> {
        if !(1..=MAX_FILE_BYTES).contains(&msg.size_bytes) {
            return Err(PlateListError::Size);
        }
        let url = url::Url::parse(&msg.download_url)
            .ok()
            .filter(|url| url.scheme() == "https")
            .ok_or(PlateListError::Url)?;
        let failed = |e: reqwest::Error| {
            PlateListError::Download(if e.is_timeout() {
                "it took too long"
            } else if e.is_connect() {
                "no connection to a server with a valid certificate"
            } else {
                "it broke off"
            })
        };
        let client = self
            .client
            .as_ref()
            .ok_or(PlateListError::Download("no HTTP client"))?;
        let mut answer = client.get(url).send().await.map_err(failed)?;
        if answer.status() != reqwest::StatusCode::OK {
            return Err(PlateListError::Status(answer.status().as_u16()));
        }
        let mut file = Vec::new();
        while let Some(chunk) = answer.chunk().await.map_err(failed)? {
            file.extend_from_slice(&chunk);
            if file.len() as u64 > msg.size_bytes {
                return Err(PlateListError::Length);
            }
        }
        if file.len() as u64 != msg.size_bytes {
            return Err(PlateListError::Length);
        }
        Ok(file)
    }

    /// Checks a downloaded file, writes it, then swaps it in memory. `changes`
    /// is the count at which its message came.
    fn accept(
        &self,
        msg: &PlateListSyncPayload,
        file: &[u8],
        changes: u64,
    ) -> Result<(), PlateListError> {
        if hex::encode(Sha256::digest(file)) != msg.sha256 {
            return Err(PlateListError::Hash);
        }
        let lists = PlateLists::parse(file)?;
        if (lists.list_version(), lists.key_version()) != (msg.list_version, msg.key_version) {
            return Err(PlateListError::Versions);
        }
        let enrolment = self.enrolment.lock();
        let enrolled_at_ms = enrolment
            .filter(|_| self.changes.load(Ordering::SeqCst) == changes)
            .ok_or(PlateListError::EnrolmentEnded)?;
        let header = Header {
            enrolled_at_ms,
            sha256: &msg.sha256,
        };
        if let Err(e) = self.write(&header, file) {
            let _ = remove_if_there(&self.dir.join(TMP));
            return Err(e.into());
        }
        self.lists.store(Some(Arc::new(lists)));
        Ok(())
    }

    fn write(&self, header: &Header<'_>, list: &[u8]) -> std::io::Result<()> {
        let tmp = self.dir.join(TMP);
        remove_if_there(&tmp)?;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(&tmp)?;
        serde_json::to_writer(&mut file, header)?;
        file.write_all(b"\n")?;
        file.write_all(list)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, self.dir.join(FILE))?;
        // So that the rename, too, is there after a power cut.
        std::fs::File::open(&self.dir)?.sync_all()
    }
}

/// Certificates are checked as the library does by default.
fn client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .https_only(true)
        .http1_only()
        // A redirect could lead anywhere.
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(DOWNLOAD_TIMEOUT)
}

/// The list at `path`, if it is whole and came under the enrolment stored at
/// `enrolled_at_ms`.
fn read(path: &Path, enrolled_at_ms: i64) -> Result<PlateLists, PlateListError> {
    let mut file = Vec::new();
    // A longer file is cut here, and its hash then refuses it.
    std::fs::File::open(path)?
        .take(MAX_HEADER_BYTES + MAX_FILE_BYTES)
        .read_to_end(&mut file)?;
    let mut parts = file.splitn(2, |b| *b == b'\n');
    let (Some(header), Some(list)) = (parts.next(), parts.next()) else {
        return Err(PlateListError::Header);
    };
    // Never the parse error: it can quote the content.
    let header: Header = serde_json::from_slice(header).map_err(|_| PlateListError::Header)?;
    if header.enrolled_at_ms != enrolled_at_ms {
        return Err(PlateListError::EnrolmentEnded);
    }
    if hex::encode(Sha256::digest(list)) != header.sha256 {
        return Err(PlateListError::Hash);
    }
    Ok(PlateLists::parse(list)?)
}

fn remove_if_there(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use axum::body::{Body, Bytes};
    use axum::http::{header, StatusCode, Uri};
    use axum::response::{IntoResponse, Response};
    use nexus_alpr::lists::ListMatch;
    use tokio::sync::Notify;

    use super::*;

    impl PlateListStore {
        /// As [`Self::new`], and trusts `server`'s certificate.
        pub(crate) fn trusting(state_dir: &Path, server: &Server) -> Arc<Self> {
            let root = reqwest::Certificate::from_pem(server.pem.as_bytes()).unwrap();
            let client = client().add_root_certificate(root).build();
            Arc::new(Self::with_client(state_dir, client.ok()))
        }
    }

    /// The made-up token on [`list`]'s one allow entry.
    pub(crate) const TOKEN: &str = "0a1b2c3d4e5f60718293a4b5c6d7e8f9";

    /// The `n`th enrolment of a core.
    pub(crate) fn enrolled(n: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(1_760_000_000_000 + n).unwrap()
    }

    pub(crate) fn list(version: u64, key_version: u64) -> Vec<u8> {
        format!(
            r#"{{"format":1,"list_version":{version},"key_version":{key_version},"lists":[{{"id":"00000000-0000-0000-0000-0000000000a0","kind":"allow"}}],"entries":[{{"l":0,"t":"{TOKEN}"}}]}}"#
        )
        .into_bytes()
    }

    pub(crate) fn message(url: String, file: &[u8], version: u64) -> PlateListSyncPayload {
        PlateListSyncPayload {
            download_url: url,
            key_version: 2,
            list_version: version,
            sha256: hex::encode(Sha256::digest(file)),
            size_bytes: file.len() as u64,
        }
    }

    /// Writes the file that a core enrolled at `at` holds.
    pub(crate) fn put_file(dir: &Path, at: DateTime<Utc>, list: &[u8]) {
        let sha256 = hex::encode(Sha256::digest(list));
        let ms = at.timestamp_millis();
        let first = format!("{{\"enrolled_at_ms\":{ms},\"sha256\":\"{sha256}\"}}\n");
        std::fs::write(dir.join(FILE), [first.as_bytes(), list].concat()).unwrap();
    }

    /// An https server with a certificate of its own for `localhost`.
    pub(crate) struct Server {
        pub(crate) base: String,
        pem: String,
        /// The paths it was asked for.
        asked: Arc<Mutex<Vec<String>>>,
    }

    pub(crate) fn serve<F, A>(answer: F) -> Server
    where
        F: Fn(String) -> A + Clone + Send + Sync + 'static,
        A: Future<Output = Response> + Send + 'static,
    {
        let key = rcgen::KeyPair::generate().unwrap();
        let pem = rcgen::CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap()
            .pem();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let asked = Arc::<Mutex<Vec<String>>>::default();
        let (log, cert) = (asked.clone(), pem.clone());
        // On a thread of its own: a test that captures its thread's log lines
        // or stops its clock means the client's.
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                crate::tls::install_default_crypto_provider();
                let key = key.serialize_pem();
                let config =
                    crate::tls::load_rustls_config_from_pems(cert.as_bytes(), key.as_bytes())
                        .await
                        .unwrap();
                let app = axum::Router::new().fallback(move |uri: Uri| {
                    log.lock().push(uri.path().to_string());
                    answer(uri.path().to_string())
                });
                axum_server::from_tcp_rustls(listener, config)
                    .serve(app.into_make_service())
                    .await
                    .unwrap();
            });
        });
        Server {
            base: format!("https://localhost:{port}"),
            pem,
            asked,
        }
    }

    impl Server {
        fn asked(&self) -> usize {
            self.asked.lock().len()
        }
    }

    /// Serves `list(n, 2)` at `/n`.
    fn by_version() -> Server {
        serve(|path| async move {
            let version = path.trim_start_matches('/').parse().unwrap();
            list(version, 2).into_response()
        })
    }

    /// Serves `list(n, 2)` at `/n`, each once `go` lets it; `asked` tells that
    /// a request came.
    pub(crate) fn held_open() -> (Server, Arc<Notify>, Arc<Notify>) {
        let (asked, go) = (Arc::<Notify>::default(), Arc::<Notify>::default());
        let (tell, wait) = (asked.clone(), go.clone());
        let server = serve(move |path| {
            let (tell, wait) = (tell.clone(), wait.clone());
            async move {
                tell.notify_one();
                wait.notified().await;
                let version = path.trim_start_matches('/').parse().unwrap();
                list(version, 2).into_response()
            }
        });
        (server, asked, go)
    }

    /// Waits for a request that `asked` tells of.
    async fn arrived(asked: &Notify) {
        let wait = Duration::from_secs(10);
        let came = tokio::time::timeout(wait, asked.notified()).await;
        came.expect("the server was asked");
    }

    fn sync(server: &Server, version: u64) -> PlateListSyncPayload {
        let url = format!("{}/{version}", server.base);
        message(url, &list(version, 2), version)
    }

    fn files(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    fn assert_holds(store: &PlateListStore, version: u64) {
        assert_eq!(store.version(), version);
        let lists = store.current().expect("a list is held");
        assert_eq!(lists.list_version(), version);
        let token = hex::decode(TOKEN).unwrap().try_into().unwrap();
        assert!(matches!(
            lists.lookup(&token, &[0; 16], 0),
            ListMatch::Allow { .. }
        ));
    }

    fn assert_holds_none(store: &PlateListStore) {
        assert_eq!(store.version(), 0);
        assert!(store.current().is_none());
    }

    /// A store as a start of the engine on enrolment `n` leaves it.
    fn started(dir: &Path, n: i64) -> PlateListStore {
        let store = PlateListStore::new(dir);
        store.begin_enrolment(enrolled(n));
        store
    }

    #[tokio::test]
    async fn a_list_is_applied_and_is_there_after_a_restart_without_a_cloud() {
        let server = by_version();
        let dir = tempfile::tempdir().unwrap();
        let store = PlateListStore::trusting(dir.path(), &server);
        store.begin_enrolment(enrolled(1));
        assert_holds_none(&store);
        store.apply(&sync(&server, 7)).await.unwrap();
        assert_holds(&store, 7);
        store.apply(&sync(&server, 8)).await.unwrap();
        assert_holds(&store, 8);
        assert_eq!(files(dir.path()), [FILE]);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let meta = std::fs::metadata(dir.path().join(FILE)).unwrap();
            assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        }
        let written = std::fs::read(dir.path().join(FILE)).unwrap();
        put_file(dir.path(), enrolled(1), &list(8, 2));
        assert_eq!(written, std::fs::read(dir.path().join(FILE)).unwrap());
        assert_holds(&started(dir.path(), 1), 8);
        assert_eq!(store.plate_list_sync_failures(), 0);
    }

    /// What a server can answer and a message can say that is refused.
    #[tokio::test]
    async fn a_list_that_is_not_what_the_message_says_changes_nothing() {
        let good = list(2, 2);
        let long = [&good[..], b" "].concat();
        let unknown_key = String::from_utf8(good.clone())
            .unwrap()
            .replace("\"l\":0", "\"l\":0,\"z\":1")
            .into_bytes();
        let (file, longer, bad) = (good.clone(), long.clone(), unknown_key.clone());
        let server = serve(move |path| {
            let (good, long, bad) = (file.clone(), longer.clone(), bad.clone());
            let go = |to: String| (StatusCode::FOUND, [(header::LOCATION, to)]).into_response();
            async move {
                match path.as_str() {
                    "/1" => list(1, 2).into_response(),
                    "/good" => good.into_response(),
                    "/short" => good[..good.len() - 1].to_vec().into_response(),
                    "/long" => long.into_response(),
                    "/bad" => bad.into_response(),
                    "/broken" => {
                        let half = Bytes::from(good[..good.len() / 2].to_vec());
                        let parts = [Ok(half), Err(std::io::Error::other("cut"))];
                        Body::from_stream(futures::stream::iter(parts)).into_response()
                    }
                    "/403" => (StatusCode::FORBIDDEN, good).into_response(),
                    "/206" => (StatusCode::PARTIAL_CONTENT, good).into_response(),
                    "/to-https" => go("/good".into()),
                    "/to-http" => go("http://localhost:9/good".into()),
                    other => panic!("asked for {other}"),
                }
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let store = PlateListStore::trusting(dir.path(), &server);
        store.begin_enrolment(enrolled(1));
        store.apply(&sync(&server, 1)).await.unwrap();
        let held = std::fs::read(dir.path().join(FILE)).unwrap();

        let of = |path: &str| message(format!("{}{path}", server.base), &good, 2);
        let plain = server.base.replace("https://", "http://");
        use PlateListError as E;
        type Refused = fn(&PlateListError) -> bool;
        let cases: Vec<(&str, PlateListSyncPayload, Refused)> = vec![
            ("short", of("/short"), |e| matches!(e, E::Length)),
            ("broken", of("/broken"), |e| matches!(e, E::Download(_))),
            ("long", of("/long"), |e| matches!(e, E::Length)),
            ("403", of("/403"), |e| matches!(e, E::Status(403))),
            ("206", of("/206"), |e| matches!(e, E::Status(206))),
            ("to https", of("/to-https"), |e| matches!(e, E::Status(302))),
            ("to http", of("/to-http"), |e| matches!(e, E::Status(302))),
            (
                "wrong hash",
                PlateListSyncPayload {
                    sha256: "0".repeat(64),
                    ..of("/good")
                },
                |e| matches!(e, E::Hash),
            ),
            (
                "upper-case hash",
                PlateListSyncPayload {
                    sha256: of("/good").sha256.to_uppercase(),
                    ..of("/good")
                },
                |e| matches!(e, E::Hash),
            ),
            (
                "refused content",
                message(format!("{}/bad", server.base), &unknown_key, 2),
                |e| matches!(e, E::Content(_)),
            ),
            (
                "another list version",
                PlateListSyncPayload {
                    list_version: 3,
                    ..of("/good")
                },
                |e| matches!(e, E::Versions),
            ),
            (
                "another key version",
                PlateListSyncPayload {
                    key_version: 3,
                    ..of("/good")
                },
                |e| matches!(e, E::Versions),
            ),
            (
                "size 0",
                PlateListSyncPayload {
                    size_bytes: 0,
                    ..of("/good")
                },
                |e| matches!(e, E::Size),
            ),
            (
                "size above the cap",
                PlateListSyncPayload {
                    size_bytes: 2_097_153,
                    ..of("/good")
                },
                |e| matches!(e, E::Size),
            ),
            ("http", message(format!("{plain}/good"), &good, 2), |e| {
                matches!(e, E::Url)
            }),
            ("no url", message("good".into(), &good, 2), |e| {
                matches!(e, E::Url)
            }),
        ];
        for (n, (name, msg, expected)) in cases.iter().enumerate() {
            let Err(e) = store.apply(msg).await else {
                panic!("{name} was accepted");
            };
            assert!(expected(&e), "{name}: {e}");
            assert_holds(&store, 1);
            assert_eq!(files(dir.path()), [FILE], "{name}");
            let now = std::fs::read(dir.path().join(FILE)).unwrap();
            assert_eq!(now, held, "{name} changed the file");
            assert_eq!(store.plate_list_sync_failures(), n as u64 + 1, "{name}");
        }
        // The four whose message or hash or version was wrong, no redirect.
        let asked = server.asked.lock().iter().filter(|p| *p == "/good").count();
        assert_eq!(asked, 4);
        store.apply(&of("/good")).await.unwrap();
        assert_holds(&store, 2);
    }

    /// The client an engine runs with, against a server that is not vouched for.
    #[tokio::test]
    async fn a_certificate_of_an_unknown_authority_is_refused() {
        let server = by_version();
        let dir = tempfile::tempdir().unwrap();
        put_file(dir.path(), enrolled(1), &list(1, 2));
        let store = Arc::new(started(dir.path(), 1));
        let refused = store.apply(&sync(&server, 2)).await;
        assert!(matches!(refused, Err(PlateListError::Download(_))));
        assert_eq!(server.asked(), 0);
        assert_holds(&store, 1);
        assert_eq!(store.plate_list_sync_failures(), 1);
        // The server itself is fine.
        let trusting = PlateListStore::trusting(dir.path(), &server);
        trusting.begin_enrolment(enrolled(1));
        trusting.apply(&sync(&server, 2)).await.unwrap();
    }

    #[tokio::test]
    async fn a_download_that_stalls_ends_after_a_minute() {
        let (server, asked, _go) = held_open();
        let dir = tempfile::tempdir().unwrap();
        put_file(dir.path(), enrolled(1), &list(1, 2));
        let store = PlateListStore::trusting(dir.path(), &server);
        store.begin_enrolment(enrolled(1));
        let begun = tokio::time::Instant::now();
        let apply = tokio::spawn(store.apply(&sync(&server, 2)));
        arrived(&asked).await;
        // The clock now jumps to the next timer: the download's own.
        tokio::time::pause();
        let refused = apply.await.unwrap();
        assert!(matches!(refused, Err(PlateListError::Download(_))));
        let took = begun.elapsed().as_secs();
        assert!((59..=61).contains(&took), "{took} s");
        assert_holds(&store, 1);
        assert_eq!(files(dir.path()), [FILE]);
    }

    #[tokio::test]
    async fn one_apply_runs_at_a_time() {
        let (server, asked, go) = held_open();
        let dir = tempfile::tempdir().unwrap();
        let store = PlateListStore::trusting(dir.path(), &server);
        store.begin_enrolment(enrolled(1));
        let first = tokio::spawn(store.apply(&sync(&server, 1)));
        arrived(&asked).await;
        store.apply(&sync(&server, 2)).await.unwrap();
        assert_eq!(server.asked(), 1);
        go.notify_one();
        first.await.unwrap().unwrap();
        assert_holds(&store, 1);
        assert_eq!(store.plate_list_sync_failures(), 0);
        // The cloud sends it again with the next heartbeat.
        go.notify_one();
        store.apply(&sync(&server, 2)).await.unwrap();
        assert_holds(&store, 2);
    }

    #[tokio::test]
    async fn only_the_held_list_and_key_version_are_not_downloaded_again() {
        let server = serve(|path| async move {
            match path.as_str() {
                "/empty" => {
                    br#"{"format":1,"list_version":0,"key_version":0,"lists":[],"entries":[]}"#
                        .to_vec()
                        .into_response()
                }
                "/key3" => list(1, 3).into_response(),
                _ => list(1, 2).into_response(),
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let store = PlateListStore::trusting(dir.path(), &server);
        store.begin_enrolment(enrolled(1));
        // Version 0 is a file too, not the absence of one.
        let empty = br#"{"format":1,"list_version":0,"key_version":0,"lists":[],"entries":[]}"#;
        let msg = PlateListSyncPayload {
            key_version: 0,
            ..message(format!("{}/empty", server.base), empty, 0)
        };
        store.apply(&msg).await.unwrap();
        assert!(store.current().is_some());
        store.apply(&sync(&server, 1)).await.unwrap();
        assert_eq!(server.asked(), 2);
        store.apply(&sync(&server, 1)).await.unwrap();
        assert_eq!(server.asked(), 2);
        let msg = PlateListSyncPayload {
            key_version: 3,
            ..message(format!("{}/key3", server.base), &list(1, 3), 1)
        };
        store.apply(&msg).await.unwrap();
        assert_eq!(store.current().unwrap().key_version(), 3);
    }

    /// An `apply` that ends after its enrolment did writes nothing, also where
    /// the removal is undone or the core is enrolled again meanwhile.
    #[tokio::test]
    async fn a_download_that_outlives_its_enrolment_writes_nothing() {
        let (server, asked, go) = held_open();
        type Change = fn(&PlateListStore);
        let changes: [(&str, Change, &[&str]); 4] = [
            ("removed", |s| s.remove().unwrap(), &[]),
            (
                "removed, and that undone",
                |s| {
                    s.remove().unwrap();
                    s.resume_enrolment();
                },
                &[],
            ),
            (
                "removed and enrolled again",
                |s| {
                    s.remove().unwrap();
                    s.begin_enrolment(enrolled(2));
                },
                &[],
            ),
            ("enrolled again", |s| s.begin_enrolment(enrolled(2)), &[]),
        ];
        for (name, change, left) in changes {
            let dir = tempfile::tempdir().unwrap();
            put_file(dir.path(), enrolled(1), &list(1, 2));
            let store = PlateListStore::trusting(dir.path(), &server);
            store.begin_enrolment(enrolled(1));
            assert_holds(&store, 1);
            let apply = tokio::spawn(store.apply(&sync(&server, 2)));
            arrived(&asked).await;
            change(&store);
            go.notify_one();
            let ended = apply.await.unwrap();
            assert!(
                matches!(ended, Err(PlateListError::EnrolmentEnded)),
                "{name}"
            );
            assert_holds_none(&store);
            assert_eq!(files(dir.path()), left, "{name}");
        }
    }

    /// The enrolment is the one of the call, not of the first poll: a message
    /// can wait for its turn while the core leaves one org and joins another.
    #[tokio::test]
    async fn a_message_that_waited_through_a_new_enrolment_is_ignored() {
        let server = by_version();
        let dir = tempfile::tempdir().unwrap();
        let store = PlateListStore::trusting(dir.path(), &server);
        store.begin_enrolment(enrolled(1));
        let waiting = store.apply(&sync(&server, 1));
        store.remove().unwrap();
        store.begin_enrolment(enrolled(2));
        assert!(waiting.await.is_err());
        assert_holds_none(&store);
        assert_eq!(files(dir.path()), [""; 0]);
    }

    #[tokio::test]
    async fn no_message_is_taken_without_an_enrolment() {
        let server = by_version();
        let dir = tempfile::tempdir().unwrap();
        let store = PlateListStore::trusting(dir.path(), &server);
        store.apply(&sync(&server, 1)).await.unwrap();
        store.begin_enrolment(enrolled(1));
        store.remove().unwrap();
        store.apply(&sync(&server, 1)).await.unwrap();
        assert_eq!(server.asked(), 0);
        assert_holds_none(&store);
        // The un-enrolment failed: its cloud may send the list again.
        store.resume_enrolment();
        store.apply(&sync(&server, 1)).await.unwrap();
        assert_holds(&store, 1);
        assert_holds(&started(dir.path(), 1), 1);
    }

    /// A crash at any byte of the temporary file leaves the old file.
    #[test]
    fn a_leftover_temporary_file_is_removed_and_never_the_list() {
        let dir = tempfile::tempdir().unwrap();
        put_file(dir.path(), enrolled(1), &list(2, 2));
        let whole = std::fs::read(dir.path().join(FILE)).unwrap();
        put_file(dir.path(), enrolled(1), &list(1, 2));
        for cut in 0..=whole.len() {
            std::fs::write(dir.path().join(TMP), &whole[..cut]).unwrap();
            assert_holds(&started(dir.path(), 1), 1);
            assert_eq!(files(dir.path()), [FILE], "{cut}");
        }
        std::fs::remove_file(dir.path().join(FILE)).unwrap();
        std::fs::write(dir.path().join(TMP), &whole).unwrap();
        assert_holds_none(&started(dir.path(), 1));
        assert_eq!(files(dir.path()), [""; 0]);
    }

    #[tokio::test]
    async fn a_damaged_file_is_no_list_and_the_next_one_is_taken() {
        let server = by_version();
        let dir = tempfile::tempdir().unwrap();
        put_file(dir.path(), enrolled(1), &list(1, 2));
        let whole = std::fs::read(dir.path().join(FILE)).unwrap();
        let mut damaged: Vec<Vec<u8>> = (0..whole.len()).map(|cut| whole[..cut].to_vec()).collect();
        // One token digit, then a file that a longer one was written over.
        damaged.push({
            let text = String::from_utf8(whole.clone()).unwrap();
            text.replace("0a1b", "0a1c").into_bytes()
        });
        damaged.push([&whole[..], b"\n"].concat());
        damaged.push([&whole[..], &vec![b' '; 3_000_000]].concat());
        damaged.push(vec![b'{'; 3_000_000]);
        damaged.push(list(1, 2));
        for (n, bytes) in damaged.iter().enumerate() {
            std::fs::write(dir.path().join(FILE), bytes).unwrap();
            assert_holds_none(&started(dir.path(), 1));
            // Whose tokens they are is not known.
            assert_eq!(files(dir.path()), [""; 0], "{n}");
        }
        // The hash is right; the content is not a list.
        put_file(dir.path(), enrolled(1), b"{}");
        let store = PlateListStore::trusting(dir.path(), &server);
        store.begin_enrolment(enrolled(1));
        assert_holds_none(&store);
        store.apply(&sync(&server, 2)).await.unwrap();
        assert_holds(&started(dir.path(), 1), 2);
    }

    /// `nexus-engine enroll` runs in a process of its own, and the engine it
    /// then restarts can have written the old org's list after it.
    #[test]
    fn a_file_of_another_enrolment_is_deleted_and_not_loaded() {
        let dir = tempfile::tempdir().unwrap();
        put_file(dir.path(), enrolled(1), &list(5, 2));
        assert_holds(&started(dir.path(), 1), 5);
        assert_holds_none(&started(dir.path(), 2));
        assert_eq!(files(dir.path()), [""; 0]);
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_replaced_leaves_the_old_list() {
        let server = by_version();
        let dir = tempfile::tempdir().unwrap();
        let store = PlateListStore::trusting(dir.path(), &server);
        store.begin_enrolment(enrolled(1));
        store.apply(&sync(&server, 1)).await.unwrap();
        std::fs::remove_file(dir.path().join(FILE)).unwrap();
        // A file cannot be renamed over a folder.
        std::fs::create_dir(dir.path().join(FILE)).unwrap();
        let refused = store.apply(&sync(&server, 2)).await;
        assert!(matches!(refused, Err(PlateListError::Io(_))));
        assert_holds(&store, 1);
        assert_eq!(files(dir.path()), [FILE]);
        assert_eq!(store.plate_list_sync_failures(), 1);
    }

    #[test]
    fn a_removal_clears_memory_and_both_files_and_says_what_it_could_not_delete() {
        let dir = tempfile::tempdir().unwrap();
        put_file(dir.path(), enrolled(1), &list(1, 2));
        let store = started(dir.path(), 1);
        std::fs::write(dir.path().join(TMP), "x").unwrap();
        store.remove().unwrap();
        assert_holds_none(&store);
        assert_eq!(files(dir.path()), [""; 0]);
        store.remove().unwrap();

        put_file(dir.path(), enrolled(1), &list(1, 2));
        let store = started(dir.path(), 1);
        std::fs::remove_file(dir.path().join(FILE)).unwrap();
        // A folder cannot be deleted as a file.
        std::fs::create_dir(dir.path().join(FILE)).unwrap();
        std::fs::write(dir.path().join(TMP), "x").unwrap();
        store.remove().unwrap_err();
        assert_holds_none(&store);
        assert_eq!(files(dir.path()), [FILE]);
    }

    #[derive(Clone, Default)]
    struct LogBuffer(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuffer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Every level, the HTTP and TLS libraries' own lines through the `log`
    /// bridge included: no part of the URL, no token and no hash.
    #[tokio::test]
    async fn no_log_line_and_no_error_holds_the_url_a_token_or_the_hash() {
        use tracing_subscriber::util::SubscriberInitExt as _;
        let good = list(2, 2);
        let bad = String::from_utf8(good.clone())
            .unwrap()
            .replace("\"l\":0", "\"l\":9")
            .into_bytes();
        let (file, refused) = (good.clone(), bad.clone());
        let server = serve(move |path| {
            let (good, bad) = (file.clone(), refused.clone());
            async move {
                match path.as_str() {
                    "/the-path/403" => StatusCode::FORBIDDEN.into_response(),
                    "/the-path/bad" => bad.into_response(),
                    _ => good.into_response(),
                }
            }
        });
        let logs = LogBuffer::default();
        let writer = logs.clone();
        let _guard = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .finish()
            .set_default();
        let take = || String::from_utf8(std::mem::take(&mut *logs.0.lock())).unwrap();

        // The capture sees what the libraries log of a plain request.
        let _ = reqwest::get(format!("{}/plain", server.base)).await;
        assert!(take().contains("localhost"));

        let dir = tempfile::tempdir().unwrap();
        let url = |path: &str| format!("{}/the-path/{path}?sig=the-query", server.base);
        let trusting = PlateListStore::trusting(dir.path(), &server);
        let other = tempfile::tempdir().unwrap();
        let strict = Arc::new(PlateListStore::new(other.path()));
        let wrong_hash = PlateListSyncPayload {
            sha256: "5".repeat(64),
            ..message(url("good"), &good, 2)
        };
        let runs = [
            (&trusting, message(url("403"), &good, 2), false),
            (&trusting, wrong_hash, false),
            (&trusting, message(url("bad"), &bad, 2), false),
            (&strict, message(url("good"), &good, 2), false),
            (&trusting, message(url("good"), &good, 2), true),
        ];
        trusting.begin_enrolment(enrolled(1));
        strict.begin_enrolment(enrolled(1));
        let mut errors = String::new();
        for (store, msg, taken) in &runs {
            let result = store.apply(msg).await;
            assert_eq!(result.is_ok(), *taken);
            if let Err(e) = result {
                errors += &format!("{e:?} ");
                errors += &format!("{:#}\n", anyhow::Error::from(e));
            }
        }
        // Damaged on disk, then read at the next start.
        put_file(dir.path(), enrolled(1), &bad);
        assert_holds_none(&started(dir.path(), 1));

        let logs = take();
        assert!(logs.contains("plate list"), "nothing was captured: {logs}");
        let port = server.base.rsplit(':').next().unwrap();
        for out in [&logs, &errors] {
            let secrets = [
                "localhost",
                port,
                "the-path",
                "the-query",
                TOKEN,
                &"5".repeat(64),
                &hex::encode(Sha256::digest(&good)),
                &hex::encode(Sha256::digest(&bad)),
            ];
            // By place: a failure must not print what it guards.
            assert_eq!(secrets.iter().position(|s| out.contains(*s)), None);
        }
    }
}
