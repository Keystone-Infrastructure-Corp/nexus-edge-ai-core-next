//! SPEC-253: field crops. While the cloud allows it, one small JPEG of the
//! plate per vehicle track leaves the box, under a random id, for a blob the
//! cloud names.
//!
//! A crop is its pixels and nothing else: no camera, track, sighting, text or
//! time goes with it. The cloud's answer to the URL request is the only word
//! on whether crops are allowed; the engine keeps no copy of that setting.
//! Crops live in memory only, and logs carry fixed texts and totals only.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexus_pipeline::jpeg::encode_rgb24;
use nexus_storage::BackendError;
use nexus_storage_cloud::GatewaySasIssuer;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::discovery::onvif_snapshot::put_jpeg_to_sas;
use crate::plate_key::PlateKeyStore;

/// Crops waiting for the sender; one that finds the queue full is dropped.
const QUEUE_CROPS: usize = 16;
/// The largest JPEG of a plate.
pub const MAX_JPEG_BYTES: usize = 30_000;
/// How long the gateway is not asked again after it gave no URL.
const REFUSED_FOR: Duration = Duration::from_secs(60 * 60);
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(30);

/// The pixels of one plate or vehicle, packed RGB24. No `Debug`: nothing may print them.
pub struct Crop {
    pub rgb: Vec<u8>,
    pub width: u32,
    pub height: u32,
    /// The [`FieldCrops::enrolment`] it was cut under.
    pub enrolment: u64,
}

/// Shared by the plate worker, which offers crops, the tunnel, which installs
/// the issuer, and the sender ([`Self::run`]).
pub struct FieldCrops {
    tx: mpsc::Sender<Crop>,
    /// Empty until the tunnel starts on an enrolment.
    issuer: Mutex<Option<GatewaySasIssuer>>,
    keys: Arc<PlateKeyStore>,
    dropped: AtomicU64,
}

impl FieldCrops {
    /// The queue goes to [`Self::run`].
    pub fn new(keys: Arc<PlateKeyStore>) -> (Arc<Self>, mpsc::Receiver<Crop>) {
        let (tx, rx) = mpsc::channel(QUEUE_CROPS);
        let crops = Self {
            tx,
            issuer: Mutex::default(),
            keys,
            dropped: AtomicU64::new(0),
        };
        (Arc::new(crops), rx)
    }

    pub fn install(&self, issuer: GatewaySasIssuer) {
        *self.issuer.lock() = Some(issuer);
    }

    /// What asks for the upload URLs; the plate crops (SPEC-254) ask the same.
    pub fn issuer(&self) -> Option<GatewaySasIssuer> {
        self.issuer.lock().clone()
    }

    /// Names the enrolment a crop may be cut and sent under; `None` while the
    /// box has no way to ask for a URL or its enrolment has ended.
    pub fn enrolment(&self) -> Option<u64> {
        // Read first: a removal in between then leaves a number that is over.
        let removals = self.keys.removals();
        (self.issuer.lock().is_some() && self.keys.takes_keys()).then_some(removals)
    }

    /// Queues a crop; never waits. A full queue drops it: then the count of
    /// all crops dropped so, for the caller to log.
    pub fn offer(&self, crop: Crop) -> Option<u64> {
        match self.tx.try_send(crop) {
            Err(mpsc::error::TrySendError::Full(_)) => {
                Some(self.dropped.fetch_add(1, Ordering::Relaxed) + 1)
            }
            _ => None,
        }
    }

    /// Crops dropped because the queue was full.
    #[cfg_attr(not(test), allow(dead_code))] // read by tests; the count is logged
    pub fn crops_dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Sends the queued crops, one at a time, for as long as the engine runs.
    pub async fn run(self: Arc<Self>, mut queue: mpsc::Receiver<Crop>) {
        let Ok(blobs) = blob_client() else {
            warn!("alpr: no HTTP client for field crops; none are sent");
            return;
        };
        // The enrolment that was refused, and when. In memory only.
        let mut refused: Option<(u64, Instant)> = None;
        while let Some(crop) = queue.recv().await {
            let enrolment = crop.enrolment;
            let current = || self.enrolment() == Some(enrolment);
            if !current()
                || refused.is_some_and(|(e, at)| e == enrolment && at.elapsed() < REFUSED_FOR)
            {
                continue;
            }
            let Some(jpeg) = encode(&crop, MAX_JPEG_BYTES) else {
                debug!("alpr: a field crop that makes no small JPEG was dropped");
                continue;
            };
            let Some(issuer) = self.issuer() else {
                continue;
            };
            // Random, so that the id says nothing of the crop or its time.
            let id = uuid::Uuid::new_v4().to_string();
            // The errors here and below quote URLs and bodies: never logged.
            let sas = match issuer.issue_crop_put(&id).await {
                Ok(sas) => sas,
                Err(e) => {
                    refused = Some((enrolment, Instant::now()));
                    info!(
                        unreachable = matches!(e, BackendError::Unreachable(_)),
                        "alpr: no upload URL for field crops; asking again in an hour"
                    );
                    continue;
                }
            };
            if !current() {
                continue;
            }
            if put_jpeg_to_sas(&blobs, &sas.url, &jpeg).await.is_err() {
                debug!("alpr: a field crop was not uploaded and is dropped");
            }
        }
    }
}

/// The client crops are uploaded with. Not the camera client: this one checks
/// the server's certificate.
pub fn blob_client() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder().timeout(UPLOAD_TIMEOUT).build()
}

/// The crop as a JPEG of at most `max_bytes`.
pub fn encode(crop: &Crop, max_bytes: usize) -> Option<Vec<u8>> {
    [90, 60]
        .into_iter()
        .filter_map(|quality| encode_rgb24(&crop.rgb, crop.width, crop.height, quality).ok())
        .find(|jpeg| jpeg.len() <= max_bytes)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeSet;

    use wiremock::matchers::any;
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    use super::*;
    use crate::alpr_worker::tests::{keys, until};

    /// The signature of every upload URL [`grant`] gives.
    pub(crate) const SIGNATURE: &str = "SUPERSECRETSIGNATURE";
    const LIMIT: usize = 30_000;

    /// A gateway and a blob store in one local server, and what it was sent.
    pub(crate) struct Cloud {
        server: MockServer,
        seen: Arc<Mutex<Vec<Request>>>,
    }

    impl Cloud {
        /// `answer` gets the server's address, how many requests of the same
        /// method came before, and the request.
        pub(crate) async fn start(
            answer: impl Fn(&str, usize, &Request) -> ResponseTemplate + Send + Sync + 'static,
        ) -> Self {
            let server = MockServer::start().await;
            let seen = Arc::<Mutex<Vec<Request>>>::default();
            let (base, log) = (server.uri(), seen.clone());
            Mock::given(any())
                .respond_with(move |req: &Request| {
                    let before = {
                        let mut seen = log.lock();
                        seen.push(req.clone());
                        seen.iter().filter(|r| r.method == req.method).count() - 1
                    };
                    answer(&base, before, req)
                })
                .mount(&server)
                .await;
            Self { server, seen }
        }

        pub(crate) fn uri(&self) -> String {
            self.server.uri()
        }

        pub(crate) fn issuer(&self) -> GatewaySasIssuer {
            GatewaySasIssuer::new(reqwest::Client::new(), self.uri())
        }

        pub(crate) fn sent(&self, method: &str) -> Vec<Request> {
            let seen = self.seen.lock();
            seen.iter()
                .filter(|r| r.method == method)
                .cloned()
                .collect()
        }

        pub(crate) async fn until_sent(&self, method: &str, n: usize) {
            until(&format!("{method} {n}"), || self.sent(method).len() >= n).await;
        }
    }

    /// Answers a URL request with the URL of a `.{ext}` blob at `base`; a
    /// vehicle image's has its own name.
    fn sign(base: &str, req: &Request, ext: &str) -> ResponseTemplate {
        let body: serde_json::Value = req.body_json().unwrap();
        let class = if body["blob"] == "vehicle" {
            "-vehicle"
        } else {
            ""
        };
        let url = format!("{base}/crops/{}{class}.{ext}", crop_id(req));
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "url": format!("{url}?sv=fake&sig={SIGNATURE}"),
            "blob_url_unsigned": url,
            "expires_at": "2030-01-01T00:00:00Z",
            "container": "crops",
            "blob_path": "crops",
        }))
    }

    /// The id a URL request asks for.
    pub(crate) fn crop_id(req: &Request) -> String {
        let body: serde_json::Value = req.body_json().unwrap();
        body["edge_clip_id"].as_str().unwrap().to_string()
    }

    /// Grants every URL and takes every upload.
    pub(crate) fn grant(base: &str, _before: usize, req: &Request) -> ResponseTemplate {
        if req.method == "PUT" {
            return ResponseTemplate::new(201);
        }
        sign(base, req, "jpg")
    }

    /// A crop of noise, the pixels a JPEG holds worst.
    fn noise(width: u32, height: u32, enrolment: u64) -> Crop {
        let mut x = 1u32;
        let rgb = (0..width * height * 3)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                x as u8
            })
            .collect();
        Crop {
            rgb,
            width,
            height,
            enrolment,
        }
    }

    /// The width and height of an uploaded JPEG.
    pub(crate) fn size(put: &Request) -> (u32, u32) {
        use image::GenericImageView;
        image::load_from_memory_with_format(&put.body, image::ImageFormat::Jpeg)
            .unwrap()
            .dimensions()
    }

    /// The field crops of an enrolled box, whose queue is not read yet.
    struct Rig {
        crops: Arc<FieldCrops>,
        keys: Arc<PlateKeyStore>,
        queue: Option<mpsc::Receiver<Crop>>,
        _dir: tempfile::TempDir,
    }

    impl Rig {
        fn new(issuer: Option<GatewaySasIssuer>) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let keys = keys(dir.path(), false);
            let (crops, queue) = FieldCrops::new(keys.clone());
            if let Some(issuer) = issuer {
                crops.install(issuer);
            }
            Self {
                crops,
                keys,
                queue: Some(queue),
                _dir: dir,
            }
        }

        fn running(issuer: Option<GatewaySasIssuer>) -> Self {
            let mut rig = Self::new(issuer);
            rig.run();
            rig
        }

        fn run(&mut self) {
            tokio::spawn(self.crops.clone().run(self.queue.take().unwrap()));
        }

        /// Offers a small crop `width` pixels wide of the enrolment now.
        fn offer(&self, width: u32) {
            let enrolment = self.crops.enrolment().expect("an enrolment");
            self.crops.offer(noise(width, 16, enrolment));
        }

        /// The sender has taken every crop, so it is done with all but the
        /// last one.
        async fn until_taken(&self) {
            until("the crops to be taken", || {
                self.crops.tx.capacity() == QUEUE_CROPS
            })
            .await;
        }

        /// The box joins its next enrolment.
        fn enrol_again(&self) {
            self.keys.remove().unwrap();
            self.keys.begin_enrolment(chrono::Utc::now());
        }
    }

    /// Lets paused time go by between two requests; a request on its way
    /// would time out.
    async fn pass(time: Duration) {
        tokio::time::pause();
        tokio::time::advance(time).await;
        tokio::time::resume();
    }

    #[tokio::test]
    async fn a_granted_crop_is_put_once_as_a_small_jpeg_of_its_own_size() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::running(Some(cloud.issuer()));
        let small = noise(40, 20, 0);
        let large = noise(160, 120, 0);
        let encoded = |c: &Crop, q| encode_rgb24(&c.rgb, c.width, c.height, q).unwrap();
        assert!(encoded(&large, 90).len() > LIMIT && encoded(&large, 60).len() <= LIMIT);
        let want = [encoded(&small, 90), encoded(&large, 60)];
        rig.crops.offer(small);
        rig.crops.offer(large);
        rig.offer(8);
        cloud.until_sent("PUT", 3).await;
        let (posts, puts) = (cloud.sent("POST"), cloud.sent("PUT"));
        assert_eq!((posts.len(), puts.len()), (3, 3));
        for (post, put) in posts.iter().zip(&puts) {
            assert_eq!(put.url.path(), format!("/crops/{}.jpg", crop_id(post)));
            assert_eq!(put.headers["x-ms-blob-type"], "BlockBlob");
            assert_eq!(put.headers["content-type"], "image/jpeg");
            assert!(put.body.len() <= LIMIT);
        }
        assert_eq!([size(&puts[0]), size(&puts[1])], [(40, 20), (160, 120)]);
        assert!(puts[0].body == want[0] && puts[1].body == want[1]);
    }

    #[tokio::test]
    async fn a_crop_too_large_at_both_qualities_is_not_asked_for() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::running(Some(cloud.issuer()));
        let huge = noise(400, 300, 0);
        assert!(encode_rgb24(&huge.rgb, 400, 300, 60).unwrap().len() > LIMIT);
        rig.crops.offer(huge);
        rig.offer(8);
        cloud.until_sent("PUT", 1).await;
        assert_eq!(cloud.sent("POST").len(), 1);
        assert_eq!(size(&cloud.sent("PUT")[0]).0, 8);
    }

    /// A gateway that takes connections and closes them unanswered.
    async fn hangs_up() -> (GatewaySasIssuer, Arc<AtomicU64>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::<AtomicU64>::default();
        let count = calls.clone();
        tokio::spawn(async move {
            while listener.accept().await.is_ok() {
                count.fetch_add(1, Ordering::SeqCst);
            }
        });
        (GatewaySasIssuer::new(reqwest::Client::new(), url), calls)
    }

    #[tokio::test]
    async fn after_a_refusal_the_gateway_is_asked_again_in_an_hour_and_not_before() {
        type Answer = fn(&str, usize, &Request) -> ResponseTemplate;
        let answers: [(&str, Option<Answer>); 4] = [
            ("403", Some(|_, _, _| ResponseTemplate::new(403))),
            (
                "500",
                Some(|_, _, _| ResponseTemplate::new(500).set_body_string("an error")),
            ),
            (
                "a clip URL",
                Some(|base, before, req| match req.method.as_str() {
                    "POST" => sign(base, req, "mp4"),
                    _ => grant(base, before, req),
                }),
            ),
            ("unreachable", None),
        ];
        for (name, answer) in answers {
            let cloud = Cloud::start(answer.unwrap_or(grant)).await;
            let (issuer, calls) = hangs_up().await;
            let rig = Rig::running(Some(answer.map_or(issuer, |_| cloud.issuer())));
            let asked = || cloud.sent("POST").len() + calls.load(Ordering::SeqCst) as usize;
            rig.offer(8);
            for minutes in [0, 30, 29] {
                pass(Duration::from_secs(60 * minutes)).await;
                // Two: the last one taken may still be in work.
                for _ in 0..2 {
                    rig.offer(8);
                    rig.until_taken().await;
                }
                assert_eq!(asked(), 1, "{name}");
            }
            pass(Duration::from_secs(60 * 2)).await;
            rig.offer(8);
            until(name, || asked() > 1).await;
            // The hour starts again.
            for _ in 0..2 {
                rig.offer(8);
                rig.until_taken().await;
            }
            assert_eq!(asked(), 2, "{name}");
            assert_eq!(cloud.sent("PUT").len(), 0, "{name}");
        }
    }

    #[tokio::test]
    async fn a_failed_upload_drops_that_crop_only() {
        let cloud = Cloud::start(|base, before, req| {
            if req.method == "PUT" && before == 0 {
                return ResponseTemplate::new(500);
            }
            grant(base, before, req)
        })
        .await;
        let rig = Rig::running(Some(cloud.issuer()));
        rig.offer(8);
        rig.offer(9);
        cloud.until_sent("PUT", 2).await;
        let widths: Vec<_> = cloud.sent("PUT").iter().map(|p| size(p).0).collect();
        assert_eq!(widths, [8, 9]);
        assert_eq!(cloud.sent("POST").len(), 2);
    }

    #[tokio::test]
    async fn a_url_request_names_a_random_id_and_nothing_else() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::running(Some(cloud.issuer()));
        rig.offer(8);
        rig.offer(8);
        cloud.until_sent("PUT", 2).await;
        let posts = cloud.sent("POST");
        for post in &posts {
            let body: serde_json::Value = post.body_json().unwrap();
            let names: BTreeSet<_> = body.as_object().unwrap().keys().cloned().collect();
            assert_eq!(
                names,
                ["blob", "edge_clip_id", "kind"].map(Into::into).into()
            );
            assert_eq!(
                (&body["kind"], &body["blob"]),
                (&"put".into(), &"crop".into())
            );
            let id = uuid::Uuid::parse_str(&crop_id(post)).unwrap();
            assert_eq!(id.get_version(), Some(uuid::Version::Random));
        }
        assert_ne!(crop_id(&posts[0]), crop_id(&posts[1]));
        assert_eq!(cloud.sent("PUT")[0].body, cloud.sent("PUT")[1].body);
    }

    /// The marker and payload of each segment before the image data.
    fn segments(jpeg: &[u8]) -> Vec<(u8, &[u8])> {
        assert_eq!(jpeg[..2], [0xFF, 0xD8]);
        let (mut at, mut found) = (2, Vec::new());
        loop {
            assert_eq!(jpeg[at], 0xFF);
            let marker = jpeg[at + 1];
            let len = usize::from(u16::from_be_bytes([jpeg[at + 2], jpeg[at + 3]]));
            if marker == 0xDA {
                return found;
            }
            found.push((marker, &jpeg[at + 4..at + 2 + len]));
            at += 2 + len;
        }
    }

    #[tokio::test]
    async fn an_uploaded_jpeg_carries_no_metadata() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::running(Some(cloud.issuer()));
        rig.offer(8);
        cloud.until_sent("PUT", 1).await;
        let put = &cloud.sent("PUT")[0];
        let notes: Vec<_> = segments(&put.body)
            .into_iter()
            .filter(|(marker, _)| matches!(marker, 0xE0..=0xEF | 0xFE))
            .collect();
        let [(0xE0, jfif)] = notes[..] else {
            panic!("not one APP0 alone: {notes:?}");
        };
        // The plain header: its name, and no thumbnail.
        assert!(jfif.len() == 14 && jfif.starts_with(b"JFIF\0") && jfif.ends_with(&[0, 0]));
    }

    #[tokio::test]
    async fn crops_waiting_when_the_enrolment_ends_are_not_sent_under_the_next() {
        let cloud = Cloud::start(grant).await;
        let mut rig = Rig::new(Some(cloud.issuer()));
        rig.offer(8);
        rig.offer(8);
        rig.keys.remove().unwrap();
        assert_eq!(rig.crops.enrolment(), None);
        rig.run();
        rig.until_taken().await;
        rig.keys.begin_enrolment(chrono::Utc::now());
        rig.offer(8);
        // Of the ended enrolment, but met only on the next one.
        rig.crops.offer(noise(8, 16, 0));
        rig.offer(9);
        cloud.until_sent("PUT", 2).await;
        let widths: Vec<_> = cloud.sent("PUT").iter().map(|p| size(p).0).collect();
        assert_eq!(widths, [8, 9]);
        assert_eq!(cloud.sent("POST").len(), 2);
    }

    #[tokio::test]
    async fn without_an_issuer_nothing_is_kept_or_sent() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::running(None);
        assert_eq!(rig.crops.enrolment(), None);
        rig.crops.offer(noise(8, 16, 0));
        rig.until_taken().await;
        rig.crops.install(cloud.issuer());
        rig.offer(9);
        cloud.until_sent("PUT", 1).await;
        assert_eq!(cloud.sent("POST").len(), 1);
        assert_eq!(size(&cloud.sent("PUT")[0]).0, 9);
    }

    #[tokio::test]
    async fn a_refusal_ends_with_its_enrolment() {
        let cloud = Cloud::start(|base, before, req| {
            if before == 0 && req.method == "POST" {
                return ResponseTemplate::new(403);
            }
            grant(base, before, req)
        })
        .await;
        let rig = Rig::running(Some(cloud.issuer()));
        rig.offer(8);
        rig.offer(8);
        rig.until_taken().await;
        assert_eq!(cloud.sent("POST").len(), 1);
        rig.enrol_again();
        rig.offer(9);
        cloud.until_sent("PUT", 1).await;
        assert_eq!(cloud.sent("POST").len(), 2);
        assert_eq!(size(&cloud.sent("PUT")[0]).0, 9);
    }

    #[tokio::test]
    async fn a_crop_whose_enrolment_ends_during_the_url_request_is_not_uploaded() {
        let ending = Arc::<Mutex<Option<Arc<PlateKeyStore>>>>::default();
        let keys = ending.clone();
        let cloud = Cloud::start(move |base, before, req| {
            if let Some(keys) = keys.lock().take() {
                keys.remove().unwrap();
                keys.begin_enrolment(chrono::Utc::now());
            }
            grant(base, before, req)
        })
        .await;
        let rig = Rig::running(Some(cloud.issuer()));
        *ending.lock() = Some(rig.keys.clone());
        rig.offer(8);
        cloud.until_sent("POST", 1).await;
        rig.offer(9);
        cloud.until_sent("PUT", 1).await;
        assert_eq!(cloud.sent("POST").len(), 2);
        assert_eq!(size(&cloud.sent("PUT")[0]).0, 9);
    }

    #[tokio::test]
    async fn a_full_queue_drops_the_crop_and_counts_it() {
        let cloud = Cloud::start(grant).await;
        let mut rig = Rig::new(Some(cloud.issuer()));
        for _ in 0..QUEUE_CROPS + 3 {
            rig.offer(8);
        }
        assert_eq!(rig.crops.crops_dropped(), 3);
        rig.run();
        cloud.until_sent("PUT", QUEUE_CROPS).await;
        rig.offer(9);
        cloud.until_sent("PUT", QUEUE_CROPS + 1).await;
        assert_eq!(size(&cloud.sent("PUT")[QUEUE_CROPS]).0, 9);
    }

    /// The camera client takes any certificate; the crop's own must not.
    #[tokio::test]
    async fn a_blob_store_without_a_valid_certificate_gets_no_crop() {
        crate::tls::install_default_crypto_provider();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let config = crate::tls::load_rustls_config_from_pems(
            cert.pem().as_bytes(),
            key.serialize_pem().as_bytes(),
        )
        .await
        .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let blobs = format!(
            "https://localhost:{}",
            listener.local_addr().unwrap().port()
        );
        let puts = Arc::<AtomicU64>::default();
        let count = puts.clone();
        let app = axum::Router::new().fallback(move || async move {
            count.fetch_add(1, Ordering::SeqCst);
        });
        tokio::spawn(axum_server::from_tcp_rustls(listener, config).serve(app.into_make_service()));
        crate::discovery::onvif_snapshot::put_snapshot_to_sas(&format!("{blobs}/x.jpg"), b"x")
            .await
            .expect("the server takes an upload from a client that skips the check");
        let cloud = Cloud::start(move |base, before, req| match before {
            0 if req.method == "POST" => sign(&blobs, req, "jpg"),
            _ => grant(base, before, req),
        })
        .await;
        let rig = Rig::running(Some(cloud.issuer()));
        rig.offer(8);
        rig.offer(9);
        cloud.until_sent("PUT", 1).await;
        assert_eq!(size(&cloud.sent("PUT")[0]).0, 9);
        assert_eq!(puts.load(Ordering::SeqCst), 1);
    }
}
