//! SPEC-254: plate crops. One small JPEG of a live camera's plate, and one of
//! the vehicle on the same frame, leave the box under the id of their sighting,
//! each for a blob the cloud names, once the cloud said that it stored that
//! sighting's final and that it takes plate crops.
//!
//! The plate worker hands a crop over at the final, its vehicle image with it,
//! and the plate uplink says what the cloud answered for the sighting. The
//! sighting id and the pixels are all that leaves: no text, token, camera or
//! time goes with them. Crops live in memory only, at most [`MAX_HELD`] and none
//! past [`HELD_FOR`]. Each image gets one try, whatever becomes of the other: in
//! an outage it is gone. Once an upload of a sighting began, no image of a
//! later final of it is sent, so that the two in the cloud are always of one
//! moment. A cloud that does not know vehicle images refuses their
//! upload URL. Logs carry fixed texts and totals only.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexus_cloud_client::{cloud_capabilities, TunnelOutbox};
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::discovery::onvif_snapshot::put_jpeg_to_sas;
use crate::field_crops::{blob_client, FieldCrops};

/// Crops held, those that wait for their upload included.
const MAX_HELD: usize = 64;
/// How long a crop is held, its upload included.
const HELD_FOR: Duration = Duration::from_secs(15 * 60);
/// Sightings remembered as sent: far more than a box reads in the minutes in
/// which one can be reopened.
const MAX_SENT: usize = 4096;

/// One image of a sighting, cut from the frame its plate was read on. No
/// `Debug`: nothing may print it.
pub enum Jpeg {
    Plate(Vec<u8>),
    Vehicle(Vec<u8>),
}

/// No `Debug`: nothing may print it.
struct Held {
    id: String,
    /// Of the final it was handed over at.
    revision: u64,
    jpegs: Vec<Jpeg>,
    since: Instant,
    /// The [`FieldCrops::enrolment`] it was cut under.
    enrolment: u64,
    /// The cloud stored its sighting: it waits for its upload.
    stored: bool,
}

impl Held {
    /// Whether the cloud's answer for the sighting's final of `revision` is
    /// about this crop. One for an earlier final can come after a later crop.
    fn is_of(&self, sighting_id: &str, revision: u64) -> bool {
        self.id == sighting_id && self.revision <= revision
    }
}

/// Shared by the plate worker, which hands crops over, the plate uplink, which
/// settles them, and the sender ([`Self::run`]).
pub struct PlateCrops {
    /// Its issuer and its enrolment serve both kinds of crop.
    field: Arc<FieldCrops>,
    /// Oldest first.
    held: Mutex<VecDeque<Held>>,
    /// The sightings of which an upload began, oldest first.
    sent: Mutex<VecDeque<String>>,
    /// A held crop's sighting was stored.
    wake: Notify,
    /// Images, of either kind.
    dropped: AtomicU64,
}

impl PlateCrops {
    pub fn new(field: Arc<FieldCrops>) -> Arc<Self> {
        Arc::new(Self {
            field,
            held: Mutex::default(),
            sent: Mutex::default(),
            wake: Notify::new(),
            dropped: AtomicU64::new(0),
        })
    }

    /// Holds the images of a sighting, over those held for the same sighting;
    /// never waits. A full holder drops its oldest: then the count of all
    /// images dropped, for the caller to log.
    pub fn hold(
        &self,
        sighting_id: String,
        revision: u64,
        jpegs: Vec<Jpeg>,
        enrolment: u64,
    ) -> Option<u64> {
        let mut held = self.held.lock();
        held.retain(|h| h.id != sighting_id);
        let oldest = (held.len() >= MAX_HELD).then(|| held.pop_front()).flatten();
        held.push_back(Held {
            id: sighting_id,
            revision,
            jpegs,
            since: Instant::now(),
            enrolment,
            stored: false,
        });
        oldest.map(|h| self.count_dropped(h.jpegs.len()))
    }

    /// The cloud stored the sighting's final: its crop, if held, is sent.
    pub fn stored(&self, sighting_id: &str, revision: u64) {
        let mut held = self.held.lock();
        if let Some(crop) = held.iter_mut().find(|h| h.is_of(sighting_id, revision)) {
            crop.stored = true;
            self.wake.notify_one();
        }
    }

    /// The cloud takes no crop of the sighting: the one held is dropped.
    pub fn discard(&self, sighting_id: &str, revision: u64) {
        let found = {
            let mut held = self.held.lock();
            let at = held.iter().position(|h| h.is_of(sighting_id, revision));
            at.and_then(|at| held.remove(at))
        };
        if let Some(crop) = found {
            let total = self.count_dropped(crop.jpegs.len());
            debug!(
                total,
                "alpr: a plate crop the cloud does not take was dropped"
            );
        }
    }

    /// Sends the crops of stored sightings, one at a time, and drops those held
    /// too long, for as long as the engine runs.
    pub async fn run(self: Arc<Self>, outbox: Arc<TunnelOutbox>) {
        // Side by side: an upload that hangs keeps no other crop in memory.
        tokio::join!(self.expire(), self.send_stored(&outbox));
    }

    async fn expire(&self) {
        loop {
            // A crop held after this look expires after the wake, too.
            let next = self.drop_expired();
            tokio::time::sleep_until(next).await;
        }
    }

    /// Drops the crops held too long; when the next one is, at the earliest.
    fn drop_expired(&self) -> Instant {
        let now = Instant::now();
        let (expired, oldest) = {
            let mut held = self.held.lock();
            let expired = held.partition_point(|h| now - h.since >= HELD_FOR);
            let expired: usize = held.drain(..expired).map(|h| h.jpegs.len()).sum();
            (expired, held.front().map(|h| h.since))
        };
        if expired > 0 {
            let total = self.count_dropped(expired);
            debug!(total, "alpr: plate crops held too long were dropped");
        }
        oldest.unwrap_or(now) + HELD_FOR
    }

    async fn send_stored(&self, outbox: &TunnelOutbox) {
        let Ok(blobs) = blob_client() else {
            warn!("alpr: no HTTP client for plate crops; none are sent");
            return;
        };
        loop {
            let Some(crop) = self.take_stored() else {
                self.wake.notified().await;
                continue;
            };
            if self.sent.lock().contains(&crop.id) {
                let total = self.count_dropped(crop.jpegs.len());
                debug!(
                    total,
                    "alpr: later images of a sighting already sent were dropped"
                );
                continue;
            }
            // Side by side: one that hangs does not use up the other's time.
            futures::future::join_all(crop.jpegs.iter().map(|jpeg| async {
                let sent = self.send(outbox, &blobs, &crop, jpeg);
                if tokio::time::timeout_at(crop.since + HELD_FOR, sent).await != Ok(true) {
                    let total = self.count_dropped(1);
                    debug!(
                        total,
                        "alpr: a plate or vehicle image was not uploaded and is dropped"
                    );
                }
            }))
            .await;
        }
    }

    fn take_stored(&self) -> Option<Held> {
        self.drop_expired();
        let mut held = self.held.lock();
        let at = held.iter().position(|h| h.stored)?;
        held.remove(at)
    }

    /// One try. Its errors quote URLs and bodies, so they end here.
    async fn send(
        &self,
        outbox: &TunnelOutbox,
        blobs: &reqwest::Client,
        crop: &Held,
        jpeg: &Jpeg,
    ) -> bool {
        let current = || self.field.enrolment() == Some(crop.enrolment);
        let Some(issuer) = self.field.issuer().filter(|_| current()) else {
            return false;
        };
        // Asked here and not at the ack: the tunnel may have reconnected since.
        if !outbox.supports(cloud_capabilities::ALERT_PLATE_SIGHTING_ID) {
            return false;
        }
        let (sas, jpeg) = match jpeg {
            Jpeg::Plate(jpeg) => (issuer.issue_plate_put(&crop.id).await, jpeg),
            Jpeg::Vehicle(jpeg) => (issuer.issue_vehicle_put(&crop.id).await, jpeg),
        };
        let Ok(sas) = sas else {
            return false;
        };
        if !current() {
            return false;
        }
        self.remember_sent(&crop.id);
        put_jpeg_to_sas(blobs, &sas.url, jpeg).await.is_ok()
    }

    /// Called before the upload, which can land although it seems to fail.
    fn remember_sent(&self, id: &str) {
        let mut sent = self.sent.lock();
        if !sent.iter().any(|s| s == id) {
            if sent.len() >= MAX_SENT {
                sent.pop_front();
            }
            sent.push_back(id.to_string());
        }
    }

    /// The count of all images dropped, these `n` included.
    fn count_dropped(&self, n: usize) -> u64 {
        self.dropped.fetch_add(n as u64, Ordering::Relaxed) + n as u64
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use wiremock::{Request, ResponseTemplate};

    use super::*;
    use crate::alpr_worker::tests::{keys, until};
    use crate::field_crops::tests::{crop_id, grant, Cloud};
    use crate::plate_key::PlateKeyStore;

    /// The sighting id of each held crop, oldest first, and whether it waits
    /// for its upload.
    pub(crate) fn held(crops: &PlateCrops) -> Vec<(String, bool)> {
        let held = crops.held.lock();
        held.iter().map(|h| (h.id.clone(), h.stored)).collect()
    }

    /// The class and bytes of each image held for `id`.
    pub(crate) fn images(crops: &PlateCrops, id: &str) -> Vec<(&'static str, Vec<u8>)> {
        let held = crops.held.lock();
        let of = held.iter().filter(|h| h.id == id);
        of.flat_map(|h| &h.jpegs)
            .map(|jpeg| match jpeg {
                Jpeg::Plate(jpeg) => ("plate", jpeg.clone()),
                Jpeg::Vehicle(jpeg) => ("vehicle", jpeg.clone()),
            })
            .collect()
    }

    pub(crate) fn dropped(crops: &PlateCrops) -> u64 {
        crops.dropped.load(Ordering::Relaxed)
    }

    /// Plate crops for a test that looks at none: no issuer and no sender.
    pub(crate) fn unused(keys: &Arc<PlateKeyStore>) -> Arc<PlateCrops> {
        PlateCrops::new(FieldCrops::new(keys.clone()).0)
    }

    /// The outbox of a tunnel whose cloud said that it takes plate crops.
    pub(crate) fn takes_crops() -> Arc<TunnelOutbox> {
        let outbox = Arc::new(TunnelOutbox::new());
        outbox.update_caps(Some(&["alert_plate_sighting_id".to_string()]));
        outbox
    }

    /// The plate crops of an enrolled box.
    struct Rig {
        crops: Arc<PlateCrops>,
        /// Of a cloud that takes plate crops, until a test says otherwise.
        outbox: Arc<TunnelOutbox>,
        keys: Arc<PlateKeyStore>,
        _dir: tempfile::TempDir,
    }

    impl Rig {
        /// With no sender yet.
        fn new(cloud: &Cloud) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let keys = keys(dir.path(), false);
            let (field, _) = FieldCrops::new(keys.clone());
            field.install(cloud.issuer());
            Self {
                crops: PlateCrops::new(field),
                outbox: takes_crops(),
                keys,
                _dir: dir,
            }
        }

        fn running(cloud: &Cloud) -> Self {
            let rig = Self::new(cloud);
            rig.run();
            rig
        }

        fn run(&self) {
            tokio::spawn(self.crops.clone().run(self.outbox.clone()));
        }

        /// Hands over the crop of `id` under the enrolment now.
        fn hold(&self, id: &str) -> Option<u64> {
            let enrolment = self.crops.field.enrolment().expect("an enrolment");
            let plate = vec![Jpeg::Plate(jpeg(id))];
            self.crops.hold(id.into(), 2, plate, enrolment)
        }

        /// The same with a vehicle image beside it.
        fn hold_both(&self, id: &str) -> Option<u64> {
            let enrolment = self.crops.field.enrolment().expect("an enrolment");
            let both = vec![Jpeg::Plate(jpeg(id)), Jpeg::Vehicle(vehicle_jpeg(id))];
            self.crops.hold(id.into(), 2, both, enrolment)
        }

        /// The same for a sighting the cloud then stored.
        fn hold_stored(&self, id: &str) {
            self.hold(id);
            self.crops.stored(id, 2);
        }
    }

    /// What is held as the JPEG of `id`; its bytes are not looked at.
    fn jpeg(id: &str) -> Vec<u8> {
        format!("the jpeg of {id}").into_bytes()
    }

    fn vehicle_jpeg(id: &str) -> Vec<u8> {
        format!("the vehicle jpeg of {id}").into_bytes()
    }

    /// The path and body of each upload, in the order of the paths.
    fn uploads(cloud: &Cloud) -> Vec<(String, Vec<u8>)> {
        let puts = cloud.sent("PUT").into_iter();
        let mut puts: Vec<_> = puts.map(|p| (p.url.path().to_string(), p.body)).collect();
        puts.sort();
        puts
    }

    fn ids(reqs: &[Request]) -> Vec<String> {
        reqs.iter().map(crop_id).collect()
    }

    #[tokio::test]
    async fn a_crop_is_uploaded_once_under_its_sighting_id_when_it_was_stored() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::new(&cloud);
        for id in ["a", "b", "c"] {
            rig.hold(id);
        }
        rig.crops.stored("c", 2);
        rig.crops.stored("b", 2);
        rig.run();
        cloud.until_sent("PUT", 2).await;
        assert_eq!(held(&rig.crops), [("a".to_string(), false)]);
        // Said again, by the ack of a row that was sent again.
        rig.crops.stored("c", 2);
        rig.crops.stored("a", 2);
        cloud.until_sent("PUT", 3).await;
        let (posts, puts) = (cloud.sent("POST"), cloud.sent("PUT"));
        assert_eq!((posts.len(), puts.len()), (3, 3));
        // Of those stored, the one held longest goes first.
        for ((post, put), id) in posts.iter().zip(&puts).zip(["b", "c", "a"]) {
            let body: serde_json::Value = post.body_json().unwrap();
            let want = serde_json::json!({"edge_clip_id": id, "kind": "put", "blob": "plate"});
            assert_eq!(body, want);
            assert_eq!(put.url.path(), format!("/crops/{id}.jpg"));
            assert_eq!(put.headers["content-type"], "image/jpeg");
            assert!(put.body == jpeg(id));
        }
        assert_eq!((held(&rig.crops), dropped(&rig.crops)), (vec![], 0));
    }

    #[tokio::test]
    async fn both_images_of_a_sighting_are_uploaded_once_each_in_their_own_class() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::running(&cloud);
        rig.hold_both("a");
        rig.crops.stored("a", 2);
        cloud.until_sent("PUT", 2).await;
        // Said again: both are gone, and the next one's follow alone.
        rig.crops.stored("a", 2);
        rig.hold_stored("b");
        cloud.until_sent("PUT", 3).await;
        let mut asked: Vec<serde_json::Value> = cloud
            .sent("POST")
            .iter()
            .map(|post| post.body_json().unwrap())
            .collect();
        asked.sort_by_key(ToString::to_string);
        let want = [("plate", "a"), ("plate", "b"), ("vehicle", "a")];
        let want =
            want.map(|(c, id)| serde_json::json!({"edge_clip_id": id, "kind": "put", "blob": c}));
        assert_eq!(asked, want);
        assert_eq!(
            uploads(&cloud),
            [
                ("/crops/a-vehicle.jpg".to_string(), vehicle_jpeg("a")),
                ("/crops/a.jpg".to_string(), jpeg("a")),
                ("/crops/b.jpg".to_string(), jpeg("b")),
            ]
        );
        assert_eq!((held(&rig.crops), dropped(&rig.crops)), (vec![], 0));
    }

    /// A refusal is also what a cloud without the vehicle class answers.
    #[tokio::test]
    async fn one_image_that_fails_or_hangs_does_not_stop_the_other() {
        const PLATE: &str = "/crops/a.jpg";
        const VEHICLE: &str = "/crops/a-vehicle.jpg";
        for (failing, other) in [(PLATE, VEHICLE), (VEHICLE, PLATE)] {
            for (method, hangs) in [
                ("POST", false),
                ("PUT", false),
                ("POST", true),
                ("PUT", true),
            ] {
                let cloud = Cloud::start(move |base, before, req| {
                    let answer = grant(base, before, req);
                    let path = if req.method == "POST" {
                        let body: serde_json::Value = req.body_json().unwrap();
                        let vehicle = body["blob"] == "vehicle";
                        let suffix = if vehicle { "-vehicle" } else { "" };
                        format!("/crops/{}{suffix}.jpg", crop_id(req))
                    } else {
                        req.url.path().to_string()
                    };
                    if req.method != method || path != failing {
                        answer
                    } else if hangs {
                        answer.set_delay(Duration::from_secs(3600))
                    } else {
                        ResponseTemplate::new(403)
                    }
                })
                .await;
                let name = format!("{failing} {method} hangs {hangs}");
                let uploaded = |path: &str| uploads(&cloud).iter().any(|(p, _)| p == path);
                let rig = Rig::running(&cloud);
                rig.hold_both("a");
                rig.crops.stored("a", 2);
                until(&name, || uploaded(other)).await;
                if hangs {
                    continue;
                }
                until(&name, || dropped(&rig.crops) == 1).await;
                rig.hold_stored("b");
                until(&name, || uploaded("/crops/b.jpg")).await;
                // No second try of either.
                assert_eq!(cloud.sent("POST").len(), 3, "{name}");
                assert_eq!(dropped(&rig.crops), 1, "{name}");
            }
        }
    }

    /// Images of a later final would go over the earlier ones, and one that is
    /// missing or fails would leave two moments side by side in the cloud.
    #[tokio::test]
    async fn a_reopened_sighting_whose_images_went_out_sends_no_others() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::running(&cloud);
        rig.hold_both("a");
        rig.crops.stored("a", 2);
        cloud.until_sent("PUT", 2).await;
        let later = vec![Jpeg::Plate(b"later".to_vec())];
        rig.crops.hold("a".into(), 4, later, 0);
        rig.crops.stored("a", 4);
        rig.hold_stored("b");
        cloud.until_sent("PUT", 3).await;
        let paths: Vec<_> = uploads(&cloud).into_iter().map(|(path, _)| path).collect();
        assert_eq!(
            paths,
            ["/crops/a-vehicle.jpg", "/crops/a.jpg", "/crops/b.jpg"]
        );
        assert_eq!(cloud.sent("POST").len(), 3);
        assert_eq!(dropped(&rig.crops), 1);
    }

    #[tokio::test]
    async fn a_reopened_sighting_whose_images_got_no_url_sends_its_later_ones() {
        let cloud = Cloud::start(|base, before, req| {
            if req.method == "POST" && before < 2 {
                return ResponseTemplate::new(503);
            }
            grant(base, before, req)
        })
        .await;
        let rig = Rig::running(&cloud);
        rig.hold_both("a");
        rig.crops.stored("a", 2);
        until("both to be dropped", || dropped(&rig.crops) == 2).await;
        rig.hold_both("a");
        rig.crops.stored("a", 2);
        cloud.until_sent("PUT", 2).await;
        assert_eq!(uploads(&cloud).len(), 2);
    }

    #[tokio::test]
    async fn both_images_of_a_sighting_take_one_of_the_64_places_and_go_together() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::new(&cloud);
        for n in 0..64 {
            assert_eq!(rig.hold_both(&n.to_string()), None);
        }
        assert_eq!(held(&rig.crops).len(), 64);
        // Two images are dropped with the oldest, and with each after it.
        assert_eq!(rig.hold("64"), Some(2));
        rig.crops.discard("1", 2);
        assert_eq!(dropped(&rig.crops), 4);
        rig.crops.discard("64", 2);
        assert_eq!(dropped(&rig.crops), 5);
        tokio::time::pause();
        tokio::time::advance(HELD_FOR).await;
        rig.crops.drop_expired();
        assert_eq!(
            (held(&rig.crops), dropped(&rig.crops)),
            (vec![], 5 + 62 * 2)
        );
    }

    #[tokio::test]
    async fn a_discarded_crop_is_never_asked_for() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::running(&cloud);
        rig.hold("a");
        rig.hold("b");
        rig.crops.discard("a", 2);
        rig.crops.stored("a", 2);
        // Not held: nothing happens.
        rig.crops.discard("x", 2);
        rig.crops.stored("x", 2);
        rig.crops.stored("b", 2);
        cloud.until_sent("PUT", 1).await;
        assert_eq!(ids(&cloud.sent("POST")), ["b"]);
        assert_eq!((held(&rig.crops), dropped(&rig.crops)), (vec![], 1));
    }

    /// The tunnel may have reconnected to another cloud since the ack, while
    /// the crop waited behind another.
    #[tokio::test]
    async fn no_url_is_asked_for_while_the_cloud_does_not_say_it_takes_crops() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::new(&cloud);
        rig.hold_stored("a");
        rig.outbox.update_caps(None);
        rig.run();
        until("the first to be dropped", || dropped(&rig.crops) == 1).await;
        let tags = ["alert_plate_sighting_id".to_string()];
        rig.outbox.update_caps(Some(&tags));
        rig.hold_stored("b");
        cloud.until_sent("PUT", 1).await;
        assert_eq!(ids(&cloud.sent("POST")), ["b"]);
    }

    #[tokio::test]
    async fn a_refused_url_or_a_failed_upload_drops_that_crop_without_another_try() {
        for (method, puts) in [("POST", 1), ("PUT", 2)] {
            let cloud = Cloud::start(move |base, before, req| {
                if req.method == method && before == 0 {
                    return ResponseTemplate::new(403);
                }
                grant(base, before, req)
            })
            .await;
            let rig = Rig::running(&cloud);
            rig.hold_stored("a");
            rig.hold_stored("b");
            cloud.until_sent("PUT", puts).await;
            assert_eq!(ids(&cloud.sent("POST")), ["a", "b"], "{method}");
            assert_eq!(cloud.sent("PUT").len(), puts, "{method}");
            assert!(cloud.sent("PUT")[puts - 1].body == jpeg("b"), "{method}");
            assert_eq!((held(&rig.crops), dropped(&rig.crops)), (vec![], 1));
        }
    }

    #[tokio::test]
    async fn the_65th_crop_drops_the_oldest_one_that_waits_for_its_upload_too() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::new(&cloud);
        rig.hold_stored("0");
        for n in 1..64 {
            assert_eq!(rig.hold(&n.to_string()), None);
        }
        assert_eq!(held(&rig.crops).len(), 64);
        assert_eq!(rig.hold("64"), Some(1));
        assert_eq!(rig.hold("65"), Some(2));
        let left: Vec<_> = held(&rig.crops).into_iter().map(|(id, _)| id).collect();
        let want: Vec<_> = (2..66).map(|n| n.to_string()).collect();
        assert_eq!(left, want);
        assert_eq!(dropped(&rig.crops), 2);
    }

    #[tokio::test]
    async fn a_crop_of_a_held_id_replaces_it_and_waits_for_its_own_ack() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::new(&cloud);
        rig.hold_stored("a");
        rig.hold("b");
        let later = vec![Jpeg::Plate(b"later".to_vec())];
        rig.crops.hold("a".into(), 4, later, 0);
        assert_eq!(
            held(&rig.crops),
            [("b".to_string(), false), ("a".to_string(), false)]
        );
        // The ack of the earlier final came late: stored or not, it is not its.
        rig.crops.stored("a", 2);
        rig.crops.discard("a", 2);
        assert_eq!(held(&rig.crops)[1..], [("a".to_string(), false)]);
        rig.crops.stored("a", 4);
        rig.run();
        cloud.until_sent("PUT", 1).await;
        assert!(cloud.sent("PUT")[0].body == b"later");
    }

    /// A reopened sighting that got no further read has no crop for its next
    /// final, whose row went in the place of the one the crop was cut for.
    #[tokio::test]
    async fn the_ack_of_a_later_final_settles_an_earlier_finals_crop() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::new(&cloud);
        rig.hold("a");
        rig.hold("b");
        rig.crops.stored("a", 4);
        rig.crops.discard("b", 4);
        assert_eq!(held(&rig.crops), [("a".to_string(), true)]);
    }

    /// Nothing is acked, sent or held again: the time alone empties it.
    #[tokio::test]
    async fn a_crop_leaves_memory_after_15_minutes_without_any_traffic() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::running(&cloud);
        tokio::time::pause();
        // The sender looked before anything was held.
        pass(60).await;
        rig.hold("a");
        pass(60).await;
        rig.hold("b");
        let left = || {
            let held = held(&rig.crops).into_iter();
            held.map(|(id, _)| id).collect::<Vec<_>>()
        };
        for (seconds, want) in [(13 * 60 + 59, "ab"), (2, "b"), (58, "b"), (2, "")] {
            pass(seconds).await;
            assert_eq!(left().concat(), want);
        }
        assert_eq!(dropped(&rig.crops), 2);
    }

    /// Lets paused time go by, and the sender see it.
    async fn pass(seconds: u64) {
        tokio::time::advance(std::time::Duration::from_secs(seconds)).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn a_hanging_cloud_keeps_no_crop_past_its_15_minutes() {
        for hanging in ["POST", "PUT"] {
            let cloud = Cloud::start(move |base, before, req| {
                let answer = grant(base, before, req);
                if req.method == hanging && before == 0 {
                    return answer.set_delay(std::time::Duration::from_secs(3600));
                }
                answer
            })
            .await;
            let rig = Rig::running(&cloud);
            rig.hold_stored("a");
            cloud.until_sent(hanging, 1).await;
            rig.hold_stored("b");
            assert_eq!(held(&rig.crops), [("b".to_string(), true)]);
            tokio::time::pause();
            // At once: the client's own time is up too, and "b" would be next.
            tokio::time::advance(HELD_FOR).await;
            tokio::time::resume();
            until("both to be dropped", || dropped(&rig.crops) == 2).await;
            assert_eq!(held(&rig.crops), []);
            rig.hold_stored("c");
            until("the next crop's upload", || {
                cloud.sent("PUT").iter().any(|p| p.body == jpeg("c"))
            })
            .await;
            assert_eq!(ids(&cloud.sent("POST")), ["a", "c"], "{hanging}");
        }
    }

    #[tokio::test]
    async fn a_crop_of_an_ended_enrolment_is_not_asked_for_and_the_nexts_is() {
        let cloud = Cloud::start(grant).await;
        let rig = Rig::running(&cloud);
        rig.hold("a");
        rig.hold("b");
        rig.keys.remove().unwrap();
        rig.crops.stored("a", 2);
        until("the first to be dropped", || dropped(&rig.crops) == 1).await;
        rig.keys.begin_enrolment(chrono::Utc::now());
        rig.crops.stored("b", 2);
        rig.hold_stored("c");
        cloud.until_sent("PUT", 1).await;
        assert_eq!(ids(&cloud.sent("POST")), ["c"]);
        assert_eq!(dropped(&rig.crops), 2);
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
        let rig = Rig::running(&cloud);
        *ending.lock() = Some(rig.keys.clone());
        rig.hold_stored("a");
        until("the next enrolment", || {
            rig.keys.removals() == 1 && rig.keys.takes_keys()
        })
        .await;
        rig.hold_stored("b");
        cloud.until_sent("PUT", 1).await;
        assert_eq!(cloud.sent("PUT")[0].url.path(), "/crops/b.jpg");
        assert_eq!(ids(&cloud.sent("POST")), ["a", "b"]);
        assert_eq!(dropped(&rig.crops), 1);
    }

    #[tokio::test]
    async fn a_blob_store_without_a_valid_certificate_gets_no_plate() {
        crate::tls::install_default_crypto_provider();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let (cert, key) = (cert.pem(), key.serialize_pem());
        let config = crate::tls::load_rustls_config_from_pems(cert.as_bytes(), key.as_bytes())
            .await
            .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let puts = Arc::<AtomicU64>::default();
        let count = puts.clone();
        let app = axum::Router::new().fallback(move || async move {
            count.fetch_add(1, Ordering::SeqCst);
        });
        tokio::spawn(axum_server::from_tcp_rustls(listener, config).serve(app.into_make_service()));
        let blobs = format!("https://localhost:{port}");
        let trusting = reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(cert.as_bytes()).unwrap())
            .build()
            .unwrap();
        put_jpeg_to_sas(&trusting, &format!("{blobs}/x.jpg"), b"x")
            .await
            .expect("the server takes an upload from a client that trusts its certificate");
        let cloud = Cloud::start(move |base, before, req| {
            let base = if before == 0 && req.method == "POST" {
                &blobs
            } else {
                base
            };
            grant(base, before, req)
        })
        .await;
        let rig = Rig::running(&cloud);
        rig.hold_stored("a");
        rig.hold_stored("b");
        cloud.until_sent("PUT", 1).await;
        assert!(cloud.sent("PUT")[0].body == jpeg("b"));
        assert_eq!(puts.load(Ordering::SeqCst), 1);
    }
}
