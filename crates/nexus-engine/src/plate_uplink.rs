//! SPEC-253: the plate uplink. Sends the plate spool to the cloud in batches,
//! one in flight at a time, and deletes what the cloud answered for. As the
//! only sender, and a task that always runs, it also clears the spool of a
//! previous org's rows and prunes it, connected or not, before it sends. It
//! does both for the record of suppressed alerts (SPEC-255) too, which it never
//! sends.
//!
//! It sends only while the cloud advertises `plate_sighting_batch` and the
//! tunnel is up. What the cloud answers for a final also settles the images
//! held for that sighting (SPEC-254), which [`PlateCrops`] uploads in a task of
//! its own. Logs carry counts and the wire's fixed reason words, never a
//! token or a sealed value.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexus_cloud_client::sink::build_plate_sighting_batch_envelope;
use nexus_cloud_client::{cloud_capabilities, TunnelOutbox};
use nexus_cloud_protocol::v1::PlateSightingBatchAckPayload;
use nexus_store::{Store, StoreError};
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::plate_crops::PlateCrops;
use crate::plate_key::PlateKeyStore;

/// The most items the wire takes in one batch.
const BATCH_ROWS: u32 = 32;
/// How long a batch waits for its ack before its rows are sent again.
const ACK_TIMEOUT: Duration = Duration::from_secs(30);
/// The pause between two batches.
const SEND_INTERVAL: Duration = Duration::from_millis(250);
/// The pause after a refused batch: the feature is off for this core.
const REFUSED_BACKOFF: Duration = Duration::from_secs(60);
/// How often an uplink with nothing to do looks again.
const IDLE_POLL: Duration = Duration::from_secs(1);
/// The pause after a store error, so a failing disk sees no tight loop.
const STORE_BACKOFF: Duration = Duration::from_secs(30);
/// How often the spool is pruned.
const PRUNE_EVERY: Duration = Duration::from_secs(60);

/// Shared by the uplink task and the tunnel dispatch, which hands it the acks.
#[derive(Default)]
pub struct PlateUplink {
    /// The envelope id of the last batch, and who waits for its ack. One
    /// slot: one batch is in flight at a time.
    waiter: Mutex<Option<(String, oneshot::Sender<PlateSightingBatchAckPayload>)>>,
    rejected: AtomicU64,
    refused_drops: AtomicU64,
    spool_dropped: AtomicU64,
}

impl PlateUplink {
    /// Sightings the cloud rejected one by one.
    #[cfg_attr(not(test), allow(dead_code))] // read by tests; the count is logged
    pub fn plate_rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }

    /// Spool rows dropped because the cloud refused their batch.
    #[cfg_attr(not(test), allow(dead_code))] // read by tests; the count is logged
    pub fn plate_refused_drops(&self) -> u64 {
        self.refused_drops.load(Ordering::Relaxed)
    }

    /// Spool rows dropped by the prune (age or row cap).
    #[cfg_attr(not(test), allow(dead_code))] // read by tests; the count is logged
    pub fn plate_spool_dropped(&self) -> u64 {
        self.spool_dropped.load(Ordering::Relaxed)
    }

    /// Hands `ack` to the batch sent as envelope `in_reply_to`. `false` when
    /// no batch waits for it (it came too late, say).
    pub fn ack(&self, in_reply_to: &str, ack: PlateSightingBatchAckPayload) -> bool {
        let waiter = self.waiter.lock().take_if(|(id, _)| id == in_reply_to);
        waiter.is_some_and(|(_, tx)| tx.send(ack).is_ok())
    }

    /// Drains the spool for as long as the engine runs. Rows on a box without
    /// a plate key, and rows older than a key's removal, are a previous org's
    /// and are never sent.
    ///
    /// A missing key is noted in the call, not at the first poll: call it
    /// before the tunnel that can install one starts.
    pub fn run(
        self: Arc<Self>,
        store: Arc<Store>,
        outbox: Arc<TunnelOutbox>,
        keys: Arc<PlateKeyStore>,
        crops: Arc<PlateCrops>,
    ) -> impl Future<Output = ()> + Send {
        if keys.current().is_none() {
            keys.taint_spool();
        }
        async move {
            let mut pruned_at = None;
            let mut seen = None;
            loop {
                let pause = match self.keep_up(&store, &keys, &mut pruned_at, &mut seen).await {
                    Ok(clean_at) => {
                        self.send_one(&store, &outbox, &keys, &crops, clean_at)
                            .await
                    }
                    Err(e) => {
                        warn!(error = %e, "plate uplink: spool clear or prune failed; sending nothing");
                        STORE_BACKOFF
                    }
                };
                tokio::time::sleep(pause).await;
            }
        }
    }

    /// Clears and prunes the spool and the suppressed alerts when due. Returns
    /// the removal count up to which the spool is clean.
    ///
    /// The frame loop records a suppressed alert without a look at the key, so
    /// a row can land after the clear of a removal. Hence the rows of ended
    /// enrolments go at the start, at every change of `seen`, the removal count
    /// and whether a key is held, and with every prune.
    async fn keep_up(
        &self,
        store: &Store,
        keys: &PlateKeyStore,
        pruned_at: &mut Option<Instant>,
        seen: &mut Option<(u64, bool)>,
    ) -> Result<u64, StoreError> {
        let removals = keys.removals();
        let now_seen = Some((removals, keys.current().is_some()));
        // Before the spool is called clean, which lets the next key in.
        if *seen != now_seen {
            store
                .keep_plate_suppressions_of(|| keys.enrolment())
                .await?;
        }
        if !keys.spool_is_clean() {
            store.plate_spool_clear().await?;
            keys.spool_cleared(removals);
        }
        *seen = now_seen;
        if pruned_at.is_none_or(|at| at.elapsed() >= PRUNE_EVERY) {
            let now_ms = chrono::Utc::now().timestamp_millis();
            let rows = store.plate_spool_prune(now_ms).await?;
            *pruned_at = Some(Instant::now());
            let old = store.prune_plate_suppressions(now_ms).await.map(drop);
            let ended = store.keep_plate_suppressions_of(|| keys.enrolment()).await;
            // Nothing of it is sent, so the uplink goes on.
            if let Err(e) = old.and(ended) {
                warn!(error = %e, "alpr: old suppressed plate alerts not deleted; will retry");
            }
            if rows > 0 {
                let total = self.spool_dropped.fetch_add(rows, Ordering::Relaxed) + rows;
                warn!(rows, total, "alpr: plate spool rows dropped by age or cap");
            }
        }
        Ok(removals)
    }

    /// Sends the oldest rows as one batch and settles them by its ack.
    /// Returns how long to wait before the next batch.
    async fn send_one(
        &self,
        store: &Store,
        outbox: &TunnelOutbox,
        keys: &PlateKeyStore,
        crops: &PlateCrops,
        clean_at: u64,
    ) -> Duration {
        let ready = || {
            outbox.is_connected()
                && outbox.supports(cloud_capabilities::PLATE_SIGHTING_BATCH)
                && keys.current().is_some()
                && keys.removals() == clean_at
        };
        if !ready() {
            return IDLE_POLL;
        }
        let rows = match store.plate_spool_oldest(BATCH_ROWS).await {
            Ok(rows) => rows,
            Err(e) => {
                warn!(error = %e, "plate uplink: spool read failed");
                return STORE_BACKOFF;
            }
        };
        // Asked again: the tunnel may have reconnected during the read, to a
        // cloud that has not advertised the tag, or to another org's.
        if rows.is_empty() || !ready() {
            return IDLE_POLL;
        }
        let sent: HashMap<String, u64> = rows
            .iter()
            .map(|r| (r.sighting_id.clone(), r.revision))
            .collect();
        let finals: Vec<(String, u64)> = rows
            .iter()
            .filter(|r| r.is_final)
            .map(|r| (r.sighting_id.clone(), r.revision))
            .collect();
        let envelope =
            build_plate_sighting_batch_envelope(rows.into_iter().map(|r| r.item).collect());
        let (tx, rx) = oneshot::channel();
        // Before the send, so a fast ack finds it.
        *self.waiter.lock() = Some((envelope.meta.id.clone(), tx));
        if let Err(e) = outbox.send(envelope).await {
            debug!(error = %e, "plate uplink: batch not sent; will retry");
            return SEND_INTERVAL;
        }
        let Ok(Ok(ack)) = tokio::time::timeout(ACK_TIMEOUT, rx).await else {
            debug!(rows = sent.len(), "plate uplink: no ack; will send again");
            return SEND_INTERVAL;
        };
        settle_crops(crops, &finals, &ack);
        self.settle(store, sent, ack).await
    }

    /// Deletes what the ack settles, each row only at the revision sent.
    async fn settle(
        &self,
        store: &Store,
        sent: HashMap<String, u64>,
        ack: PlateSightingBatchAckPayload,
    ) -> Duration {
        if let Some(reason) = ack.refused {
            // Dropped, not kept: a plate read during a refusal must not
            // arrive later.
            let rows = sent.len() as u64;
            let sent: Vec<_> = sent.into_iter().collect();
            if let Err(e) = store.plate_spool_delete_sent(&sent).await {
                warn!(error = %e, "plate uplink: refused rows not deleted");
                return REFUSED_BACKOFF;
            }
            let total = self.refused_drops.fetch_add(rows, Ordering::Relaxed) + rows;
            warn!(
                rows,
                total, reason, "plate uplink: batch refused, rows dropped"
            );
            return REFUSED_BACKOFF;
        }
        let mut rejected = ack.rejected.unwrap_or_default();
        rejected.retain(|r| sent.contains_key(&r.sighting_id));
        let settled: Vec<_> = ack
            .stored
            .iter()
            .chain(rejected.iter().map(|r| &r.sighting_id))
            .filter_map(|id| Some((id.clone(), *sent.get(id)?)))
            .collect();
        if let Err(e) = store.plate_spool_delete_sent(&settled).await {
            warn!(error = %e, "plate uplink: acked rows not deleted; will send again");
            return STORE_BACKOFF;
        }
        let mut reasons = BTreeMap::<&str, u64>::new();
        for r in &rejected {
            *reasons.entry(&r.reason).or_default() += 1;
        }
        for (reason, rows) in reasons {
            let total = self.rejected.fetch_add(rows, Ordering::Relaxed) + rows;
            warn!(
                rows,
                total, reason, "plate uplink: sightings rejected, rows dropped"
            );
        }
        if settled.is_empty() {
            // The same rows are next: treat it as no ack.
            return ACK_TIMEOUT;
        }
        SEND_INTERVAL
    }
}

/// Lets the crops of the `finals` sent go to the cloud, or drops them, by the
/// ack. One the ack does not name waits for the next: its row is sent again.
fn settle_crops(crops: &PlateCrops, finals: &[(String, u64)], ack: &PlateSightingBatchAckPayload) {
    let rejected = ack.rejected.as_deref().unwrap_or_default();
    for (id, revision) in finals {
        if ack.refused.is_some() || rejected.iter().any(|r| r.sighting_id == *id) {
            crops.discard(id, *revision);
        } else if ack.stored.contains(id) {
            crops.stored(id, *revision);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::alpr_worker::tests::{keys, test_store};
    use crate::plate_crops::tests::{held, unused};
    use crate::plate_list_store::tests::enrolled;
    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use nexus_cloud_client::{TunnelError, TunnelHandle};
    use nexus_cloud_protocol::v1::{Envelope, EnvelopeBody, PlateSighting, PlateSightingRejection};
    use parking_lot::Mutex;

    const TAG: &str = "plate_sighting_batch";

    /// A spooled sighting with fake values.
    pub(crate) fn item(id: &str, revision: u64) -> PlateSighting {
        PlateSighting {
            bbox: vec![1, 2, 3, 4],
            camera_id: 1,
            confidence: 0.5,
            entity_local_id: "e1".into(),
            frame_h: 720,
            frame_w: 1280,
            is_final: true,
            plate_px_width: 90,
            plate_text_sealed_b64: "RkFLRQ==".into(),
            plate_token: "1".repeat(64),
            plate_token_folded: "2".repeat(64),
            recogniser_model: "test-model".into(),
            revision,
            sighting_id: id.into(),
            started_ts: "2026-01-01T00:00:00Z".into(),
            token_key_version: 1,
            ts: "2026-01-01T00:00:01Z".into(),
        }
    }

    /// Records a suppressed alert of the enrolment of [`keys`].
    pub(crate) async fn suppress(store: &Store, event_id: &str) {
        suppress_under(store, event_id, enrolled(1)).await;
    }

    /// Records a suppressed alert with a fake token (SPEC-255).
    async fn suppress_under(store: &Store, event_id: &str, enrolled_at: DateTime<Utc>) {
        store
            .record_plate_suppression(&nexus_store::PlateSuppression {
                event_id: event_id.into(),
                camera_id: 1,
                rule_id: "r-1".into(),
                sighting_id: "s-1".into(),
                plate_token: "1".repeat(64),
                token_key_version: 1,
                list_id: "l-1".into(),
                enrolled_at_ms: enrolled_at.timestamp_millis(),
                created_at_ms: chrono::Utc::now().timestamp_millis(),
            })
            .await
            .unwrap();
    }

    /// The event ids of the suppressed alerts on record.
    pub(crate) async fn suppressed(store: &Store) -> Vec<String> {
        sqlx::query_scalar("SELECT event_id FROM plate_suppressions ORDER BY event_id")
            .fetch_all(store.pool())
            .await
            .unwrap()
    }

    /// Every delete of a suppressed alert's row fails.
    pub(crate) const BREAK_SUPPRESSION_DELETES: &str =
        "CREATE TRIGGER broken BEFORE DELETE ON plate_suppressions
         BEGIN SELECT RAISE(FAIL, 'broken'); END";

    /// One batch as the cloud got it.
    #[derive(Clone)]
    pub(crate) struct Batch {
        pub id: String,
        at: Instant,
        /// `(sighting_id, revision)` of each item.
        pub rows: Vec<(String, u64)>,
    }

    impl Batch {
        pub fn ids(&self) -> Vec<String> {
            self.rows.iter().map(|(id, _)| id.clone()).collect()
        }
    }

    /// Keeps the batches it is sent; the test answers them.
    #[derive(Default)]
    pub(crate) struct FakeCloud {
        sent: Mutex<Vec<Batch>>,
        /// The next send is kept too, but reports an error.
        fail_next: AtomicBool,
    }

    impl FakeCloud {
        pub(crate) fn sent(&self) -> Vec<Batch> {
            self.sent.lock().clone()
        }
    }

    #[async_trait]
    impl TunnelHandle for FakeCloud {
        async fn send(&self, envelope: Envelope) -> Result<(), TunnelError> {
            let EnvelopeBody::PlateSightingBatch(batch) = envelope.body else {
                panic!("the uplink sent another kind");
            };
            self.sent.lock().push(Batch {
                id: envelope.meta.id,
                at: Instant::now(),
                rows: batch
                    .items
                    .into_iter()
                    .map(|i| (i.sighting_id, i.revision))
                    .collect(),
            });
            if self.fail_next.swap(false, Ordering::SeqCst) {
                return Err(TunnelError::BulkQueueFull);
            }
            Ok(())
        }
    }

    pub(crate) fn stored(ids: Vec<String>) -> PlateSightingBatchAckPayload {
        PlateSightingBatchAckPayload {
            refused: None,
            rejected: None,
            stored: ids,
        }
    }

    /// Keeps the paused clock from running on by itself.
    ///
    /// The store answers from its own threads, so an idle runtime would jump
    /// the clock past the pool's timeout: a parked blocking task stops that,
    /// and the clock moves only in [`Rig::pass`].
    type Clock = std::sync::mpsc::Sender<()>;

    /// The store in `dir` with `rows` more sightings spooled, `s000` first.
    async fn spooled(dir: &Path, rows: usize) -> (Arc<Store>, Clock) {
        let (clock, parked) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || parked.recv());
        let store = test_store(dir).await;
        for n in 0..rows {
            store
                .plate_spool_upsert(&item(&format!("s{n:03}"), 1))
                .await
                .unwrap();
        }
        (store, clock)
    }

    async fn sql(store: &Store, sql: &'static str) {
        sqlx::query(sql).execute(store.pool()).await.unwrap();
    }

    /// Makes `s000` older than the spool keeps.
    const EXPIRE_S000: &str = "UPDATE plate_spool SET created_at_ms = 0 WHERE sighting_id = 's000'";
    /// Every delete of a spool row fails; reads and writes still work.
    pub(crate) const BREAK_DELETES: &str = "CREATE TRIGGER broken BEFORE DELETE ON plate_spool
         BEGIN SELECT RAISE(FAIL, 'broken'); END";
    const MEND_DELETES: &str = "DROP TRIGGER broken";

    /// A running uplink on paused time.
    struct Rig {
        store: Arc<Store>,
        outbox: Arc<TunnelOutbox>,
        cloud: Arc<FakeCloud>,
        uplink: Arc<PlateUplink>,
        keys: Arc<PlateKeyStore>,
        crops: Arc<PlateCrops>,
        task: tokio::task::JoinHandle<()>,
        _clock: Clock,
    }

    impl Rig {
        /// Spools `rows` sightings, `s000` first, and starts the uplink with
        /// no connection.
        async fn offline(dir: &Path, rows: usize) -> Self {
            Self::start(spooled(dir, rows).await, keys(dir, true))
        }

        /// Starts the uplink with no connection.
        fn start((store, clock): (Arc<Store>, Clock), keys: Arc<PlateKeyStore>) -> Self {
            let outbox = Arc::new(TunnelOutbox::new());
            let uplink = Arc::new(PlateUplink::default());
            let crops = unused(&keys);
            let task = tokio::spawn(uplink.clone().run(
                store.clone(),
                outbox.clone(),
                keys.clone(),
                crops.clone(),
            ));
            Self {
                store,
                outbox,
                cloud: Arc::default(),
                uplink,
                keys,
                crops,
                task,
                _clock: clock,
            }
        }

        async fn online(dir: &Path, rows: usize) -> Self {
            let rig = Self::offline(dir, rows).await;
            rig.go_online();
            rig
        }

        /// Connects to a cloud that takes plate batches.
        fn go_online(&self) {
            self.connect();
            self.outbox.update_caps(Some(&[TAG.to_string()]));
        }

        fn connect(&self) {
            self.outbox.set_handle(Some(self.cloud.clone()));
        }

        /// Lets paused time go by, with real time for the store's threads.
        async fn pass(&self, time: Duration) {
            let end = Instant::now() + time;
            while Instant::now() < end {
                tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_millis(1)))
                    .await
                    .unwrap();
                tokio::time::advance(Duration::from_millis(50)).await;
            }
        }

        /// Waits until these are the suppressed alerts on record.
        async fn until_suppressed(&self, want: &[&str]) {
            let start = Instant::now();
            loop {
                let held = suppressed(&self.store).await;
                if held == want {
                    return;
                }
                let waited = start.elapsed();
                assert!(waited < Duration::from_secs(120), "{held:?}");
                self.pass(Duration::from_millis(50)).await;
            }
        }

        /// Waits for the `n`th batch, counted from 1.
        async fn batch(&self, n: usize) -> Batch {
            let start = Instant::now();
            loop {
                if let Some(batch) = self.cloud.sent().get(n - 1) {
                    return batch.clone();
                }
                assert!(
                    start.elapsed() < Duration::from_secs(120),
                    "batch {n} never came"
                );
                self.pass(Duration::from_millis(50)).await;
            }
        }

        async fn left(&self) -> Vec<(String, u64)> {
            let rows = self.store.plate_spool_oldest(1000).await.unwrap();
            rows.into_iter()
                .map(|r| (r.sighting_id, r.revision))
                .collect()
        }

        async fn until_left(&self, want: &[(&str, u64)]) {
            let want: Vec<_> = want.iter().map(|(id, r)| (id.to_string(), *r)).collect();
            let start = Instant::now();
            while self.left().await != want {
                assert!(
                    start.elapsed() < Duration::from_secs(20),
                    "left in the spool: {:?}",
                    self.left().await
                );
                self.pass(Duration::from_millis(50)).await;
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn without_the_tag_nothing_is_sent_and_the_rows_stay() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::offline(dir.path(), 2).await;
        rig.connect();
        rig.outbox
            .update_caps(Some(&["entity_sighting_batch".to_string()]));
        rig.pass(Duration::from_secs(10)).await;
        assert_eq!(rig.cloud.sent().len(), 0);
        assert_eq!(rig.left().await.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_plate_key_nothing_is_sent() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::offline(dir.path(), 2).await;
        rig.keys.remove().unwrap();
        rig.go_online();
        rig.pass(Duration::from_secs(5)).await;
        // One that comes after the clear stays unsent too.
        rig.store.plate_spool_upsert(&item("s-1", 1)).await.unwrap();
        rig.pass(Duration::from_secs(5)).await;
        assert_eq!(rig.cloud.sent().len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn an_outage_of_100_rows_drains_in_four_batches_one_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::offline(dir.path(), 100).await;
        rig.outbox.update_caps(Some(&[TAG.to_string()]));
        rig.pass(Duration::from_secs(10)).await;
        assert_eq!(rig.left().await.len(), 100);

        rig.connect();
        let first = rig.batch(1).await;
        // No ack yet, so nothing else goes out.
        rig.pass(Duration::from_secs(5)).await;
        assert_eq!(rig.cloud.sent().len(), 1);
        assert!(rig.uplink.ack(&first.id, stored(first.ids())));
        for n in 2..=4 {
            let batch = rig.batch(n).await;
            assert_eq!(rig.cloud.sent().len(), n);
            assert!(rig.uplink.ack(&batch.id, stored(batch.ids())));
        }
        rig.until_left(&[]).await;
        rig.pass(Duration::from_secs(5)).await;

        let sent = rig.cloud.sent();
        let sizes: Vec<_> = sent.iter().map(|b| b.rows.len()).collect();
        assert_eq!(sizes, [32, 32, 32, 4]);
        for pair in sent.windows(2) {
            let gap = pair[1].at - pair[0].at;
            assert!(gap >= Duration::from_millis(250), "{gap:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_id_missing_from_the_ack_is_sent_again() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::online(dir.path(), 3).await;
        let first = rig.batch(1).await;
        assert_eq!(first.ids(), ["s000", "s001", "s002"]);
        rig.uplink
            .ack(&first.id, stored(vec!["s000".into(), "s002".into()]));
        assert_eq!(rig.batch(2).await.ids(), ["s001"]);
        rig.until_left(&[("s001", 1)]).await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_ack_that_settles_nothing_is_not_answered_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::online(dir.path(), 1).await;
        let first = rig.batch(1).await;
        rig.uplink.ack(&first.id, stored(Vec::new()));
        let second = rig.batch(2).await;
        assert_eq!(second.rows, first.rows);
        assert!(second.at - first.at >= Duration::from_secs(30));
    }

    #[tokio::test(start_paused = true)]
    async fn an_acked_id_that_was_not_in_the_batch_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::online(dir.path(), 33).await;
        let first = rig.batch(1).await;
        let mut ids = first.ids();
        ids.push("s032".into());
        rig.uplink.ack(&first.id, stored(ids));
        assert_eq!(rig.batch(2).await.ids(), ["s032"]);
        rig.until_left(&[("s032", 1)]).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_higher_revision_spooled_in_flight_is_sent_after_the_ack() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::online(dir.path(), 1).await;
        let first = rig.batch(1).await;
        rig.store
            .plate_spool_upsert(&item("s000", 2))
            .await
            .unwrap();
        rig.uplink.ack(&first.id, stored(first.ids()));
        let second = rig.batch(2).await;
        assert_eq!(second.rows, [("s000".to_string(), 2)]);
        rig.uplink.ack(&second.id, stored(second.ids()));
        rig.until_left(&[]).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_id_leaves_the_spool_and_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::online(dir.path(), 3).await;
        let first = rig.batch(1).await;
        let reject = |id: &str| PlateSightingRejection {
            reason: "test_reason".into(),
            sighting_id: id.into(),
        };
        rig.uplink.ack(
            &first.id,
            PlateSightingBatchAckPayload {
                refused: None,
                rejected: Some(vec![reject("s001"), reject("not-sent")]),
                stored: vec!["s000".into()],
            },
        );
        rig.until_left(&[("s002", 1)]).await;
        assert_eq!(rig.batch(2).await.ids(), ["s002"]);
        assert_eq!(rig.uplink.plate_rejected(), 1);
        assert_eq!(rig.uplink.plate_refused_drops(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_batch_is_dropped_and_nothing_is_sent_for_a_minute() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::online(dir.path(), 33).await;
        let first = rig.batch(1).await;
        rig.uplink.ack(
            &first.id,
            PlateSightingBatchAckPayload {
                refused: Some("test_refusal".into()),
                rejected: None,
                stored: Vec::new(),
            },
        );
        rig.until_left(&[("s032", 1)]).await;
        let second = rig.batch(2).await;
        assert_eq!(rig.uplink.plate_refused_drops(), 32);
        assert_eq!(second.ids(), ["s032"]);
        let gap = second.at - first.at;
        assert!(
            (Duration::from_secs(60)..Duration::from_secs(65)).contains(&gap),
            "{gap:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn without_an_ack_the_same_rows_are_sent_again_after_the_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::online(dir.path(), 2).await;
        let first = rig.batch(1).await;
        let second = rig.batch(2).await;
        assert_eq!(second.rows, first.rows);
        let gap = second.at - first.at;
        assert!(
            (Duration::from_secs(30)..Duration::from_secs(35)).contains(&gap),
            "{gap:?}"
        );
        // Too late: the uplink waits for the second batch now.
        assert!(!rig.uplink.ack(&first.id, stored(first.ids())));
        assert!(rig.uplink.ack(&second.id, stored(second.ids())));
        rig.until_left(&[]).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_send_is_tried_again_after_the_interval() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::offline(dir.path(), 2).await;
        rig.cloud.fail_next.store(true, Ordering::SeqCst);
        rig.connect();
        rig.outbox.update_caps(Some(&[TAG.to_string()]));
        let first = rig.batch(1).await;
        let second = rig.batch(2).await;
        assert_eq!(second.rows, first.rows);
        let gap = second.at - first.at;
        assert!(
            (Duration::from_millis(250)..Duration::from_secs(5)).contains(&gap),
            "{gap:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_uplink_over_the_same_store_file_carries_on() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::online(dir.path(), 34).await;
        let first = rig.batch(1).await;
        rig.uplink.ack(&first.id, stored(first.ids()));
        rig.until_left(&[("s032", 1), ("s033", 1)]).await;
        rig.task.abort();
        rig.store.pool().close().await;
        drop(rig);

        let rig = Rig::online(dir.path(), 0).await;
        let next = rig.batch(1).await;
        assert_eq!(next.ids(), ["s032", "s033"]);
        rig.uplink.ack(&next.id, stored(next.ids()));
        rig.until_left(&[]).await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_expired_row_is_not_in_the_first_batch_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (store, clock) = spooled(dir.path(), 2).await;
        sql(&store, EXPIRE_S000).await;
        let rig = Rig::start((store, clock), keys(dir.path(), true));
        rig.go_online();
        assert_eq!(rig.batch(1).await.ids(), ["s001"]);
        rig.until_left(&[("s001", 1)]).await;
        assert_eq!(rig.uplink.plate_spool_dropped(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_rows_are_pruned_without_plate_models() {
        let dir = tempfile::tempdir().unwrap();
        let (store, clock) = spooled(dir.path(), 2).await;
        sql(&store, EXPIRE_S000).await;
        let keys = keys(dir.path(), true);
        let spool = crate::alpr_worker::Spool {
            store: store.clone(),
            keys: keys.clone(),
            recogniser_model: String::new(),
            links: Arc::default(),
            crops: unused(&keys),
        };
        let lists = Arc::new(crate::plate_list_store::PlateListStore::new(dir.path()));
        let (_feed, handle) =
            crate::alpr_worker::AlprWorker::spawn_live(None, Some("cpu"), spool, lists, None);
        assert_eq!(handle.available(), Err("models_missing"));
        let rig = Rig::start((store, clock), keys);
        rig.pass(Duration::from_secs(5)).await;
        assert_eq!(rig.left().await.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn rows_that_expire_while_not_connected_are_pruned_every_minute() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::offline(dir.path(), 2).await;
        rig.pass(Duration::from_secs(5)).await;
        assert_eq!(rig.left().await.len(), 2);
        sql(&rig.store, EXPIRE_S000).await;
        rig.pass(Duration::from_secs(65)).await;
        assert_eq!(rig.left().await, [("s001".to_string(), 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_sent_until_a_failed_prune_has_worked() {
        let dir = tempfile::tempdir().unwrap();
        let (store, clock) = spooled(dir.path(), 2).await;
        sql(&store, EXPIRE_S000).await;
        sql(&store, BREAK_DELETES).await;
        let rig = Rig::start((store, clock), keys(dir.path(), true));
        rig.go_online();
        rig.pass(Duration::from_secs(5)).await;
        assert_eq!(rig.cloud.sent().len(), 0);
        sql(&rig.store, MEND_DELETES).await;
        assert_eq!(rig.batch(1).await.ids(), ["s001"]);
    }

    /// `nexus-engine enroll` removes the key and clears the spool from its own
    /// process, while the engine still spools until its restart.
    #[tokio::test(start_paused = true)]
    async fn a_previous_orgs_rows_are_not_sent_when_their_clear_failed_at_start() {
        use crate::plate_key::tests::{hmac, seal_public, update};
        let dir = tempfile::tempdir().unwrap();
        let (store, clock) = spooled(dir.path(), 2).await;
        sql(&store, BREAK_DELETES).await;
        let rig = Rig::start((store, clock), keys(dir.path(), false));
        rig.pass(Duration::from_secs(1)).await;
        let key = update(1, &hmac(2), &seal_public(2));
        // A key taken now would vouch for the rows after a restart.
        let refused = rig.keys.install(&key).is_err();
        rig.go_online();
        rig.pass(Duration::from_secs(5)).await;
        assert_eq!(rig.cloud.sent().len(), 0);
        rig.task.abort();
        sql(&rig.store, MEND_DELETES).await;
        rig.store.pool().close().await;
        drop(rig);

        let rig = Rig::start(
            spooled(dir.path(), 0).await,
            Arc::new(PlateKeyStore::load(dir.path())),
        );
        rig.go_online();
        rig.pass(Duration::from_secs(5)).await;
        assert_eq!(rig.cloud.sent().len(), 0);
        assert_eq!(rig.left().await, []);
        assert!(refused);
        // The cloud offers the key again.
        rig.keys.install(&key).unwrap();
        // The new org's own sightings go out.
        rig.store.plate_spool_upsert(&item("new", 1)).await.unwrap();
        assert_eq!(rig.batch(1).await.ids(), ["new"]);
    }

    /// The enrolment was unreadable at start, so the previous org's key goes
    /// only when the tunnel starts.
    #[tokio::test(start_paused = true)]
    async fn a_previous_orgs_rows_are_not_sent_when_its_key_is_replaced_late() {
        use crate::plate_key::tests::{hmac, seal_public, update};
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::offline(dir.path(), 2).await;
        rig.pass(Duration::from_secs(1)).await;
        rig.keys.begin_enrolment(chrono::Utc::now());
        let key = update(1, &hmac(2), &seal_public(2));
        rig.keys.install(&key).unwrap_err();
        rig.go_online();
        rig.pass(Duration::from_secs(5)).await;
        rig.keys.install(&key).unwrap();
        rig.pass(Duration::from_secs(5)).await;
        assert_eq!(rig.cloud.sent().len(), 0);
        assert_eq!(rig.left().await, []);
    }

    // ── SPEC-255: the record of suppressed alerts ──

    use crate::cloud_enroll::remove_plate_data;
    use crate::plate_key::tests::{hmac, seal_public, update};
    use crate::plate_list_store::PlateListStore;

    #[tokio::test(start_paused = true)]
    async fn with_a_key_only_the_suppressions_past_30_days_go() {
        let dir = tempfile::tempdir().unwrap();
        let (store, clock) = spooled(dir.path(), 0).await;
        suppress(&store, "old").await;
        sql(&store, "UPDATE plate_suppressions SET created_at_ms = 0").await;
        suppress(&store, "new").await;
        let rig = Rig::start((store, clock), keys(dir.path(), true));
        rig.pass(Duration::from_secs(65)).await;
        assert_eq!(suppressed(&rig.store).await, ["new"]);
    }

    #[tokio::test(start_paused = true)]
    async fn suppressions_that_cannot_be_pruned_do_not_stop_the_uplink() {
        let dir = tempfile::tempdir().unwrap();
        let (store, clock) = spooled(dir.path(), 1).await;
        suppress(&store, "old").await;
        sql(&store, "UPDATE plate_suppressions SET created_at_ms = 0").await;
        sql(&store, BREAK_SUPPRESSION_DELETES).await;
        let rig = Rig::start((store, clock), keys(dir.path(), true));
        rig.go_online();
        assert_eq!(rig.batch(1).await.ids(), ["s000"]);
    }

    /// The box left its org while the engine was down, or an engine without
    /// this table removed the key.
    #[tokio::test(start_paused = true)]
    async fn a_start_without_a_key_clears_the_suppressions() {
        let dir = tempfile::tempdir().unwrap();
        let (store, clock) = spooled(dir.path(), 0).await;
        suppress(&store, "e-1").await;
        let rig = Rig::start((store, clock), keys(dir.path(), false));
        rig.until_suppressed(&[]).await;
    }

    /// The removal could not clear the table. Until it is clear no key is
    /// taken, which would vouch for the rows after the next start.
    #[tokio::test(start_paused = true)]
    async fn a_failed_clear_of_the_suppressions_is_made_good_also_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::offline(dir.path(), 0).await;
        rig.pass(Duration::from_secs(1)).await;
        suppress(&rig.store, "e-1").await;
        sql(&rig.store, BREAK_SUPPRESSION_DELETES).await;
        let lists = PlateListStore::new(dir.path());
        remove_plate_data(&rig.store, &rig.keys, &lists)
            .await
            .unwrap_err();
        rig.keys.begin_enrolment(chrono::Utc::now());
        let key = update(1, &hmac(2), &seal_public(2));
        rig.keys.install(&key).unwrap_err();
        rig.pass(Duration::from_secs(35)).await;
        rig.keys.install(&key).unwrap_err();
        rig.task.abort();
        rig.store.pool().close().await;
        drop(rig);

        let rig = Rig::start(
            spooled(dir.path(), 0).await,
            Arc::new(PlateKeyStore::load(dir.path())),
        );
        rig.pass(Duration::from_secs(1)).await;
        assert_eq!(suppressed(&rig.store).await, ["e-1"]);
        rig.keys.install(&key).unwrap_err();
        sql(&rig.store, MEND_DELETES).await;
        rig.until_suppressed(&[]).await;
        rig.keys.install(&key).unwrap();
    }

    /// The frame loop does not look at the key when it records one.
    #[tokio::test(start_paused = true)]
    async fn a_suppression_recorded_after_the_removal_goes_too() {
        let dir = tempfile::tempdir().unwrap();
        let rig = Rig::offline(dir.path(), 0).await;
        rig.pass(Duration::from_secs(1)).await;
        suppress(&rig.store, "before").await;
        let lists = PlateListStore::new(dir.path());
        remove_plate_data(&rig.store, &rig.keys, &lists)
            .await
            .unwrap();
        assert_eq!(suppressed(&rig.store).await, [""; 0]);
        rig.pass(Duration::from_secs(5)).await;
        suppress(&rig.store, "late").await;
        rig.until_suppressed(&[]).await;

        // Nor does one outlive the next org's key, which can come sooner. The
        // new org's own stays, also if the uplink has not seen the key yet.
        suppress(&rig.store, "later").await;
        rig.keys.begin_enrolment(enrolled(2));
        rig.keys
            .install(&update(1, &hmac(2), &seal_public(2)))
            .unwrap();
        suppress_under(&rig.store, "new", enrolled(2)).await;
        rig.until_suppressed(&["new"]).await;
        rig.pass(Duration::from_secs(65)).await;
        assert_eq!(suppressed(&rig.store).await, ["new"]);
    }

    /// The first key of an enrolment, and a suppression under it before the
    /// uplink looks again.
    #[tokio::test(start_paused = true)]
    async fn a_suppression_right_after_the_first_key_stays() {
        let dir = tempfile::tempdir().unwrap();
        let (store, clock) = spooled(dir.path(), 0).await;
        let rig = Rig::start((store, clock), keys(dir.path(), false));
        rig.keys.begin_enrolment(enrolled(1));
        rig.pass(Duration::from_secs(1)).await;
        rig.keys
            .install(&update(1, &hmac(1), &seal_public(1)))
            .unwrap();
        suppress(&rig.store, "first").await;
        rig.pass(Duration::from_secs(65)).await;
        assert_eq!(suppressed(&rig.store).await, ["first"]);
    }

    /// An engine without this table moved the box to another org meanwhile.
    #[tokio::test(start_paused = true)]
    async fn a_start_with_the_next_orgs_key_clears_what_the_last_one_left() {
        let dir = tempfile::tempdir().unwrap();
        let (store, clock) = spooled(dir.path(), 0).await;
        suppress_under(&store, "last", enrolled(0)).await;
        suppress(&store, "this").await;
        let rig = Rig::start((store, clock), keys(dir.path(), true));
        rig.until_suppressed(&["this"]).await;
    }

    // ── SPEC-254: what an ack does to a held plate crop ──

    fn refused() -> PlateSightingBatchAckPayload {
        PlateSightingBatchAckPayload {
            refused: Some("test_refusal".into()),
            ..stored(Vec::new())
        }
    }

    fn rejected(id: &str) -> PlateSightingBatchAckPayload {
        PlateSightingBatchAckPayload {
            rejected: Some(vec![PlateSightingRejection {
                reason: "test_reason".into(),
                sighting_id: id.into(),
            }]),
            ..stored(Vec::new())
        }
    }

    impl Rig {
        /// Holds the crop of a final of `id`, connects, and answers the first
        /// batch with `ack`.
        async fn settle_with_a_crop(
            &self,
            (id, revision): (&str, u64),
            ack: PlateSightingBatchAckPayload,
        ) {
            self.crops.hold(id.into(), revision, Vec::new(), 0);
            self.go_online();
            let first = self.batch(1).await;
            assert_eq!(held(&self.crops), [(id.to_string(), false)]);
            assert!(self.uplink.ack(&first.id, ack));
            self.pass(Duration::from_secs(1)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_the_ack_of_a_final_settles_its_crop() {
        let all = || stored(vec!["s".into()]);
        let waits = Some(false);
        let uploads = Some(true);
        for (name, is_final, ack, want) in [
            ("stored", true, all(), uploads),
            ("rejected", true, rejected("s"), None),
            ("refused", true, refused(), None),
            ("not named", true, stored(Vec::new()), waits),
            ("interim stored", false, all(), waits),
            ("interim rejected", false, rejected("s"), waits),
            ("interim refused", false, refused(), waits),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let rig = Rig::offline(dir.path(), 0).await;
            let row = PlateSighting {
                is_final,
                ..item("s", 1)
            };
            rig.store.plate_spool_upsert(&row).await.unwrap();
            rig.settle_with_a_crop(("s", 1), ack).await;
            let want: Vec<_> = want.map(|up| ("s".to_string(), up)).into_iter().collect();
            assert_eq!(held(&rig.crops), want, "{name}");
        }
    }

    /// The sighting was reopened and ended again while its ack was on the way.
    #[tokio::test(start_paused = true)]
    async fn the_ack_of_an_earlier_final_settles_no_later_crop() {
        for ack in [stored(vec!["s000".into()]), rejected("s000"), refused()] {
            let dir = tempfile::tempdir().unwrap();
            let rig = Rig::offline(dir.path(), 1).await;
            rig.settle_with_a_crop(("s000", 3), ack).await;
            assert_eq!(held(&rig.crops), [("s000".to_string(), false)]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_acked_id_that_was_not_in_the_batch_settles_no_crop() {
        for ack in [stored(vec!["s032".into()]), rejected("s032"), refused()] {
            let dir = tempfile::tempdir().unwrap();
            let rig = Rig::offline(dir.path(), 33).await;
            rig.settle_with_a_crop(("s032", 1), ack).await;
            assert_eq!(held(&rig.crops), [("s032".to_string(), false)]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_crop_is_settled_though_its_row_cannot_be_deleted() {
        for (ack, want) in [
            (
                stored(vec!["s000".into()]),
                vec![("s000".to_string(), true)],
            ),
            (refused(), vec![]),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let rig = Rig::offline(dir.path(), 1).await;
            sql(&rig.store, BREAK_DELETES).await;
            rig.settle_with_a_crop(("s000", 1), ack).await;
            assert_eq!(held(&rig.crops), want);
            assert_eq!(rig.left().await.len(), 1);
        }
    }
}
