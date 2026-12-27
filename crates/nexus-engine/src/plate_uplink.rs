//! SPEC-253: the plate uplink. Sends the plate spool to the cloud in batches,
//! one in flight at a time, and deletes what the cloud answered for.
//!
//! It sends only while the cloud advertises `plate_sighting_batch` and the
//! tunnel is up. Logs carry counts and the wire's fixed reason words, never a
//! token or a sealed value.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexus_cloud_client::sink::build_plate_sighting_batch_envelope;
use nexus_cloud_client::{cloud_capabilities, TunnelOutbox};
use nexus_cloud_protocol::v1::PlateSightingBatchAckPayload;
use nexus_store::Store;
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tracing::{debug, warn};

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

/// Shared by the uplink task and the tunnel dispatch, which hands it the acks.
#[derive(Default)]
pub struct PlateUplink {
    /// The envelope id of the last batch, and who waits for its ack. One
    /// slot: one batch is in flight at a time.
    waiter: Mutex<Option<(String, oneshot::Sender<PlateSightingBatchAckPayload>)>>,
    rejected: AtomicU64,
    refused_drops: AtomicU64,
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

    /// Hands `ack` to the batch sent as envelope `in_reply_to`. `false` when
    /// no batch waits for it (it came too late, say).
    pub fn ack(&self, in_reply_to: &str, ack: PlateSightingBatchAckPayload) -> bool {
        let waiter = self.waiter.lock().take_if(|(id, _)| id == in_reply_to);
        waiter.is_some_and(|(_, tx)| tx.send(ack).is_ok())
    }

    /// Drains the spool for as long as the engine runs. Rows on a box without
    /// a plate key are a previous org's and are never sent.
    pub async fn run(
        self: Arc<Self>,
        store: Arc<Store>,
        outbox: Arc<TunnelOutbox>,
        keys: Arc<PlateKeyStore>,
    ) {
        loop {
            let pause = self.send_one(&store, &outbox, &keys).await;
            tokio::time::sleep(pause).await;
        }
    }

    /// Sends the oldest rows as one batch and settles them by its ack.
    /// Returns how long to wait before the next batch.
    async fn send_one(
        &self,
        store: &Store,
        outbox: &TunnelOutbox,
        keys: &PlateKeyStore,
    ) -> Duration {
        let ready = || {
            outbox.is_connected()
                && outbox.supports(cloud_capabilities::PLATE_SIGHTING_BATCH)
                && keys.current().is_some()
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
        // cloud that has not advertised the tag.
        if rows.is_empty() || !ready() {
            return IDLE_POLL;
        }
        let sent: HashMap<String, u64> = rows
            .iter()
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

#[cfg(test)]
pub(crate) mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use nexus_cloud_client::{TunnelError, TunnelHandle};
    use nexus_cloud_protocol::v1::{Envelope, EnvelopeBody, PlateSighting, PlateSightingRejection};
    use parking_lot::Mutex;
    use tokio::time::Instant;

    use super::*;
    use crate::alpr_worker::tests::{keys, test_store};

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

    /// One batch as the cloud got it.
    #[derive(Clone)]
    pub(crate) struct Batch {
        pub id: String,
        at: Instant,
        /// `(sighting_id, revision)` of each item.
        rows: Vec<(String, u64)>,
    }

    impl Batch {
        fn ids(&self) -> Vec<String> {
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

    fn stored(ids: Vec<String>) -> PlateSightingBatchAckPayload {
        PlateSightingBatchAckPayload {
            refused: None,
            rejected: None,
            stored: ids,
        }
    }

    /// A running uplink over the spool in `dir`, on paused time.
    ///
    /// The store answers from its own threads, so an idle runtime would jump
    /// the paused clock past the pool's timeout: a parked blocking task stops
    /// that, and the clock moves only in [`Rig::pass`].
    struct Rig {
        store: Arc<Store>,
        outbox: Arc<TunnelOutbox>,
        cloud: Arc<FakeCloud>,
        uplink: Arc<PlateUplink>,
        keys: Arc<PlateKeyStore>,
        task: tokio::task::JoinHandle<()>,
        _clock: std::sync::mpsc::Sender<()>,
    }

    impl Rig {
        /// Spools `rows` sightings, `s000` first, and starts the uplink with
        /// no connection.
        async fn offline(dir: &Path, rows: usize) -> Self {
            let (clock, parked) = std::sync::mpsc::channel::<()>();
            tokio::task::spawn_blocking(move || parked.recv());
            let store = test_store(dir).await;
            for n in 0..rows {
                store
                    .plate_spool_upsert(&item(&format!("s{n:03}"), 1))
                    .await
                    .unwrap();
            }
            let outbox = Arc::new(TunnelOutbox::new());
            let uplink = Arc::new(PlateUplink::default());
            let keys = keys(dir, true);
            let task = tokio::spawn(uplink.clone().run(
                store.clone(),
                outbox.clone(),
                keys.clone(),
            ));
            Self {
                store,
                outbox,
                cloud: Arc::default(),
                uplink,
                keys,
                task,
                _clock: clock,
            }
        }

        async fn online(dir: &Path, rows: usize) -> Self {
            let rig = Self::offline(dir, rows).await;
            rig.connect();
            rig.outbox.update_caps(Some(&[TAG.to_string()]));
            rig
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
        rig.outbox.update_caps(Some(&[TAG.to_string()]));
        rig.connect();
        rig.pass(Duration::from_secs(10)).await;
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
}
