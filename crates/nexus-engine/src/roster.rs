//! Phase A — push camera-roster snapshots to the cloud edge-gateway.
//!
//! The cloud control plane mirrors the per-core camera list so the
//! site dashboard can display cameras the operator configured locally,
//! BEFORE any alert has fired (the legacy auto-create-on-first-alert
//! path in `alert-ingest` is still the recovery floor).
//!
//! ### What crosses the tunnel
//!
//! Only camera metadata: id, name, scheme-derived kind, enabled flag,
//! source codec, and the effective detector kind. Credentials (RTSP
//! password, ONVIF secret) NEVER cross the tunnel — AGENTS.md Rule 6.
//!
//! ### When we publish
//!
//! 1. Once on task startup (best-effort; if the tunnel is still down
//!    the next tick or bus event will retry).
//! 2. On every `topic::CONFIG_CHANGED` event whose `kind == "camera"`.
//! 3. On a 10-second tick if a previous send failed (dirty flag), if any
//!    camera's frame-source liveness differs from the last sent roster,
//!    if the tunnel reconnected since the last tick, or if the cloud has
//!    not acked the last one a full tick after it was sent. The cloud
//!    derives `camera.offline` only from these rosters (BUG-315), so a
//!    camera that stops streaming must ship one on its own.
//!
//! Cloud-side dedup uses the monotonic `roster_revision` carried on
//! every envelope; we seed it from `Utc::now().timestamp_millis()` at
//! boot so revisions are monotonic across process restarts.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use futures::StreamExt;
use nexus_bus::{topic, Bus, BusExt};
use nexus_cloud_client::outbox::caps;
use nexus_cloud_client::TunnelOutbox;
use nexus_cloud_protocol::v1::{
    CameraAlprStatus, CameraRosterEntry, CameraRosterPayload, Envelope, EnvelopeBody, EnvelopeMeta,
};
use nexus_config::AlprMode;
use nexus_pipeline::stats::roster_online;
use nexus_pipeline::FrameStatsRegistry;
use nexus_store::Store;
use nexus_types::CameraId;

use crate::alpr_worker::AlprHandle;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};
use url::Url;
use uuid::Uuid;

/// Cadence of the retry, liveness and reconnect checks.
const RETRY_TICK: Duration = Duration::from_secs(10);
/// Cadence of the roster re-sent for its ALPR readiness counts while a camera's
/// mode is not off (SPEC-252).
const ALPR_REFRESH: Duration = Duration::from_secs(300);

/// Derive the wire-protocol `kind` enum value from a camera URL
/// scheme. Defaults to `"rtsp"` for unknown schemes — real cameras
/// dominate the install base; the cloud uses this only for
/// display-side iconography, not for routing decisions.
fn wire_kind_from_url(url: &Url) -> &'static str {
    match url.scheme() {
        "rtsp" | "rtsps" => "rtsp",
        "onvif" => "onvif",
        "youtube" => "youtube",
        "virtual" | "mock" => "virtual",
        "file" => "file",
        _ => "rtsp",
    }
}

fn seed_revision() -> u64 {
    // Wall-clock millis at boot — guaranteed greater than any
    // revision a prior process instance emitted (clock-monotonic
    // assumption; rollbacks are an operations problem).
    u64::try_from(Utc::now().timestamp_millis()).unwrap_or(1)
}

/// A camera's roster `alpr` (SPEC-252): its stored mode and, while it is not
/// off, the plate pipeline's readiness counts. Counts only, never a read.
fn alpr_status(id: CameraId, mode: AlprMode, alpr: &AlprHandle) -> CameraAlprStatus {
    let counts = (!mode.is_off()).then(|| alpr.readiness(id)).flatten();
    CameraAlprStatus {
        mode: match mode {
            AlprMode::Off => "off",
            AlprMode::Shadow => "shadow",
            AlprMode::Live => "live",
        }
        .to_string(),
        min_plate_px: counts.as_ref().map(|c| u64::from(c.min_plate_px)),
        tracks: counts.as_ref().map(|c| u64::from(c.tracks)),
        tracks_read: counts.as_ref().map(|c| u64::from(c.tracks_read)),
        crops: counts.as_ref().map(|c| u64::from(c.crops)),
        crops_sharp: counts.as_ref().map(|c| u64::from(c.crops_sharp)),
        median_plate_px: counts.and_then(|c| c.median_plate_px).map(u64::from),
    }
}

/// Build a `camera_roster` envelope from the current store snapshot.
///
/// `default_model_kind` is `inference.model.kind` — the detector a
/// camera runs when it has no `model_override`. `online` is one
/// [`Liveness::read`], so the roster and the view the publisher records
/// as sent cannot disagree. `alpr` is `Some` once the cloud accepts the
/// entry's `alpr` (SPEC-252).
async fn build_envelope(
    store: &Store,
    revision: u64,
    default_model_kind: &str,
    online: &Liveness,
    alpr: Option<&AlprHandle>,
) -> anyhow::Result<Envelope> {
    let cams = store.list_cameras().await?;
    let now = Utc::now();
    let snapshot_ts = now.to_rfc3339();
    let entries: Vec<CameraRosterEntry> = cams
        .into_iter()
        .map(|c| {
            // CameraId is i64; the wire is u64. Cameras with negative
            // ids should be impossible (SQLite rowid alias is always
            // >=1) but guard anyway.
            let edge_camera_id = u64::try_from(c.id).unwrap_or(0);
            // The wire field is "active detector kind on this camera",
            // NOT "override, if any" — so resolve the same way
            // `Config::validate` does and always report something.
            // Sending the override alone left the cloud console's
            // Detector column blank for every camera running the
            // engine default, which is most of them.
            let model_kind = Some(
                c.detector
                    .model_override
                    .as_ref()
                    .map_or(default_model_kind, |m| m.kind.as_str())
                    .to_string(),
            );
            // `_plus` is a vendor SVC label; the wire enum is
            // base codecs only, so collapse via `.base()`.
            let codec = Some(
                c.ingest
                    .codec
                    .map(|k| k.base().to_string())
                    .unwrap_or_else(|| "unknown".to_string()),
            );
            CameraRosterEntry {
                edge_camera_id,
                alpr: alpr.map(|h| alpr_status(c.id, c.behavior.alpr_mode, h)),
                name: c.name,
                kind: wire_kind_from_url(&c.ingest.url).to_string(),
                enabled: c.ingest.enabled,
                tags: None,
                resolution: None,
                codec,
                model_kind,
                // Edge-observed liveness in the last frame-source pass —
                // derived from the same `FrameStatsRegistry` the pipeline
                // supervisor writes on every decoded frame, so a camera
                // nobody is watching in the live-view grid is still
                // reported correctly (unlike `live_view::stalled_cameras`,
                // which only tracks cameras with a live-view subscriber).
                // `None` while a restarted pipeline has not decoded yet.
                online: online.of(c.id),
                // Phase A: per-camera revision == snapshot revision.
                // Phase D will introduce real per-row tracking when
                // cloud-side mutations need optimistic-concurrency.
                revision,
                updated_at: snapshot_ts.clone(),
            }
        })
        .collect();
    Ok(Envelope {
        meta: EnvelopeMeta {
            v: 1,
            id: Uuid::now_v7().to_string(),
            ts: Utc::now().to_rfc3339(),
            in_reply_to: None,
            seq: None,
            trace: None,
        },
        body: EnvelopeBody::CameraRoster(CameraRosterPayload {
            cameras: entries,
            roster_revision: revision,
            snapshot_at: snapshot_ts,
        }),
    })
}

/// Every camera's roster `online` at one instant ([`roster_online`]).
#[derive(Debug, Default, PartialEq)]
struct Liveness(HashMap<CameraId, Option<bool>>);

impl Liveness {
    /// A camera with no frame-source session yet has its window start when
    /// this publisher first saw it in the config (`first_seen`, boot for
    /// the cameras configured then), so one added late is not offline at once.
    fn read(
        frame_stats: &FrameStatsRegistry,
        first_seen: &HashMap<CameraId, Instant>,
        now_mono: Instant,
    ) -> Self {
        let mut online = frame_stats.roster_online_all(now_mono);
        for (id, seen) in first_seen {
            online
                .entry(*id)
                .or_insert_with(|| roster_online(None, *seen, now_mono));
        }
        Self(online)
    }

    /// `None` for a camera not in `first_seen` either: it was just added.
    fn of(&self, id: CameraId) -> Option<bool> {
        self.0.get(&id).copied().flatten()
    }
}

/// Record `now` as when this publisher first saw each camera it has not
/// seen before.
async fn note_cameras(store: &Store, first_seen: &mut HashMap<CameraId, Instant>, now: Instant) {
    match store.list_cameras().await {
        Ok(cams) => {
            for c in cams {
                first_seen.entry(c.id).or_insert(now);
            }
        }
        Err(e) => warn!(error = %e, "roster publisher: camera list failed"),
    }
}

/// Try one publish. Returns the revision it sent, the liveness it reported
/// and whether it carried `alpr` on success, `None` otherwise.
async fn try_publish(
    store: &Store,
    outbox: &TunnelOutbox,
    revision_counter: &AtomicU64,
    default_model_kind: &str,
    online: Liveness,
    alpr: &AlprHandle,
) -> Option<(u64, Liveness, bool)> {
    if !outbox.is_connected() {
        return None;
    }
    let revision = revision_counter.fetch_add(1, Ordering::Relaxed) + 1;
    let alpr = outbox.supports(caps::CAMERA_ROSTER_ALPR).then_some(alpr);
    let env = match build_envelope(store, revision, default_model_kind, &online, alpr).await {
        Ok(e) => e,
        Err(e) => {
            warn!(error = %e, "roster publisher: snapshot build failed");
            return None;
        }
    };
    let count = match &env.body {
        EnvelopeBody::CameraRoster(p) => p.cameras.len(),
        _ => 0,
    };
    match outbox.send(env).await {
        Ok(()) => {
            debug!(
                camera_count = count,
                roster_revision = revision,
                "camera_roster published",
            );
            Some((revision, online, alpr.is_some()))
        }
        Err(e) => {
            // Disconnected mid-flight or writer closed — caller leaves
            // the dirty flag set and the retry tick handles it.
            debug!(error = %e, "roster publisher: send failed (will retry)");
            None
        }
    }
}

/// Spawn the long-running roster publisher task. Returns its join
/// handle so the engine shutdown path can abort it alongside the
/// other long-lived tasks.
///
/// `default_model_kind` is a boot-time snapshot of
/// `inference.model.kind`, used to resolve each entry's effective
/// detector. Consistent with `AppState::current_inference_model`,
/// which snapshots the same value — changing the global detector is
/// a restart-scoped operation.
pub fn spawn(
    store: Arc<Store>,
    bus: Arc<dyn Bus>,
    outbox: Arc<TunnelOutbox>,
    default_model_kind: String,
    frame_stats: Arc<FrameStatsRegistry>,
    alpr: AlprHandle,
) -> JoinHandle<()> {
    tokio::spawn(run(
        store,
        bus,
        outbox,
        default_model_kind,
        frame_stats,
        alpr,
        RETRY_TICK,
        ALPR_REFRESH,
        Instant::now,
    ))
}

/// The publisher loop behind [`spawn`]. `tick`, `alpr_every` and
/// `now_mono` are injected so a test can age a camera's last frame past
/// `CAMERA_OFFLINE_AFTER_MS` without waiting 90 s.
#[allow(clippy::too_many_arguments)]
async fn run(
    store: Arc<Store>,
    bus: Arc<dyn Bus>,
    outbox: Arc<TunnelOutbox>,
    default_model_kind: String,
    frame_stats: Arc<FrameStatsRegistry>,
    alpr: AlprHandle,
    tick: Duration,
    alpr_every: Duration,
    now_mono: impl Fn() -> Instant + Send + 'static,
) {
    let started = now_mono();
    let revision_counter = Arc::new(AtomicU64::new(seed_revision()));
    let dirty = Arc::new(AtomicBool::new(true));
    // Subscribe to config.changed BEFORE the initial publish so
    // we don't race a fast operator who creates a camera between
    // boot and subscribe.
    let mut stream = match bus
        .subscribe::<serde_json::Value>(topic::CONFIG_CHANGED)
        .await
    {
        Ok(s) => s,
        Err(e) => {
            error!(
                error = %e,
                "roster publisher: failed to subscribe to config.changed; \
                 cameras will be invisible in cloud until restart"
            );
            return;
        }
    };
    info!("roster publisher: subscribed to config.changed");
    let mut first_seen = HashMap::new();
    note_cameras(&store, &mut first_seen, started).await;

    // The cloud derives `camera.offline` only from rosters (BUG-315), so a
    // liveness flip since the last sent roster, or a reconnect that may
    // have dropped it, is a roster the cloud still needs.
    let mut sent_online = Liveness::default();
    // Whether the last sent roster carried `alpr`: one goes again as soon as
    // the cloud's support for it changes, as after a connect's first ack.
    let mut sent_alpr = false;
    let mut seen_connects = 0;
    // The gateway acks every roster it ingests but sends nothing on a
    // transient ingest failure, so a queued roster counts only once acked.
    let mut last_sent: Option<(u64, tokio::time::Instant)> = None;
    // An interval, not a sleep re-armed per loop: any `config.changed`
    // would restart a sleep and push the liveness check back.
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + tick, tick);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // SPEC-252 — the readiness counts change without a config change.
    let mut alpr_ticker =
        tokio::time::interval_at(tokio::time::Instant::now() + alpr_every, alpr_every);
    alpr_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            msg = stream.next() => {
                match msg {
                    Some(Ok(v)) => {
                        // Schema matches the reconciler: only
                        // {"kind":"camera",...} events trigger
                        // a roster push. Older publishers that
                        // omit `kind` get a fresh push too (be
                        // conservative).
                        let is_camera_event = v
                            .get("kind")
                            .and_then(|k| k.as_str())
                            .is_none_or(|k| k == "camera");
                        if is_camera_event {
                            dirty.store(true, Ordering::Relaxed);
                            let now = now_mono();
                            note_cameras(&store, &mut first_seen, now).await;
                            if let Some((revision, online, with_alpr)) = try_publish(&store, &outbox, &revision_counter, &default_model_kind, Liveness::read(&frame_stats, &first_seen, now), &alpr).await {
                                dirty.store(false, Ordering::Relaxed);
                                sent_online = online;
                                sent_alpr = with_alpr;
                                last_sent = Some((revision, tokio::time::Instant::now()));
                            }
                        }
                    }
                    Some(Err(e)) => {
                        warn!(error = %e, "roster publisher: bus stream error");
                    }
                    None => {
                        warn!("roster publisher: bus stream closed; exiting");
                        return;
                    }
                }
            }
            _ = ticker.tick() => {
                let connects = outbox.connects();
                if connects != seen_connects
                    || Liveness::read(&frame_stats, &first_seen, now_mono()) != sent_online
                    || outbox.supports(caps::CAMERA_ROSTER_ALPR) != sent_alpr
                {
                    seen_connects = connects;
                    dirty.store(true, Ordering::Relaxed);
                }
                // Re-send a roster still unacked a full tick after it went out;
                // one sent just before this tick waits for the next. Skipped
                // while a send is already pending, so an outage does not log
                // on every tick.
                if let Some((revision, sent_at)) = last_sent {
                    if !dirty.load(Ordering::Relaxed) && revision > outbox.roster_acked() && sent_at.elapsed() >= tick {
                        info!(roster_revision = revision, "roster publisher: cloud has not acked the last roster; re-sending");
                        dirty.store(true, Ordering::Relaxed);
                    }
                }
                if dirty.load(Ordering::Relaxed) {
                    if let Some((revision, online, with_alpr)) = try_publish(&store, &outbox, &revision_counter, &default_model_kind, Liveness::read(&frame_stats, &first_seen, now_mono()), &alpr).await {
                        dirty.store(false, Ordering::Relaxed);
                        sent_online = online;
                        sent_alpr = with_alpr;
                        last_sent = Some((revision, tokio::time::Instant::now()));
                    }
                }
            }
            _ = alpr_ticker.tick() => {
                // The retry tick sends it; nothing to send while every camera
                // is off or the cloud does not take `alpr`.
                if outbox.supports(caps::CAMERA_ROSTER_ALPR)
                    && store
                        .list_cameras()
                        .await
                        .is_ok_and(|cams| cams.iter().any(|c| !c.behavior.alpr_mode.is_off()))
                {
                    dirty.store(true, Ordering::Relaxed);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_kind_maps_known_schemes() {
        let cases = [
            ("rtsp://cam.example/stream", "rtsp"),
            ("rtsps://cam.example/stream", "rtsp"),
            ("onvif://cam.example", "onvif"),
            ("youtube://watch?v=abc", "youtube"),
            ("virtual://local", "virtual"),
            ("mock://noop", "virtual"),
            ("file:///clips/sample.mp4", "file"),
        ];
        for (url, expected) in cases {
            let parsed = Url::parse(url).expect("parse");
            assert_eq!(wire_kind_from_url(&parsed), expected, "url={url}");
        }
    }

    #[test]
    fn wire_kind_unknown_scheme_falls_back_to_rtsp() {
        // Real cameras dominate the install base; an exotic scheme
        // should still get *some* icon in the cloud UI rather than
        // surfacing as a hard error.
        let parsed = Url::parse("ws://exotic.example/feed").expect("parse");
        assert_eq!(wire_kind_from_url(&parsed), "rtsp");
    }

    #[test]
    fn seed_revision_is_positive_and_recent() {
        let r = seed_revision();
        assert!(
            r > 1_700_000_000_000,
            "expected a recent millis seed, got {r}"
        );
    }

    /// Phase 7.6.1 — ONVIF endpoint + credentials live edge-resident in
    /// the camera's `config_json` blob and MUST NEVER cross the tunnel
    /// (AGENTS.md Rule 6 / REPO_BOUNDARY R5b). The roster builder
    /// hand-picks metadata fields, so the credentials stay redacted —
    /// this asserts it end-to-end through `build_envelope`.
    #[tokio::test]
    async fn camera_roster_redacts_onvif_credentials() {
        use nexus_config::{
            CameraBehavior, CameraConfig, CameraDetector, CameraIngest, CameraOnvif,
            CameraTalkDown, StoreConfig,
        };

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nexus.db");
        let store = Store::open(&StoreConfig {
            url: format!("sqlite://{}?mode=rwc", db_path.display()),
            ..StoreConfig::default()
        })
        .await
        .unwrap();

        let secret_user = "onvif-admin";
        let secret_pass = "sup3r-secret-onvif-pw";
        let secret_backchannel = "rtsp://127.0.0.1/talk-backchannel-secret";
        let secret_analysis_pw = "sup3r-secret-substream-pw";
        store
            .upsert_camera(&CameraConfig {
                id: 1,
                name: "ptz-cam".into(),
                ingest: CameraIngest {
                    url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                    // SPEC-069 — the analysis stream carries credentials
                    // exactly like `url`, so it is redacted exactly like it.
                    analysis_url: Some(
                        Url::parse(&format!(
                            "rtsp://admin:{secret_analysis_pw}@127.0.0.1/substream"
                        ))
                        .unwrap(),
                    ),
                    enabled: true,
                    max_fps: 0,
                    codec: None,
                },
                detector: CameraDetector {
                    prompts: vec![],
                    visual_prompts: vec![],
                    model_override: None,
                },
                behavior: CameraBehavior::default(),
                onvif: CameraOnvif {
                    endpoint: Some("http://192.168.1.64/onvif/device_service".into()),
                    username: Some(secret_user.into()),
                    password: Some(secret_pass.into()),
                },
                talk_down: CameraTalkDown {
                    speaker_present: true,
                    backchannel_codec: Some("PCMU".into()),
                    backchannel_url: Some(secret_backchannel.into()),
                },
                zones: vec![],
            })
            .await
            .unwrap();

        let env = build_envelope(&store, 42, "yolo", &Liveness::default(), None)
            .await
            .expect("build envelope");
        let json = serde_json::to_string(&env).expect("serialize envelope");

        // The camera URL is rtsp://, so "onvif" can only appear in the
        // serialized envelope if the credential blob leaked.
        assert!(
            !json.contains("onvif"),
            "camera_roster envelope must not mention onvif: {json}"
        );
        assert!(
            !json.contains(secret_user),
            "camera_roster envelope leaked the ONVIF username"
        );
        assert!(
            !json.contains(secret_pass),
            "camera_roster envelope leaked the ONVIF password"
        );
        assert!(
            !json.contains("talk_down") && !json.contains("backchannel"),
            "camera_roster envelope must not mention talk_down: {json}"
        );
        assert!(
            !json.contains(secret_backchannel),
            "camera_roster envelope leaked the talk-down backchannel URL"
        );
        assert!(
            !json.contains(secret_analysis_pw) && !json.contains("analysis_url"),
            "camera_roster envelope leaked the analysis stream URL: {json}"
        );
    }

    /// The wire field is "active detector kind on this camera", so a
    /// camera with no `model_override` must still report the engine
    /// default rather than omitting the field — otherwise the cloud
    /// console's Detector column is blank for every stock camera.
    #[tokio::test]
    async fn camera_roster_reports_effective_detector_kind() {
        use nexus_config::{
            CameraBehavior, CameraConfig, CameraDetector, CameraIngest, CameraOnvif,
            CameraTalkDown, ModelConfig, StoreConfig,
        };

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nexus.db");
        let store = Store::open(&StoreConfig {
            url: format!("sqlite://{}?mode=rwc", db_path.display()),
            ..StoreConfig::default()
        })
        .await
        .unwrap();

        let cam = |id: i64, name: &str, model_override: Option<ModelConfig>| CameraConfig {
            id,
            name: name.into(),
            ingest: CameraIngest {
                url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                analysis_url: None,
                enabled: true,
                max_fps: 0,
                codec: None,
            },
            detector: CameraDetector {
                prompts: vec![],
                visual_prompts: vec![],
                model_override,
            },
            behavior: CameraBehavior::default(),
            onvif: CameraOnvif::default(),
            talk_down: CameraTalkDown::default(),
            zones: vec![],
        };

        let overridden = ModelConfig {
            kind: "yoloe".into(),
            ..Default::default()
        };

        store.upsert_camera(&cam(1, "stock", None)).await.unwrap();
        store
            .upsert_camera(&cam(2, "custom", Some(overridden)))
            .await
            .unwrap();

        let env = build_envelope(&store, 7, "yolo_world", &Liveness::default(), None)
            .await
            .expect("build envelope");
        let EnvelopeBody::CameraRoster(payload) = env.body else {
            panic!("expected a camera_roster body");
        };

        let kind_of = |id: u64| {
            payload
                .cameras
                .iter()
                .find(|c| c.edge_camera_id == id)
                .unwrap_or_else(|| panic!("camera {id} missing from roster"))
                .model_kind
                .clone()
        };
        assert_eq!(kind_of(1).as_deref(), Some("yolo_world"));
        assert_eq!(kind_of(2).as_deref(), Some("yoloe"));
    }

    /// `CameraRosterEntry.online` is "Edge-observed liveness in the last
    /// frame-source pass" — derived from `FrameStatsRegistry`, which every
    /// spawned camera writes to regardless of live-view subscribers. This
    /// is the regression that would catch a mistaken switch to
    /// `live_view::stalled_cameras()`, which only tracks watched cameras
    /// and would misreport an unwatched-but-live camera as not online.
    #[tokio::test]
    async fn camera_roster_online_reflects_frame_stats_not_live_view() {
        use nexus_config::{
            CameraBehavior, CameraConfig, CameraDetector, CameraIngest, CameraOnvif,
            CameraTalkDown, StoreConfig,
        };

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nexus.db");
        let store = Store::open(&StoreConfig {
            url: format!("sqlite://{}?mode=rwc", db_path.display()),
            ..StoreConfig::default()
        })
        .await
        .unwrap();

        let cam = |id: i64, name: &str| CameraConfig {
            id,
            name: name.into(),
            ingest: CameraIngest {
                url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                analysis_url: None,
                enabled: true,
                max_fps: 0,
                codec: None,
            },
            detector: CameraDetector {
                prompts: vec![],
                visual_prompts: vec![],
                model_override: None,
            },
            behavior: CameraBehavior::default(),
            onvif: CameraOnvif::default(),
            talk_down: CameraTalkDown::default(),
            zones: vec![],
        };

        // Camera 1 produces frames but has no live-view subscriber at all
        // (nothing ever calls into `live_view` here). Camera 2 has never
        // produced a frame (e.g. still connecting).
        store
            .upsert_camera(&cam(1, "unwatched-live"))
            .await
            .unwrap();
        store.upsert_camera(&cam(2, "never-started")).await.unwrap();

        let frame_stats = FrameStatsRegistry::new();
        frame_stats.observe_frame(1, frame_stats.begin_session(1), Utc::now(), 960, 540);

        let now = Instant::now();
        let env = build_envelope(
            &store,
            1,
            "yolo",
            &Liveness::read(&frame_stats, &HashMap::from([(1, now), (2, now)]), now),
            None,
        )
        .await
        .expect("build envelope");
        let EnvelopeBody::CameraRoster(payload) = env.body else {
            panic!("expected a camera_roster body");
        };

        let online_of = |id: u64| {
            payload
                .cameras
                .iter()
                .find(|c| c.edge_camera_id == id)
                .unwrap_or_else(|| panic!("camera {id} missing from roster"))
                .online
        };
        assert_eq!(
            online_of(1),
            Some(true),
            "camera producing frames with no live-view subscriber must still report online"
        );
        assert_eq!(
            online_of(2),
            None,
            "camera with no frame yet, just after boot, is unknown, not offline"
        );
    }

    struct Capture(tokio::sync::mpsc::UnboundedSender<Envelope>);

    #[async_trait::async_trait]
    impl nexus_cloud_client::TunnelHandle for Capture {
        async fn send(&self, envelope: Envelope) -> Result<(), nexus_cloud_client::TunnelError> {
            let _ = self.0.send(envelope);
            Ok(())
        }
    }

    /// BUG-315 — the cloud derives `camera.offline` only from roster
    /// diffs, so the roster must go out when a camera's liveness flips
    /// and on every reconnect, with no `config.changed` involved. Before
    /// the fix the only triggers were startup, a camera edit and a
    /// failed-send retry, so a dead camera waited on an unrelated edit.
    #[tokio::test]
    async fn liveness_change_and_reconnect_publish_without_a_config_change() {
        use nexus_bus::BroadcastBus;
        use nexus_config::{
            CameraBehavior, CameraConfig, CameraDetector, CameraIngest, CameraOnvif,
            CameraTalkDown, StoreConfig,
        };
        use nexus_pipeline::stats::CAMERA_OFFLINE_AFTER_MS;
        use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
        use tokio::time::timeout;

        // Acks each roster like the cloud does, so an unacked re-send
        // cannot break the quiet periods below.
        async fn next_online(
            rx: &mut UnboundedReceiver<Envelope>,
            outbox: &TunnelOutbox,
            step: &str,
        ) -> Option<bool> {
            let env = timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap_or_else(|_| panic!("no camera_roster within 2 s: {step}"))
                .expect("capture open");
            let EnvelopeBody::CameraRoster(p) = env.body else {
                panic!("expected a camera_roster body");
            };
            outbox.record_roster_ack(p.roster_revision);
            p.cameras[0].online
        }
        async fn quiet(rx: &mut UnboundedReceiver<Envelope>) -> bool {
            timeout(Duration::from_millis(150), rx.recv())
                .await
                .is_err()
        }

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!(
                    "sqlite://{}?mode=rwc",
                    dir.path().join("nexus.db").display()
                ),
                ..StoreConfig::default()
            })
            .await
            .unwrap(),
        );
        store
            .upsert_camera(&CameraConfig {
                id: 1,
                name: "cam".into(),
                ingest: CameraIngest {
                    url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                    analysis_url: None,
                    enabled: true,
                    max_fps: 0,
                    codec: None,
                },
                detector: CameraDetector {
                    prompts: vec![],
                    visual_prompts: vec![],
                    model_override: None,
                },
                behavior: CameraBehavior::default(),
                onvif: CameraOnvif::default(),
                talk_down: CameraTalkDown::default(),
                zones: vec![],
            })
            .await
            .unwrap();

        let frame_stats = Arc::new(FrameStatsRegistry::new());
        let epoch = frame_stats.begin_session(1);
        frame_stats.observe_frame(1, epoch, Utc::now(), 960, 540);

        let outbox = Arc::new(TunnelOutbox::new());
        let (tx, mut rx) = unbounded_channel();
        outbox.set_handle(Some(Arc::new(Capture(tx))));

        // Shifting this clock ages the last frame without a 90 s wait.
        let skew_ms = Arc::new(AtomicU64::new(0));
        let clock = {
            let skew_ms = skew_ms.clone();
            move || Instant::now() + Duration::from_millis(skew_ms.load(Ordering::Relaxed))
        };
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(16));
        let task = tokio::spawn(run(
            store,
            bus.clone(),
            outbox.clone(),
            "yolo".into(),
            frame_stats.clone(),
            no_alpr(),
            Duration::from_millis(20),
            ALPR_REFRESH,
            clock,
        ));

        assert_eq!(
            next_online(&mut rx, &outbox, "startup roster").await,
            Some(true),
            "startup roster"
        );
        assert!(quiet(&mut rx).await, "nothing changed, nothing sent");

        // The camera goes dark: no frame for longer than the offline window.
        // Config churn of other kinds, faster than the tick, must not push
        // the check back.
        let churn = tokio::spawn(async move {
            loop {
                let _ = bus
                    .publish(topic::CONFIG_CHANGED, &serde_json::json!({"kind": "rules"}))
                    .await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        skew_ms.store(CAMERA_OFFLINE_AFTER_MS as u64 + 1_000, Ordering::Relaxed);
        assert_eq!(
            next_online(&mut rx, &outbox, "went offline").await,
            Some(false),
            "went offline"
        );
        assert!(quiet(&mut rx).await, "offline is sent once, not every tick");
        churn.abort();

        // Frames resume.
        skew_ms.store(0, Ordering::Relaxed);
        frame_stats.observe_frame(1, epoch, Utc::now(), 960, 540);
        assert_eq!(
            next_online(&mut rx, &outbox, "came back").await,
            Some(true),
            "came back"
        );

        // A reconnect quicker than one tick still re-sends: a roster queued
        // on the old socket may never have reached the cloud.
        let (tx2, mut rx2) = unbounded_channel();
        outbox.set_handle(None);
        outbox.set_handle(Some(Arc::new(Capture(tx2))));
        assert_eq!(
            next_online(&mut rx2, &outbox, "re-sent on reconnect").await,
            Some(true),
            "re-sent on reconnect"
        );
        assert!(quiet(&mut rx2).await, "once per reconnect");

        task.abort();
    }

    /// ft238 — the cloud raises "Camera stopped streaming" on any `online`
    /// true->false and keeps its stored value on `None`. An engine restart
    /// or a settings save restarts a camera's pipeline, which has no frame
    /// for a few seconds: that is unknown, not offline. A camera still
    /// without a frame once the offline window has passed is offline.
    #[tokio::test]
    async fn a_restarting_camera_is_unknown_until_the_offline_window_passes() {
        use nexus_bus::BroadcastBus;
        use nexus_config::{
            CameraBehavior, CameraConfig, CameraDetector, CameraIngest, CameraOnvif,
            CameraTalkDown, StoreConfig,
        };
        use nexus_pipeline::stats::CAMERA_OFFLINE_AFTER_MS;
        use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
        use tokio::time::timeout;

        async fn next_online(
            rx: &mut UnboundedReceiver<Envelope>,
            outbox: &TunnelOutbox,
            step: &str,
        ) -> Vec<Option<bool>> {
            let env = timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap_or_else(|_| panic!("no camera_roster within 2 s: {step}"))
                .expect("capture open");
            let EnvelopeBody::CameraRoster(p) = env.body else {
                panic!("expected a camera_roster body");
            };
            outbox.record_roster_ack(p.roster_revision);
            p.cameras.iter().map(|c| c.online).collect()
        }
        async fn quiet(rx: &mut UnboundedReceiver<Envelope>) -> bool {
            timeout(Duration::from_millis(150), rx.recv())
                .await
                .is_err()
        }

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!(
                    "sqlite://{}?mode=rwc",
                    dir.path().join("nexus.db").display()
                ),
                ..StoreConfig::default()
            })
            .await
            .unwrap(),
        );
        for id in [1, 2] {
            store
                .upsert_camera(&CameraConfig {
                    id,
                    name: format!("cam-{id}"),
                    ingest: CameraIngest {
                        url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                        analysis_url: None,
                        enabled: true,
                        max_fps: 0,
                        codec: None,
                    },
                    detector: CameraDetector {
                        prompts: vec![],
                        visual_prompts: vec![],
                        model_override: None,
                    },
                    behavior: CameraBehavior::default(),
                    onvif: CameraOnvif::default(),
                    talk_down: CameraTalkDown::default(),
                    zones: vec![],
                })
                .await
                .unwrap();
        }

        // Engine just restarted: camera 1's pipeline is up but not decoding
        // yet, camera 2's has not been spawned.
        let frame_stats = Arc::new(FrameStatsRegistry::new());
        let epoch = frame_stats.begin_session(1);

        let outbox = Arc::new(TunnelOutbox::new());
        let (tx, mut rx) = unbounded_channel();
        outbox.set_handle(Some(Arc::new(Capture(tx))));
        let skew_ms = Arc::new(AtomicU64::new(0));
        let clock = {
            let skew_ms = skew_ms.clone();
            move || Instant::now() + Duration::from_millis(skew_ms.load(Ordering::Relaxed))
        };
        let task = tokio::spawn(run(
            store,
            Arc::new(BroadcastBus::new(16)),
            outbox.clone(),
            "yolo".into(),
            frame_stats.clone(),
            no_alpr(),
            Duration::from_millis(20),
            ALPR_REFRESH,
            clock,
        ));

        assert_eq!(
            next_online(&mut rx, &outbox, "startup roster").await,
            [None, None],
            "starting after an engine restart, not offline"
        );
        assert!(quiet(&mut rx).await, "nothing changed, nothing sent");

        frame_stats.observe_frame(1, epoch, Utc::now(), 960, 540);
        assert_eq!(
            next_online(&mut rx, &outbox, "first frame").await,
            [Some(true), None],
            "first frame"
        );

        // A settings save restarts camera 1's pipeline.
        frame_stats.clear(1);
        assert_eq!(
            next_online(&mut rx, &outbox, "pipeline restart").await,
            [None, None],
            "restarting after a save, not offline"
        );
        frame_stats.begin_session(1);
        assert!(quiet(&mut rx).await, "the new session is still starting");

        // Neither camera produces a frame within the offline window.
        skew_ms.store(CAMERA_OFFLINE_AFTER_MS as u64 + 1_000, Ordering::Relaxed);
        assert_eq!(
            next_online(&mut rx, &outbox, "never came back").await,
            [Some(false), Some(false)],
            "never came back"
        );
        assert!(quiet(&mut rx).await, "offline is sent once, not every tick");

        task.abort();
    }

    /// A camera added after the engine has been up longer than the offline
    /// window has no pipeline session yet. Its window runs from when the
    /// publisher first saw it, not from boot, so it is not offline at once.
    #[tokio::test]
    async fn a_camera_added_long_after_boot_is_unknown_until_its_own_window_passes() {
        use nexus_bus::BroadcastBus;
        use nexus_config::{
            CameraBehavior, CameraConfig, CameraDetector, CameraIngest, CameraOnvif,
            CameraTalkDown, StoreConfig,
        };
        use nexus_pipeline::stats::CAMERA_OFFLINE_AFTER_MS;
        use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
        use tokio::time::timeout;

        async fn next_online(
            rx: &mut UnboundedReceiver<Envelope>,
            outbox: &TunnelOutbox,
            step: &str,
        ) -> Vec<Option<bool>> {
            let env = timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap_or_else(|_| panic!("no camera_roster within 2 s: {step}"))
                .expect("capture open");
            let EnvelopeBody::CameraRoster(p) = env.body else {
                panic!("expected a camera_roster body");
            };
            outbox.record_roster_ack(p.roster_revision);
            p.cameras.iter().map(|c| c.online).collect()
        }

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!(
                    "sqlite://{}?mode=rwc",
                    dir.path().join("nexus.db").display()
                ),
                ..StoreConfig::default()
            })
            .await
            .unwrap(),
        );
        let outbox = Arc::new(TunnelOutbox::new());
        let (tx, mut rx) = unbounded_channel();
        outbox.set_handle(Some(Arc::new(Capture(tx))));
        let skew_ms = Arc::new(AtomicU64::new(0));
        let clock = {
            let skew_ms = skew_ms.clone();
            move || Instant::now() + Duration::from_millis(skew_ms.load(Ordering::Relaxed))
        };
        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(16));
        let task = tokio::spawn(run(
            store.clone(),
            bus.clone(),
            outbox.clone(),
            "yolo".into(),
            Arc::new(FrameStatsRegistry::new()),
            no_alpr(),
            Duration::from_millis(20),
            ALPR_REFRESH,
            clock,
        ));
        assert_eq!(
            next_online(&mut rx, &outbox, "startup roster").await,
            Vec::<Option<bool>>::new(),
            "no cameras yet"
        );

        // The engine has been up past the window when the camera is added.
        let window_ms = CAMERA_OFFLINE_AFTER_MS as u64;
        skew_ms.store(window_ms + 1_000, Ordering::Relaxed);
        store
            .upsert_camera(&CameraConfig {
                id: 1,
                name: "added".into(),
                ingest: CameraIngest {
                    url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                    analysis_url: None,
                    enabled: true,
                    max_fps: 0,
                    codec: None,
                },
                detector: CameraDetector {
                    prompts: vec![],
                    visual_prompts: vec![],
                    model_override: None,
                },
                behavior: CameraBehavior::default(),
                onvif: CameraOnvif::default(),
                talk_down: CameraTalkDown::default(),
                zones: vec![],
            })
            .await
            .unwrap();
        bus.publish(
            topic::CONFIG_CHANGED,
            &serde_json::json!({ "kind": "camera", "action": "upsert", "camera_id": 1 }),
        )
        .await
        .unwrap();
        // Skip any roster that went out before the camera was in the store.
        let added = loop {
            let online = next_online(&mut rx, &outbox, "camera added").await;
            if !online.is_empty() {
                break online;
            }
        };
        assert_eq!(added, [None], "just added, not offline");

        // Its pipeline never decodes within its own window.
        skew_ms.store(2 * window_ms + 2_000, Ordering::Relaxed);
        assert_eq!(
            next_online(&mut rx, &outbox, "never started").await,
            [Some(false)],
            "its own window has passed"
        );

        task.abort();
    }

    /// BUG-315 option 2 — the gateway sends no ack when it fails to ingest
    /// a roster transiently and keeps the session up, so a roster counted
    /// as sent when it was queued could be lost for good. Until the cloud
    /// acks the latest revision, the publisher re-sends.
    #[tokio::test]
    async fn an_unacked_roster_is_re_sent_until_the_cloud_acks_it() {
        use nexus_bus::BroadcastBus;
        use nexus_config::StoreConfig;
        use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
        use tokio::time::timeout;

        async fn next_revision(rx: &mut UnboundedReceiver<Envelope>, step: &str) -> u64 {
            let env = timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap_or_else(|_| panic!("no camera_roster within 2 s: {step}"))
                .expect("capture open");
            let EnvelopeBody::CameraRoster(p) = env.body else {
                panic!("expected a camera_roster body");
            };
            p.roster_revision
        }

        // No cameras and no frames: liveness never changes, so only the
        // missing ack can trigger a send after startup.
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!(
                    "sqlite://{}?mode=rwc",
                    dir.path().join("nexus.db").display()
                ),
                ..StoreConfig::default()
            })
            .await
            .unwrap(),
        );
        let outbox = Arc::new(TunnelOutbox::new());
        let (tx, mut rx) = unbounded_channel();
        outbox.set_handle(Some(Arc::new(Capture(tx))));
        let task = tokio::spawn(run(
            store,
            Arc::new(BroadcastBus::new(16)),
            outbox.clone(),
            "yolo".into(),
            Arc::new(FrameStatsRegistry::new()),
            no_alpr(),
            Duration::from_millis(20),
            ALPR_REFRESH,
            Instant::now,
        ));

        let r1 = next_revision(&mut rx, "startup roster").await;
        let r2 = next_revision(&mut rx, "re-sent while unacked").await;
        assert!(r2 > r1, "a re-send carries a fresh revision");

        // An ack for an older revision does not settle the latest one.
        outbox.record_roster_ack(r1);
        let r3 = next_revision(&mut rx, "re-sent after an older ack").await;
        assert!(r3 > r2, "a re-send carries a fresh revision");

        outbox.record_roster_ack(r3);
        assert!(
            timeout(Duration::from_millis(150), rx.recv())
                .await
                .is_err(),
            "acked, so nothing more is sent"
        );

        task.abort();
    }

    // ── SPEC-252: the camera's ALPR mode and readiness counts ──

    fn alpr_camera(id: i64, mode: nexus_config::AlprMode) -> nexus_config::CameraConfig {
        use nexus_config::{
            CameraBehavior, CameraConfig, CameraDetector, CameraIngest, CameraOnvif, CameraTalkDown,
        };
        CameraConfig {
            id,
            name: format!("cam-{id}"),
            ingest: CameraIngest {
                url: Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                analysis_url: None,
                enabled: true,
                max_fps: 0,
                codec: None,
            },
            detector: CameraDetector {
                prompts: vec![],
                visual_prompts: vec![],
                model_override: None,
            },
            behavior: CameraBehavior {
                alpr_mode: mode,
                ..CameraBehavior::default()
            },
            onvif: CameraOnvif::default(),
            talk_down: CameraTalkDown::default(),
            zones: vec![],
        }
    }

    async fn alpr_store() -> (Arc<Store>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&nexus_config::StoreConfig {
            url: format!(
                "sqlite://{}?mode=rwc",
                dir.path().join("nexus.db").display()
            ),
            ..nexus_config::StoreConfig::default()
        })
        .await
        .unwrap();
        (Arc::new(store), dir)
    }

    fn no_alpr() -> AlprHandle {
        crate::alpr_worker::AlprWorker::spawn(None, Some("cpu")).1
    }

    /// The next roster's `alpr` per camera, acked like the cloud does.
    async fn next_alpr(
        rx: &mut tokio::sync::mpsc::UnboundedReceiver<Envelope>,
        outbox: &TunnelOutbox,
        step: &str,
    ) -> Vec<Option<nexus_cloud_protocol::v1::CameraAlprStatus>> {
        let env = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no camera_roster within 2 s: {step}"))
            .expect("capture open");
        let EnvelopeBody::CameraRoster(p) = env.body else {
            panic!("expected a camera_roster body");
        };
        outbox.record_roster_ack(p.roster_revision);
        p.cameras.into_iter().map(|c| c.alpr).collect()
    }

    /// An older gateway rejects a roster carrying `alpr`, so it goes only
    /// once the cloud advertises `camera_roster_alpr`, and the roster is sent
    /// again as soon as it does.
    #[tokio::test]
    async fn alpr_is_sent_only_once_the_cloud_advertises_it() {
        use nexus_bus::BroadcastBus;
        let (store, _dir) = alpr_store().await;
        store
            .upsert_camera(&alpr_camera(1, nexus_config::AlprMode::Shadow))
            .await
            .unwrap();
        let outbox = Arc::new(TunnelOutbox::new());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        outbox.set_handle(Some(Arc::new(Capture(tx))));
        let task = tokio::spawn(run(
            store,
            Arc::new(BroadcastBus::new(16)),
            outbox.clone(),
            "yolo".into(),
            Arc::new(FrameStatsRegistry::new()),
            no_alpr(),
            Duration::from_millis(20),
            Duration::from_secs(3600),
            Instant::now,
        ));
        assert_eq!(
            next_alpr(&mut rx, &outbox, "startup").await,
            [None],
            "no tag, no alpr"
        );
        outbox.update_caps(Some(&[
            nexus_cloud_client::outbox::caps::CAMERA_ROSTER_ALPR.to_string(),
        ]));
        let alpr = next_alpr(&mut rx, &outbox, "tag advertised").await;
        assert_eq!(alpr[0].as_ref().map(|a| a.mode.as_str()), Some("shadow"));
        task.abort();
    }

    /// An off camera reports its mode only, even with counts still held; a
    /// shadow camera reports its counts, and never the text it read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_off_camera_reports_its_mode_only_and_a_shadow_one_its_counts() {
        use crate::alpr_worker::tests::{handle_after_a_marker_pass, MARKER};
        let alpr = handle_after_a_marker_pass().await;
        let (store, _dir) = alpr_store().await;

        store
            .upsert_camera(&alpr_camera(1, nexus_config::AlprMode::Shadow))
            .await
            .unwrap();
        let env = build_envelope(&store, 1, "yolo", &Liveness::default(), Some(&alpr))
            .await
            .unwrap();
        let json = serde_json::to_string(&env).unwrap();
        assert!(!json.contains(MARKER), "{json}");
        let EnvelopeBody::CameraRoster(p) = env.body else {
            panic!("expected a camera_roster body");
        };
        let shadow = p.cameras[0].alpr.clone().expect("alpr");
        assert_eq!(shadow.mode, "shadow");
        assert_eq!(
            (shadow.tracks, shadow.tracks_read, shadow.median_plate_px),
            (Some(1), Some(1), Some(300))
        );

        store
            .upsert_camera(&alpr_camera(1, nexus_config::AlprMode::Off))
            .await
            .unwrap();
        let env = build_envelope(&store, 2, "yolo", &Liveness::default(), Some(&alpr))
            .await
            .unwrap();
        let EnvelopeBody::CameraRoster(p) = env.body else {
            panic!("expected a camera_roster body");
        };
        assert_eq!(
            serde_json::to_value(&p.cameras[0].alpr).unwrap(),
            serde_json::json!({"mode": "off"})
        );
    }

    /// The counts are refreshed on their own cadence while a camera is not
    /// off, and not at all while every camera is.
    #[tokio::test]
    async fn the_periodic_alpr_roster_goes_only_while_a_camera_is_not_off() {
        use nexus_bus::BroadcastBus;
        let (store, _dir) = alpr_store().await;
        store
            .upsert_camera(&alpr_camera(1, nexus_config::AlprMode::Off))
            .await
            .unwrap();
        let outbox = Arc::new(TunnelOutbox::new());
        outbox.update_caps(Some(&[
            nexus_cloud_client::outbox::caps::CAMERA_ROSTER_ALPR.to_string(),
        ]));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        outbox.set_handle(Some(Arc::new(Capture(tx))));
        let every = Duration::from_millis(60);
        let task = tokio::spawn(run(
            store.clone(),
            Arc::new(BroadcastBus::new(16)),
            outbox.clone(),
            "yolo".into(),
            Arc::new(FrameStatsRegistry::new()),
            no_alpr(),
            Duration::from_millis(20),
            every,
            Instant::now,
        ));
        async fn quiet(
            rx: &mut tokio::sync::mpsc::UnboundedReceiver<Envelope>,
            wait: Duration,
        ) -> bool {
            tokio::time::timeout(wait, rx.recv()).await.is_err()
        }
        next_alpr(&mut rx, &outbox, "startup").await;
        assert!(
            quiet(&mut rx, every * 4).await,
            "every camera off: nothing periodic"
        );

        // Stored without a config.changed, so only the periodic send sees it.
        store
            .upsert_camera(&alpr_camera(1, nexus_config::AlprMode::Shadow))
            .await
            .unwrap();
        for step in ["first refresh", "second refresh"] {
            let alpr = next_alpr(&mut rx, &outbox, step).await;
            assert_eq!(alpr[0].as_ref().map(|a| a.mode.as_str()), Some("shadow"));
        }

        store
            .upsert_camera(&alpr_camera(1, nexus_config::AlprMode::Off))
            .await
            .unwrap();
        // One refresh may already be on its way: ack whatever comes.
        let until = tokio::time::Instant::now() + every * 2;
        while let Ok(Some(env)) = tokio::time::timeout_at(until, rx.recv()).await {
            if let EnvelopeBody::CameraRoster(p) = env.body {
                outbox.record_roster_ack(p.roster_revision);
            }
        }
        assert!(
            quiet(&mut rx, every * 4).await,
            "back to off: nothing periodic"
        );
        task.abort();
    }
}
