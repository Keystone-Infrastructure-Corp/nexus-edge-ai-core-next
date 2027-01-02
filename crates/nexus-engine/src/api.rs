//! In-process HTTP API.
//!
//! Routes:
//!
//! * `GET  /api/v1/health`
//! * `GET  /api/v1/cameras`
//! * `PUT  /api/v1/cameras/:id`
//! * `DELETE /api/v1/cameras/:id`
//! * `GET  /api/v1/cameras/:id/frames/latest`        — JPEG snapshot
//! * `GET  /api/v1/cameras/:id/frames/latest.json`   — metadata for that snapshot
//! * `GET  /api/v1/rules`                            — with `unresolved_zones` (SPEC-223)
//! * `PUT  /api/v1/rules/:id`
//! * `DELETE /api/v1/rules/:id`
//! * `POST /api/v1/rules/validate`                  — compile-only CEL check
//! * `POST /api/v1/rules/preview`                   — replay against motion_events
//! * `GET  /api/v1/events?limit=N`
//! * `GET  /api/v1/stream/metadata`                  — SSE
//! * `GET  /api/v1/stream/events`                    — SSE
//! * `GET  /api/v1/backends`                         — DetectorPool slot status (OPS-1)
//! * `GET  /api/v1/admin/live/status`                — per-camera LBR pump state (BUG-057)
//!
//! Everything else is served from the UI directory via [`tower_http::services::ServeDir`].

use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::Json;
use axum::Router;
use futures::stream::StreamExt;
use nexus_bus::{topic, Bus, BusExt};
use nexus_config::{CameraConfig, RuleConfig};
use nexus_inference::{BackendStatus, DetectorPool};
use nexus_pipeline::{LatestFrameCache, StaticAnchorClearRegistry};
use nexus_rules::{CelEngine, RuleEngine, RuleEvaluator};
use nexus_store::Store;
use nexus_types::{
    AlertEvent, CameraId, FrameMetadata, FrameMetadataLite, RuleId, StaticAnchor,
    StaticAnchorsResponse,
};
use tower_http::compression::CompressionLayer;
use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};
use tower_http::trace::TraceLayer;

use crate::admin_auth::{self, AdminAuthState};
use crate::cold_read_cache::CacheJobs;
use crate::discovery::{self, DiscoverySessions};

mod clips;
mod oauth;

use clips::{get_clip, get_clip_thumbnail, get_clip_tracks, get_event_clip_lookup};
use oauth::{oauth_callback, oauth_status, start_oauth};

#[derive(Clone)]
pub struct ApiState {
    pub store: Arc<Store>,
    pub bus: Arc<dyn Bus>,
    /// The `host:port` the HTTP server is *currently* bound to
    /// (after the boot-time precedence sweep — see
    /// `crate::admin_runtime::resolve_persisted_bind`). Used by
    /// `GET /v1/admin/server/bind` to surface the active value
    /// alongside any pending override that hasn't been picked
    /// up yet because the operator hasn't restarted.
    pub current_bind: String,
    /// What the optional second listener (`server.ui_bind` in
    /// `nexus.toml`, override key `ui_bind` in
    /// `engine_runtime_settings`) is currently bound to.
    /// `None` = no second listener was started at boot, either
    /// because TOML didn't define it or because the operator
    /// persisted an explicit "off" via the admin surface.
    /// Surfaced verbatim by `GET /v1/admin/server/bind` so the UI
    /// can render "currently off / will be on after restart"
    /// transitions without inferring state from
    /// `engine_runtime_settings` shape.
    pub current_ui_bind: Option<String>,
    /// Shared with every per-camera supervisor. The admin
    /// `PUT /api/v1/rules/:id` + `DELETE /api/v1/rules/:id` handlers
    /// call `reload()` on this after the DB write so rule edits
    /// take effect on the next frame without an engine restart.
    /// Without this wire-up the engine kept evaluating with the
    /// rules it compiled at boot, silently ignoring every edit
    /// the operator made through the UI.
    pub evaluator: Arc<RuleEvaluator>,
    pub cache: Arc<LatestFrameCache>,
    /// M-Admin Phase 0 closeout — per-camera frame statistics
    /// (fps EMA, last-frame timestamp, source dims). Shared with
    /// every supervisor task; updated on every received frame.
    /// Read by `GET /v1/cameras/:id/stats` and surfaced on the
    /// merged camera list response.
    pub frame_stats: Arc<nexus_pipeline::FrameStatsRegistry>,
    pub decode_health: Arc<nexus_pipeline::DecodeHealthRegistry>,
    /// SPEC-069 Phase 1 (P3) — which URL each camera's analysis pipeline
    /// is actually reading right now, written by `SharedRtspSource::run`.
    /// Read by `GET /v1/cameras/:id/stats` and the batch stats endpoint
    /// as `analysis_stream`.
    pub analysis_stream: Arc<nexus_pipeline::AnalysisStreamRegistry>,
    pub pool: Option<Arc<DetectorPool>>,
    pub ui_root: PathBuf,
    /// Shared with the per-camera supervisors + the storage_safety
    /// loop. The /api/v1/storage/local endpoint reads `is_panic()` +
    /// `kind()` to surface the recorder state in the UI; /api/v1/clips/:id
    /// uses `kind()` to decide whether to return a 503 stub error
    /// (Stage A) or stream the file (Stage B).
    pub recorder: Arc<dyn nexus_pipeline::ClipRecorder>,
    /// Filesystem root that `motion_clips.path` is relative to.
    /// Used by /api/v1/storage/local for the StatvfsProbe + by
    /// /api/v1/clips/:id to compute the absolute path.
    pub clips_dir: PathBuf,
    /// Configured watermark thresholds — surfaced verbatim by
    /// /api/v1/storage/local so the UI can render the same gauge
    /// the engine is using.
    pub low_watermark_pct: u8,
    pub panic_watermark_pct: u8,
    /// M2.2 cold-mirror registry. Shared with the cold replicator;
    /// `Registry::replace_all()` is called by the admin
    /// `PUT|DELETE /api/v1/admin/storage/backends` handlers so
    /// runtime changes take effect on the next replicator tick
    /// without an engine restart.
    pub registry: nexus_storage::Registry,
    /// M2.2 Phase 4 — cold-read transient cache. When a soft-evicted
    /// clip is requested the API streams from cold AND fires a
    /// background rehydrate so the next request hits the local
    /// fast path again. The `CacheJobs` instance internally holds
    /// its own clone of the watermark signal and refuses to start
    /// jobs while the safety FSM is at Low or Panic.
    pub cache_jobs: CacheJobs,
    /// M2.2 Phase 3 — USB hot-plug registry. Shared with the
    /// `usb_watch` task and the recorder. The
    /// `GET /api/v1/storage` handler reads `list()` to surface
    /// attached `NEXUS_*`-labeled volumes so the UI can show what
    /// the recorder is about to write to.
    pub usb_registry: crate::usb_watch::UsbRegistry,
    /// Live handle on `cfg.runtime.clips.preferred_usb_label` that
    /// is shared with the recorder. The recorder reads the current
    /// value at every `open()` call; the new admin endpoint
    /// `PUT /api/v1/admin/runtime/usb_preferred` mutates it. Holds
    /// an `Arc<ArcSwapOption<String>>` internally so updates are
    /// lock-free.
    pub preferred_usb_label: nexus_pipeline::recorder::PreferredUsbLabel,
    /// HS256 bearer verifier shared with the core-next UI's admin
    /// tabs (M2.2 Phase 2 step 12). Gates every write under
    /// `/api/v1/admin/*` (except the OAuth `/callback` redirect
    /// from Google / Microsoft, which authenticates via the
    /// unguessable `state` token instead). Built once at engine
    /// boot from `auth.admin_secret_path` (or the
    /// `NEXUS_ADMIN_BEARER_ALLOW_REMOTE` env-var fallback). Cheap
    /// to clone — `Arc` shares the underlying `DecodingKey`.
    pub admin_auth: Arc<AdminAuthState>,
    /// M2.2 closeout — in-memory cache for pending OAuth
    /// auth-code sessions. The `start`, `callback`, and `status`
    /// handlers under `/api/v1/admin/oauth/*` read+write this so
    /// the three-leg consent flow can hand state between requests
    /// without ever putting a refresh token in the browser.
    pub oauth_sessions: crate::oauth_sessions::OAuthSessions,
    /// M-Admin Phase 1B — in-memory registry of camera-discovery
    /// sessions (ONVIF WS-Discovery + CIDR sweep). The four
    /// `/api/v1/admin/discovery/*` handlers all read from this;
    /// a background sweep evicts entries older than
    /// [`crate::discovery::SESSION_TTL`]. Cheap to clone — wraps
    /// an `Arc<DashMap<Uuid, _>>` internally.
    pub discovery_sessions: DiscoverySessions,
    /// M-Admin Phase 5 — detector prompt catalog. Boot-time
    /// snapshot of every kind the [`InferenceRouter`] knows about
    /// plus its vocabulary (read from `models-manifest.json` for
    /// open-vocab detectors, hard-coded for closed-vocab COCO).
    /// Served verbatim by `GET /api/v1/models/prompts`; the UI
    /// uses it so the camera + rules forms show the labels the
    /// active detector actually emits instead of a stale
    /// hard-coded list. Cheap to clone — wraps the whole catalog
    /// in a single Arc.
    pub model_prompts: Arc<crate::models_catalog::ModelPromptsCatalog>,
    /// M7 Step 6 — alert sink registry shared with the
    /// dispatcher. The `GET /api/v1/admin/sinks/health` handler
    /// uses [`nexus_sinks::SinkRegistry::ids`] to ensure the
    /// response carries a card per *configured* sink, even when
    /// that sink hasn't seen traffic in the requested window
    /// (so the UI doesn't appear to forget a freshly-added sink
    /// just because no alerts have fired yet).
    pub sink_registry: Arc<nexus_sinks::SinkRegistry>,
    /// BUG-048 — liveness counters for the sink dispatcher's drain
    /// loop, written by the dispatcher task and read by
    /// `GET /api/v1/admin/sinks/health`. The per-sink delivery counts
    /// alone cannot distinguish "no alerts fired" from "the drain loop
    /// is wedged"; this can.
    pub dispatcher_health: Arc<nexus_sinks::dispatcher::DispatcherHealth>,
    /// BUG-057 — Phase 10 LBR pump manager, read by
    /// `GET /api/v1/admin/live/status`. The pump's failure mode is silence,
    /// so without a read surface the only way to tell a stalled source from
    /// a quiet scene was to attach to a live box.
    pub live_view: Arc<crate::live_view::LiveViewManager>,
    /// The health roll-up `GET /api/v1/health` reports. The same `Arc` the
    /// cloud tunnel's heartbeat reports, so the two cannot disagree.
    pub health: Arc<crate::cloud_tunnel::EngineHealth>,
    /// File-defined sinks (`nexus.toml` `[[sinks]]`), snapshot at
    /// boot. The `GET /v1/admin/sinks` handler merges these with the
    /// runtime `alert_sinks` db rows so the console can show which
    /// sinks are pinned in config (read-only) vs cloud-managed
    /// (editable). Cheap to clone — an `Arc<Vec<…>>`.
    pub file_sinks: Arc<Vec<nexus_config::SinkConfig>>,
    /// M6 Phase 2 Step 2.7 — failed-login lockout policy.
    /// Snapshot of `runtime.auth.lockout` at engine boot;
    /// consumed by `auth::login::post_login` via the
    /// `LoginState::from_ref` bridge. Cheap to clone — three
    /// u32 fields.
    pub lockout: nexus_config::LockoutConfig,
    /// M6 Phase 2 Step 2.9 — auth-mode snapshot. Surfaced by
    /// the unauthenticated `GET /api/v1/auth/info` endpoint so
    /// the UI can decide which login form to render (paste-a-
    /// dev-token vs. username+password vs. OIDC redirect).
    /// Snapshot at boot — mode changes require a restart.
    pub auth_mode: nexus_config::AuthMode,
    /// M6 Phase 3 Step 3.3 — OIDC login state. `Some` iff
    /// `cfg.auth.mode` allows OIDC AND `cfg.auth.oidc` is set
    /// AND `OidcClient::discover` succeeded at boot. The two
    /// `/v1/auth/oidc/{start,callback}` handlers extract this
    /// via `FromRef`; the router only mounts those routes when
    /// this Option is `Some`, so the handlers can `.expect()`.
    pub oidc_login: Option<crate::auth::oidc_login::OidcLoginState>,
    /// M6 Phase 3 Step 3.3 UI — display label for the
    /// "Sign in with X" button on the login overlay.
    /// `Some(label)` only when `oidc_login.is_some()` (i.e.
    /// the OIDC routes are actually mounted); falls back to
    /// `"single sign-on"` when the operator left
    /// `[auth.oidc.display_name]` unset. `None` whenever the
    /// SPA must NOT render the OIDC button — discovery
    /// failed, no `[auth.oidc]` block, or mode disallows OIDC.
    pub oidc_display_name: Option<String>,
    /// M3.1 Phase H — visual-prompts admin runtime state
    /// (upload dir, encoder ONNX path, encoder lazy-init
    /// handle). Built at boot from `cfg.runtime` +
    /// `cfg.inference`; see
    /// [`crate::visual_prompts_admin::VisualPromptsAdminState`].
    pub visual_prompts: crate::visual_prompts_admin::VisualPromptsAdminState,
    /// M-Admin Phase 0 follow-up — boot-time effective
    /// inference model configuration (after any
    /// `engine_runtime_settings.inference_model_json`
    /// override has been merged onto `nexus.toml`). Returned
    /// by `GET /v1/admin/server/inference` so the admin UI
    /// can render the active values + diff against any
    /// pending override the operator has saved since.
    /// Restart-required: this value never changes for the
    /// lifetime of the process.
    pub current_inference_model: Arc<nexus_config::ModelConfig>,
    /// The engine's running inference router, read only for which layer a
    /// camera really runs on (SPEC-093 stats and the reprobe floor).
    pub inference_router: Arc<nexus_inference::InferenceRouter>,
    /// `cfg.runtime.state_dir` snapshot — root directory the
    /// engine writes per-camera anchor registries
    /// (`static_objects/cam-<id>.json`) and other long-lived
    /// state under. Read by
    /// `GET /api/v1/cameras/:id/static-anchors` so the viewer
    /// can overlay the persisted static-object map on top of
    /// the live JPEG without round-tripping through the
    /// supervisor.
    pub state_dir: PathBuf,
    /// Operator-initiated static-anchor wipe signal shared with
    /// every camera supervisor. Bumped by
    /// `DELETE /api/v1/cameras/:id/static-anchors`; the supervisor
    /// polls per-frame and invokes
    /// `StaticObjectFilter::clear` (in-memory + on-disk) on the
    /// next iteration after a delta. See
    /// `nexus_pipeline::static_clear` for the rationale.
    pub static_clear: Arc<StaticAnchorClearRegistry>,
    /// Boot-time snapshot of
    /// `cfg.tracker.static_object.anchor_ttl_secs` — the engine-wide
    /// fallback used when a camera has
    /// `behavior.anchor_ttl_secs = None`. Surfaced verbatim by
    /// `GET /api/v1/system/static-object-defaults` so the camera
    /// settings form can render "Engine default: Ns" next to the
    /// per-camera override input.
    pub default_anchor_ttl_secs: u32,
    /// M-Admin Network — in-flight `netplan try`-style apply
    /// session registry. Holds at most one pending apply at any
    /// time; the rollback timer auto-reverts after
    /// [`crate::network::apply::ROLLBACK_TIMEOUT`] unless the
    /// operator calls `POST /v1/admin/network/plan/confirm`.
    /// Cheap to clone (`Arc<Mutex<...>>` internally).
    pub network_apply: crate::network::apply::ApplyRegistry,
    /// M-Cloud Phase 1.16 — wake the
    /// [`crate::cloud_tunnel::spawn_tunnel`] supervisor when the
    /// admin `POST /v1/admin/cloud/enroll` handler persists a fresh
    /// `cloud_enrollment` row. The supervisor parks on this Notify
    /// while no enrollment is present, so a first-time enrollment
    /// activates the WSS tunnel within seconds without an engine
    /// restart. Re-enrollment of an *already-connected* engine
    /// still requires a restart to swap the live cert material —
    /// the Notify is only consulted in the supervisor's
    /// pre-connection wait state.
    pub cloud_enrollment_changed: Arc<tokio::sync::Notify>,
    /// Shared handle on the outbound tunnel session — held by the
    /// cloud_tunnel supervisor and used here only for the
    /// read-only `is_connected()` probe surfaced by
    /// `GET /api/v1/cloud/status`. When the engine is built without
    /// any enrollment, the outbox lives but `is_connected()` stays
    /// `false` forever — that's what powers the "cloud:
    /// unenrolled / disconnected / connected" pill in the topbar.
    pub cloud_outbox: Arc<nexus_cloud_client::TunnelOutbox>,
    /// Phase 5.6 · R7 — boot-time snapshot of `[reid]` so the
    /// `/v1/admin/reid/status` admin diagnostic page can render
    /// the configured model id, dim, cadence, etc. alongside the
    /// live per-camera emit counters. Restart-required: this
    /// value never changes for the lifetime of the process.
    pub reid_config: Arc<nexus_config::ReidConfig>,
    /// Every re-ID model with the file this core would load for it, from
    /// [`crate::admin_runtime::reid_model_files`]. The list is fixed at boot;
    /// whether a file is present is checked on each request.
    pub reid_models: Arc<Vec<(nexus_config::ReidModel, PathBuf)>>,
    /// The id of the extractor that opened at boot, `mock_…` when no model
    /// could. With re-ID off nothing is opened and this is the model set.
    pub reid_running_model_id: Arc<str>,
    /// Why the model that should run at boot did not.
    pub reid_model_error: Option<Arc<str>>,
    /// Phase 7.6.6 — whether the generic LAN device proxy
    /// (`POST /v1/admin/proxy`) is enabled. Sourced from
    /// `[lan_proxy] enabled` at boot; defaults `false` (the feature
    /// is opt-in per REPO_BOUNDARY R5c §5). When `false`,
    /// `crate::lan_proxy::proxy_request` rejects every call.
    pub lan_proxy_enabled: bool,
    /// The live remote-access switch, shared with the cloud tunnel's
    /// shell manager and the RPC handler's owner-only toggle. Gates the
    /// sshd control surface exposed to the cloud
    /// (`POST /v1/admin/remote-access/restart-sshd`) and backs
    /// `GET /v1/admin/remote_access`. Live, not a boot snapshot.
    pub remote_access: Arc<crate::remote_shell::RemoteAccess>,
    /// Phase 5.6 · R7 — shared with the `CloudEntitySightingHook`
    /// worker (writer) and the `/v1/admin/reid/status` endpoint
    /// (reader). Always present even when `reid.enabled = false`
    /// so the response shape is stable; the snapshot is just
    /// empty in that case.
    pub reid_stats: Arc<crate::cloud_sighting::ReidStatsRegistry>,
    /// ADR-091 — the talk-down sessions, at most one per speaker. Read by
    /// the talk-down GET (`busy`) and driven by its start/stop and the
    /// speaker test in `crate::speakers_admin`.
    pub talkdown: crate::talkdown::session::TalkdownSessions,
    /// SPEC-252 — the plate pipeline worker, read by the camera stats for
    /// whether it runs and why not.
    pub alpr_handle: crate::alpr_worker::AlprHandle,
    /// SPEC-253 — the org's plate key, removed by the enrolment handlers in
    /// `crate::admin_cloud`.
    pub plate_keys: Arc<crate::plate_key::PlateKeyStore>,
    /// SPEC-255 — the org's plate lists, removed with the plate key.
    pub plate_lists: Arc<crate::plate_list_store::PlateListStore>,
}

pub fn router(state: ApiState) -> Router {
    // Admin writes — gated by HS256 bearer JWT (or loopback /
    // env-var fallback when no admin secret is configured).
    // Split into its own sub-router so the middleware fires only
    // on these routes; `route_layer` (vs `layer`) keeps 404s
    // outside the gate.
    let admin = Router::new()
        // Storage snapshot mirror under `/v1/admin/storage` — same
        // handler as the public `/v1/storage` GET below, surfaced
        // under the admin gate so the cloud console (which only
        // proxies `/admin/*` paths) can render the Storage tab in
        // a single round-trip. Read-only.
        .route("/v1/admin/storage", get(get_storage))
        // The public rules read, mirrored where the console reaches it, for
        // each rule's unresolved zones (SPEC-223). Read-only.
        .route("/v1/admin/rules", get(list_rules))
        .route("/v1/admin/storage/cold", put(put_storage_cold))
        .route(
            "/v1/admin/storage/backends/{handle}",
            put(put_storage_backend).delete(delete_storage_backend),
        )
        // M2.2 closeout: live USB preferred-label editor. Persists
        // to `engine_runtime_settings` and updates the shared
        // PreferredUsbLabel handle in one go so the next clip
        // honours the change without a restart.
        .route("/v1/admin/runtime/usb_preferred", put(put_usb_preferred))
        // M7 Step 6 — global delivery settings (singleton). GET
        // is admin-gated for symmetry with PUT (the schedule
        // shape is mildly sensitive operational info). PUT
        // emits `delivery.settings.changed` on the bus; the
        // `delivery_reload` task in main.rs re-hydrates the
        // dispatcher's policy cache without a restart.
        .route(
            "/v1/admin/delivery",
            get(get_admin_delivery).put(put_admin_delivery),
        )
        // M7 Step 6 — sinks health card. Per-sink status counts
        // over a 1h + 24h window, plus the registry list so
        // configured-but-quiet sinks still get a card.
        .route("/v1/admin/sinks/health", get(get_admin_sinks_health))
        // BUG-057 — per-camera LBR pump state. Answers "is this cell frozen
        // because the scene is static, or because the source died?" in one
        // curl instead of a live-box investigation.
        .route("/v1/admin/live/status", get(get_admin_live_status))
        .route("/v1/admin/hailo/probe", get(crate::hailo::get_probe))
        // M7 cloud-managed sinks — runtime CRUD over the
        // alert-delivery sink set. `GET /v1/admin/sinks` lists the
        // effective set (file ∪ db, secrets redacted, source +
        // active annotated). Per-item writes live under
        // `…/sinks/config/{kind}/{name}` (two path segments instead
        // of a colon-joined id) so the param routes never sit as a
        // sibling of the `sinks/health` literal — matchit treats a
        // same-depth literal-vs-param overlap as a 405 (see the
        // discovery routes' `sessions/` prefix note above). PUT
        // upserts + DELETE removes a db sink, each emitting
        // `sink.config.changed`; the `sinks_reload` task in main.rs
        // rebuilds the live `SinkRegistry` without a restart.
        .route("/v1/admin/sinks", get(get_admin_sinks))
        .route(
            "/v1/admin/sinks/config/{kind}/{name}",
            put(put_admin_sink).delete(delete_admin_sink),
        )
        // M7 — on-demand sink delivery test. POSTs a synthetic,
        // clearly-labelled "Nexus sink test" alert straight through
        // the LIVE sink instance (bypassing the outbox) so an
        // operator can verify a configured sink end-to-end from the
        // console at any time. Sits one segment deeper than the
        // `config/{kind}/{name}` param route (literal `test` suffix),
        // so it never collides with the PUT/DELETE sibling.
        .route(
            "/v1/admin/sinks/config/{kind}/{name}/test",
            axum::routing::post(post_admin_sink_test),
        )
        // Phase 5.6 · R7 — per-camera re-ID emit telemetry +
        // [reid] config snapshot. Drives the `/admin/reid`
        // local diagnostic page. Returns shape-stable JSON
        // regardless of whether reid is enabled, so the UI can
        // render a clear "feature off" empty state.
        .route("/v1/admin/reid/status", get(get_admin_reid_status))
        // M-Dashboard follow-up — rolling 7-day host-metrics history for
        // the cloud console's per-core trend view. Admin-gated (reached
        // via the cloud `/admin/*` passthrough proxy, viewer+ RBAC'd
        // cloud-side). Read-only host telemetry; see
        // [`crate::system_metrics::get_metrics_history`].
        .route(
            "/v1/admin/system/metrics-history",
            get(crate::system_metrics::get_metrics_history),
        )
        // Wedge Phase 5.6 follow-up — re-ID master switch and model
        // writer. Restart-required (the worker's ORT session is built
        // once at boot); persists to `engine_runtime_settings`
        // (`reid_enabled`, `reid_model_id`) and returns
        // `{ restart_required: true }`. The cloud console reaches this
        // via the generic `/admin/*` passthrough proxy, so a
        // human-initiated enable carries a verified actor_token.
        .route(
            "/v1/admin/reid/config",
            put(crate::admin_runtime::put_reid_config),
        )
        // Dual-transport live view — HD transport selector (`sfu` | `moq`).
        // GET returns the persisted value; PUT persists it to
        // `engine_runtime_settings.hd_transport` and it takes effect within
        // one heartbeat (the pump re-reads it) — no restart. The cloud
        // fleet-apply path reaches PUT via the generic `/admin/*` passthrough
        // proxy, so a human-initiated flip carries a verified actor_token.
        .route(
            "/v1/admin/live-view/transport",
            get(crate::admin_runtime::get_live_view_transport)
                .put(crate::admin_runtime::put_live_view_transport),
        )
        // M2.2 closeout: core-next-native OAuth auth-code dance for
        // cloud cold backends. `start` and `status` are gated; the
        // `callback` route is registered outside the gate (the
        // browser hitting it after consent has no admin bearer; it
        // authenticates via the unguessable `state` token from
        // `start`).
        .route(
            "/v1/admin/oauth/{provider}/start",
            axum::routing::post(start_oauth),
        )
        .route("/v1/admin/oauth/status", get(oauth_status))
        // M-Admin Phase 1B — camera discovery (ONVIF + CIDR sweep).
        // All four routes spawn / read from the shared
        // `discovery_sessions` registry on `ApiState`.
        //
        // Path layout note: the session-poll + probe-rtsp routes
        // live under `…/discovery/sessions/{session_id}` (not
        // `…/discovery/{session_id}`). With the literals `onvif`
        // and `scan` as siblings of a same-depth `{session_id}`
        // param, axum's matchit router treated an incoming
        // `POST /v1/admin/discovery/onvif` as matching the param
        // route (which only has GET registered) and returned 405
        // — silently breaking the Discover dialog. The `sessions/`
        // prefix removes the overlap; see
        // `discovery_post_routes_do_not_405()` regression test.
        .route(
            "/v1/admin/discovery/onvif",
            axum::routing::post(discovery::post_discovery_onvif),
        )
        .route(
            "/v1/admin/discovery/scan",
            axum::routing::post(discovery::post_discovery_scan),
        )
        .route(
            "/v1/admin/discovery/sessions/{session_id}",
            get(discovery::get_discovery_session),
        )
        .route(
            "/v1/admin/discovery/sessions/{session_id}/probe-rtsp",
            axum::routing::post(discovery::post_probe_rtsp),
        )
        .route(
            "/v1/admin/discovery/sessions/{session_id}/onvif-streams",
            axum::routing::post(discovery::post_probe_onvif),
        )
        .route(
            "/v1/admin/discovery/sessions/{session_id}/cancel",
            axum::routing::post(discovery::post_cancel_session),
        )
        // M6 Phase 2 Step 2.8 — local-user roster admin. Lives
        // behind both the admin_auth gate AND the per-handler
        // `AdminContext` extractor: a valid HS256 JWT signed
        // with the configured secret passes the gate, but a
        // bearer whose `role` claim is not `admin` is 403'd by
        // the extractor before the handler body runs. Defense
        // in depth — the gate authenticates, the extractor
        // authorises.
        .route(
            "/v1/admin/users",
            get(crate::auth::users_admin::list_users).post(crate::auth::users_admin::create_user),
        )
        .route(
            "/v1/admin/users/{id}",
            put(crate::auth::users_admin::update_user)
                .delete(crate::auth::users_admin::delete_user),
        )
        .route(
            "/v1/admin/users/{id}/reset-password",
            axum::routing::post(crate::auth::users_admin::reset_password),
        )
        .route(
            "/v1/admin/users/{id}/unlock",
            axum::routing::post(crate::auth::users_admin::unlock_user),
        )
        // M6 Phase 4 Step 4.2 + 4.3 — read access to the audit
        // log. Per-resource history powers the "History" panel in
        // the camera / rule / sink / user detail views; the
        // global filtered feed powers the `/admin/audit` table.
        // Both behind the admin gate AND the per-handler
        // `AdminContext` extractor (Phase 2 pattern: gate
        // authenticates, extractor authorises). No new migration
        // — the `audit_log` table + `idx_audit_resource` index
        // are present since Phase 1.
        .route(
            "/v1/admin/audit",
            get(crate::auth::audit_admin::get_global_audit),
        )
        .route(
            "/v1/admin/audit/resource/{kind}/{id}",
            get(crate::auth::audit_admin::get_resource_audit),
        )
        // M3.1 Phase H — visual-prompts CRUD + per-camera
        // attach/detach. All gated by the same admin middleware
        // below. The upload route uses multipart/form-data; the
        // others are pure JSON.
        .route(
            "/v1/admin/visual-prompts",
            get(crate::visual_prompts_admin::list_visual_prompts)
                .post(crate::visual_prompts_admin::post_visual_prompt),
        )
        .route(
            "/v1/admin/visual-prompts/{id}",
            get(crate::visual_prompts_admin::get_visual_prompt)
                .delete(crate::visual_prompts_admin::delete_visual_prompt),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/visual-prompts",
            get(crate::visual_prompts_admin::list_camera_visual_prompts),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/visual-prompts/{visual_prompt_id}",
            axum::routing::post(crate::visual_prompts_admin::attach_camera_visual_prompt)
                .delete(crate::visual_prompts_admin::detach_camera_visual_prompt),
        )
        // Cloud-tunnel camera CRUD aliases. The cloud's
        // `services/api-gateway/src/handlers/cameras.rs` proxies
        // mutations as `rpc_call` envelopes with path `/admin/cameras`
        // and `/admin/cameras/{id}`; the engine_rpc dispatcher
        // prepends `/api/v1`, producing `/api/v1/admin/cameras*`.
        // The bare `/cameras` write routes the local UI uses sit
        // with the rule writes further down; these alias routes live
        // inside the admin sub-router so the loopback HS256 bearer
        // minted by `admin_auth::mint_internal_passthrough_bearer`
        // gates the cloud's writes. Same handlers as the local-UI
        // routes — no behaviour fork.
        .route("/v1/admin/cameras", get(list_cameras).post(create_camera))
        .route(
            "/v1/admin/cameras/reprobe",
            axum::routing::post(reprobe_cameras),
        )
        .route(
            "/v1/admin/cameras/reprobe/apply",
            axum::routing::post(reprobe_apply),
        )
        // SPEC-069 Phase 1 — decode capacity, decode verdict and
        // analysis-stream state, mirrored under the admin gate for the
        // same reason `/v1/admin/storage` is: the cloud console reaches
        // a core ONLY through `admin_proxy`, which rewrites to
        // `/admin/{tail}` and nothing else, so the un-gated
        // `/v1/cameras/…/stats` copies below are unreachable from it.
        // Without these two aliases the Decode column, the Decode row
        // and the camera-detail Analysis card render an em dash forever
        // — the instrument this spec exists to build would be invisible
        // to the only surface meant to display it. Same handlers as the
        // local-UI routes, read-only, no behaviour fork.
        //
        // The batch route is declared before the `{camera_id}` form so
        // the static `stats` segment is unambiguous, matching the
        // `reprobe` precedent directly above. The param is spelled
        // `{camera_id}` because every continuation under `cameras/{…}/`
        // in this router shares one param name or matchit rejects it.
        .route("/v1/admin/cameras/stats", get(get_all_camera_stats))
        .route("/v1/admin/cameras/{camera_id}/stats", get(get_camera_stats))
        .route(
            "/v1/admin/cameras/{id}",
            put(upsert_camera).delete(delete_camera),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/recording-policy",
            put(put_camera_recording_policy),
        )
        // SPEC-088 — the camera's zones bound to their revision, read-only,
        // behind the same gate as the camera list.
        .route(
            "/v1/admin/cameras/{camera_id}/config-snapshot",
            get(get_camera_config_snapshot),
        )
        // ADR-091 — IP speakers and each camera's talk-down speaker. Same
        // gate as the camera routes above; see `crate::speakers_admin`.
        .route(
            "/v1/admin/speakers",
            get(crate::speakers_admin::list_speakers).post(crate::speakers_admin::create_speaker),
        )
        .route(
            "/v1/admin/speakers/{id}",
            get(crate::speakers_admin::get_speaker)
                .put(crate::speakers_admin::update_speaker)
                .delete(crate::speakers_admin::delete_speaker),
        )
        .route(
            "/v1/admin/speakers/{id}/cameras",
            put(crate::speakers_admin::put_speaker_cameras),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/talk-down",
            get(crate::speakers_admin::get_talk_down)
                .put(crate::speakers_admin::put_talk_down)
                .post(crate::speakers_admin::start_talk_down),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/talk-down/stop",
            axum::routing::post(crate::speakers_admin::stop_talk_down),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/talk-down/volume",
            axum::routing::post(crate::speakers_admin::set_talk_down_volume),
        )
        .route(
            "/v1/admin/speakers/{id}/output",
            put(crate::speakers_admin::put_speaker_output),
        )
        .route(
            "/v1/admin/speakers/{id}/test",
            axum::routing::post(crate::speakers_admin::test_speaker),
        )
        .route(
            "/v1/admin/talkdown/audio",
            get(crate::speakers_admin::list_talkdown_audio),
        )
        .route(
            "/v1/admin/talkdown/tts/preview",
            axum::routing::post(crate::speakers_admin::tts_preview),
        )
        .route(
            "/v1/admin/talkdown/tts/preview-upload",
            axum::routing::post(crate::speakers_admin::tts_preview_upload),
        )
        // ADR-095 — arming of automatic (rule) plays, the status an admin
        // checks, and the play history.
        .route(
            "/v1/admin/talkdown/arming",
            put(crate::speakers_admin::put_talkdown_arming),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/talk-down/arming",
            put(crate::speakers_admin::put_talk_down_arming),
        )
        .route(
            "/v1/admin/speakers/{id}/arming",
            put(crate::speakers_admin::put_speaker_arming),
        )
        .route(
            "/v1/admin/talkdown/status",
            get(crate::speakers_admin::talkdown_status),
        )
        .route(
            "/v1/admin/talkdown/plays",
            get(crate::speakers_admin::list_talkdown_plays),
        )
        // Phase 7.6 · Step 7.6.3 — ONVIF device control. These drive
        // the per-camera SOAP client (`crate::discovery::onvif_*`)
        // against the camera's edge-resident endpoint + credentials.
        // RBAC carve-out (operator = PTZ jog/recall; admin = the
        // rest) and edge-side auditing live in the handlers — see
        // `crate::device_control`. Param is `{camera_id}` to match
        // the existing `…/visual-prompts` sub-resource routes above
        // (every continuation under `cameras/{…}/` shares one param
        // name so matchit doesn't see a conflict).
        .route(
            "/v1/admin/cameras/{camera_id}/ptz",
            axum::routing::post(crate::device_control::ptz_command),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/ptz/presets",
            get(crate::device_control::ptz_presets),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/ptz/nodes",
            get(crate::device_control::ptz_nodes),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/ptz/status",
            get(crate::device_control::ptz_status),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/ptz/config-options",
            get(crate::device_control::ptz_config_options),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/imaging",
            get(crate::device_control::imaging_get).put(crate::device_control::imaging_put),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/imaging/focus",
            axum::routing::post(crate::device_control::imaging_focus),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/media/profiles",
            get(crate::device_control::media_profiles_get),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/device",
            get(crate::device_control::device_get).post(crate::device_control::device_command),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/device/log",
            get(crate::device_control::device_log),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/deviceio/relays",
            get(crate::device_control::relays_get).put(crate::device_control::relays_put),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/deviceio/inputs",
            get(crate::device_control::digital_inputs_get),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/deviceio/audio-sources",
            get(crate::device_control::audio_sources_get),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/deviceio/osds",
            get(crate::device_control::osds_get),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/deviceio/osd",
            axum::routing::post(crate::device_control::osd_command),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/encoder",
            get(crate::device_control::encoder_get).put(crate::device_control::encoder_put),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/snapshot",
            get(crate::device_control::snapshot_get),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/firmware:upgrade",
            axum::routing::post(crate::device_control::firmware_upgrade),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/network",
            get(crate::device_control::network_get),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/network/safe",
            axum::routing::put(crate::device_control::network_safe_put),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/network/interface",
            axum::routing::put(crate::device_control::network_interface_put),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/speakers",
            get(crate::device_control::speakers_get),
        )
        .route(
            "/v1/admin/cameras/{camera_id}/onvif/raw",
            axum::routing::post(crate::device_control::onvif_raw),
        )
        .route(
            "/v1/admin/proxy",
            axum::routing::post(crate::lan_proxy::proxy_request),
        )
        // Remote shell (admin-granted support access) — operator recovery
        // for a wedged sshd. Reached from the cloud console as an
        // `rpc_call` with path `/admin/remote-access/restart-sshd`. Gated
        // on `[remote_access] enabled`; see `crate::remote_shell`.
        .route(
            "/v1/admin/remote-access/restart-sshd",
            axum::routing::post(crate::remote_shell::post_admin_restart_sshd),
        )
        // Live remote-access switch + the box owner's `cloud_may_enable`.
        // GET only: the setter is the owner-only `PUT /admin/remote_access`
        // arm in `engine_rpc`, reachable solely over the verified tunnel.
        .route(
            "/v1/admin/remote_access",
            get(crate::remote_shell::get_admin_remote_access),
        )
        // Phase 7.5 · Step 7.5.4 — cloud fleet-settings apply. The
        // cloud api-gateway fans a resolved category value out to
        // every core as an `rpc_call` with path
        // `/admin/fleet/{db_key}`; the dispatcher prepends `/api/v1`,
        // landing here. REPLACE semantics, core-wide targeting — see
        // `crate::fleet_apply` for the full contract.
        .route(
            "/v1/admin/fleet/{category}",
            axum::routing::post(crate::fleet_apply::post_admin_fleet_apply),
        )
        // Phase 7.5 · Step 7.5.5 — list which categories are currently
        // fleet-managed, so the local admin UI can badge them as
        // "Fleet-managed". Read-only.
        .route(
            "/v1/admin/fleet/managed",
            axum::routing::get(crate::fleet_apply::get_admin_fleet_managed),
        )
        // ----- M-Admin Phase 0 — runtime knobs that today require
        // an engine restart to take effect.
        //
        // All three follow the same shape: validate the change
        // up-front (probe-bind a TCP socket; run an OIDC
        // discovery dry-run; etc.), persist the requested value
        // to `engine_runtime_settings`, audit-log, and return
        // `{ restart_required: true }`. The engine consults
        // these settings at boot (see
        // `crate::admin_runtime::resolve_persisted_*`) so the
        // operator's choice survives the bounce.
        .route(
            "/v1/admin/server/bind",
            get(crate::admin_runtime::get_server_bind).put(crate::admin_runtime::put_server_bind),
        )
        .route(
            "/v1/admin/auth/config",
            get(crate::admin_runtime::get_auth_config).put(crate::admin_runtime::put_auth_config),
        )
        .route(
            "/v1/admin/auth/oidc/test-discovery",
            axum::routing::post(crate::admin_runtime::post_test_discovery),
        )
        // Streaming gzipped-tar diagnostics export. Generates the
        // tar entries inside a `spawn_blocking` worker that writes
        // through a `GzEncoder` wrapping a bounded mpsc; axum
        // streams the receiver half. Memory stays O(buffer size)
        // regardless of bundle size.
        .route(
            "/v1/admin/diagnostics/export",
            get(crate::diag_export::get_diagnostics_export),
        )
        // M-Admin Phase 0 cleanup — storage watermark editor.
        // Persists to `engine_runtime_settings.low_watermark_pct`
        // and `panic_watermark_pct`; restart required (the
        // `storage_safety` FSM reads the snapshot from
        // `ApiState` at boot).
        .route(
            "/v1/admin/server/watermarks",
            get(crate::admin_runtime::get_watermarks).put(crate::admin_runtime::put_watermarks),
        )
        // M-Admin Phase 0 follow-up — default inference model
        // editor (kind / preset / input dims / score threshold
        // / pack_path). Persists the merged ModelConfig as JSON
        // in `engine_runtime_settings.inference_model_json`;
        // restart required because the `InferenceRouter` is
        // built once at boot and not rebuilt per-frame.
        .route(
            "/v1/admin/server/inference",
            get(crate::admin_runtime::get_inference_model)
                .put(crate::admin_runtime::put_inference_model),
        )
        // M-Cloud Phase 1 — UI-driven cloud enrollment. GET returns
        // a redacted status view (no PEMs, no JWT); POST runs the
        // same `cloud_enroll::perform_enrollment` flow as the
        // `nexus-engine enroll` CLI subcommand. Phase 1.16: POST
        // fires `ApiState::cloud_enrollment_changed` so the tunnel
        // supervisor activates the WSS tunnel within seconds
        // without an engine restart (first-time enrollment only;
        // re-enrolling an already-connected engine still requires
        // a restart to swap the live cert/key material).
        .route(
            "/v1/admin/cloud/enrollment",
            get(crate::admin_cloud::get_cloud_enrollment)
                .delete(crate::admin_cloud::delete_cloud_enrollment),
        )
        .route(
            "/v1/admin/cloud/enroll",
            axum::routing::post(crate::admin_cloud::post_cloud_enroll),
        )
        // Phase C — operator-set display name for this engine.
        // Persisted in `engine_runtime_settings.display_name` and
        // stamped into every cloud heartbeat so the cloud console
        // can render a friendly name in the cores list. No restart
        // required — the heartbeat builder reads the row on each
        // tick.
        .route(
            "/v1/admin/server/identity",
            get(crate::admin_runtime::get_server_identity)
                .put(crate::admin_runtime::put_server_identity),
        )
        // Phase C follow-up — single-fetch bundle of every
        // `/admin/server/*` GET endpoint. Used by the cloud
        // console Core Settings tabs to render in one tunnel
        // round-trip instead of four. Read-only; mutations
        // still go to the per-endpoint PUTs above.
        .route(
            "/v1/admin/server/all",
            get(crate::admin_runtime::get_server_all),
        )
        // M-Admin Phase 0 follow-up — graceful self-restart.
        // Returns 202 immediately, then `execv()`s a fresh
        // copy of the same binary (preserving PID + argv) so
        // every persisted `engine_runtime_settings` row takes
        // effect without a separate supervisor bounce.
        .route(
            "/v1/admin/server/restart",
            axum::routing::post(crate::admin_runtime::post_restart),
        )
        // M-Admin Network — physical NIC enumeration + netplan
        // YAML editor + lockout-safe apply. Read endpoints are
        // cross-platform; write endpoints surface 501 on
        // non-Linux dev boxes (the UI hides the apply controls
        // when the OS reports unsupported). Apply runs
        // `netplan try` semantics behind the scenes — see
        // [`crate::admin_network`] module docs.
        .route(
            "/v1/admin/network/interfaces",
            get(crate::admin_network::get_interfaces),
        )
        .route(
            "/v1/admin/network/plan",
            get(crate::admin_network::get_plan).put(crate::admin_network::put_plan),
        )
        .route(
            "/v1/admin/network/plan/apply",
            axum::routing::post(crate::admin_network::post_apply),
        )
        .route(
            "/v1/admin/network/plan/confirm",
            axum::routing::post(crate::admin_network::post_confirm),
        )
        .route(
            "/v1/admin/network/plan/rollback",
            axum::routing::post(crate::admin_network::post_rollback),
        )
        .route(
            "/v1/admin/network/apply/status",
            get(crate::admin_network::get_apply_status),
        )
        .route(
            "/v1/admin/network/roles",
            get(crate::admin_network::get_roles).put(crate::admin_network::put_roles),
        )
        // Rule writes: a rule can trigger announcements, so writing one
        // needs an admin login (the handlers also take `AdminContext`).
        // The reads stay on the open `api` router below.
        .route("/v1/rules", axum::routing::post(create_rule))
        .route("/v1/rules/{id}", put(upsert_rule).delete(delete_rule))
        .route("/v1/rules/{id}/delivery", put(put_rule_delivery))
        // The two expression checks need a login too (BUG-385): each starts a
        // parser child process, and `preview` reads event history. They stay
        // POST at the same paths, so the edge UI is unchanged.
        .route("/v1/rules/validate", axum::routing::post(validate_rule))
        .route("/v1/rules/preview", axum::routing::post(preview_rule))
        // Camera writes: one can blind a zone or stop recording, so like a
        // rule write it needs a login, here operator or above (the handlers
        // take `OperatorContext`). The camera list carries every stream URL
        // and ONVIF credential, so it needs a login too (SPEC-110), any
        // role. The other camera reads stay on `api`.
        .route("/v1/cameras", get(list_cameras).post(create_camera))
        .route("/v1/cameras/{id}", put(upsert_camera).delete(delete_camera))
        .route(
            "/v1/cameras/{id}/recording-policy",
            put(put_camera_recording_policy),
        )
        .route(
            "/v1/cameras/{id}/static-anchors",
            axum::routing::delete(delete_static_anchors),
        )
        .route_layer(axum::middleware::from_fn_with_state(
            state.admin_auth.clone(),
            admin_auth::admin_auth_layer,
        ));

    let api = Router::new()
        .route("/v1/health", get(health))
        // Unauthenticated cloud-tunnel liveness probe. Returns
        // `{enrolled, connected}` so the TopBar can render a
        // "cloud: unenrolled / disconnected / connected" pill
        // next to the engine-health pill. Deliberately minimal:
        // no gateway URL, no core_id (those stay behind the
        // admin gate at `/v1/admin/cloud/enrollment`).
        .route("/v1/cloud/status", get(cloud_status))
        // Camera writes and the camera list live in the `admin` router above.
        .route("/v1/cameras/{id}/frames/latest", get(get_latest_frame_jpeg))
        .route(
            "/v1/cameras/{id}/frames/latest.json",
            get(get_latest_frame_meta),
        )
        // M-Admin Phase 0 closeout — per-camera frame stats
        // (fps EMA, last_frame_age_ms, frames_emitted/dropped,
        // source dims). Used by the dashboard health column.
        .route("/v1/cameras/{id}/stats", get(get_camera_stats))
        // SPEC-069 Phase 1 (P2) — fleet-wide batch counterpart, one
        // request instead of one per camera.
        .route("/v1/cameras/stats", get(get_all_camera_stats))
        // Static-object map for the live viewer overlay. Reads
        // the on-disk per-camera anchor registry written by the
        // `StaticObjectFilter` running inside each supervisor.
        // Its `DELETE` (the viewer's "Clear anchors" button) is in
        // the `admin` router.
        .route("/v1/cameras/{id}/static-anchors", get(get_static_anchors))
        // Engine-wide defaults for tracker.static_object. Read by
        // the camera-settings form so the per-camera TTL input can
        // display the fallback value the engine will use when the
        // override is left blank.
        .route(
            "/v1/system/static-object-defaults",
            get(get_static_object_defaults),
        )
        // Rule writes live in the `admin` router above.
        .route("/v1/rules", get(list_rules))
        // CEL editor schema — labels emittable by the loaded detector
        // kinds plus the canonical attribute keys the annotator stamps.
        // The UI's CodeMirror completion source merges this with its
        // static fallback so newly-added annotator attributes show up
        // without a UI rebuild.
        .route("/v1/rules/schema", get(get_rules_schema))
        .route("/v1/events", get(list_events))
        .route("/v1/stream/metadata", get(stream_metadata))
        .route("/v1/stream/events", get(stream_events))
        .route("/v1/backends", get(get_backends))
        // M2.1 Stage A — motion + clips + storage health.
        .route("/v1/storage/local", get(get_storage_local))
        .route("/v1/cameras/{id}/motion", get(list_motion_for_camera))
        .route(
            "/v1/cameras/{id}/motion/histogram",
            get(list_motion_histogram_for_camera),
        )
        .route("/v1/clips/{id}", get(get_clip))
        .route("/v1/clips/{id}/thumbnail", get(get_clip_thumbnail))
        .route("/v1/clips/{id}/tracks", get(get_clip_tracks))
        .route("/v1/events/{event_id}/clip", get(get_event_clip_lookup))
        // M7 Step 6 — per-event delivery history. Read-only.
        // Returns every outbox row for the event (sink × attempt
        // × status). Powers the per-event badge strip in the alert
        // detail view.
        .route("/v1/events/{event_id}/delivery", get(get_event_delivery))
        // M7 Step 6 — per-rule delivery policy. GET returns the
        // override (if any) + the resolved effective policy after
        // the global cascade. The PUT is in the `admin` router.
        .route("/v1/rules/{id}/delivery", get(get_rule_delivery))
        // M2.2 cold-mirror — combined hot+cold view (read-only).
        .route("/v1/storage", get(get_storage))
        // M-Admin Phase 5 — detector prompt catalog (read-only).
        // Lets the UI render kind-appropriate label pickers in
        // the camera + rules forms.
        .route("/v1/models/prompts", get(get_model_prompts))
        // M-Dashboard Phase 2 — host metrics snapshot for the
        // operator dashboard. Any authenticated viewer can read
        // it; cached for 1s server-side. See
        // [`crate::system_metrics`] for the response shape.
        .route(
            "/v1/system/metrics",
            get(crate::system_metrics::get_system_metrics),
        )
        // M2.2 closeout: OAuth callback for the auth-code dance.
        // Registered OUTSIDE the admin gate (provider redirects a
        // browser here; authentication is via the unguessable
        // `state` token from the matching `start` request).
        .route("/v1/admin/oauth/{provider}/callback", get(oauth_callback))
        // M6 Phase 2 Step 2.7 — auth endpoints. Live OUTSIDE
        // the admin gate (anyone can attempt to log in; the
        // change-password handler checks the bearer itself via
        // the `SessionContext` extractor).
        .route(
            "/v1/auth/login",
            axum::routing::post(crate::auth::login::post_login),
        )
        .route(
            "/v1/auth/refresh",
            axum::routing::post(crate::auth::login::post_refresh),
        )
        .route(
            "/v1/auth/logout",
            axum::routing::post(crate::auth::login::post_logout),
        )
        .route(
            "/v1/auth/change-password",
            axum::routing::post(crate::auth::login::post_change_password),
        )
        // First-run admin setup. UNAUTHENTICATED by design —
        // the operator can't authenticate yet because no admin
        // exists. The handler enforces the precondition
        // (`users` table empty AND mode allows local) server-
        // side; any abuse attempt after the initial admin is
        // provisioned returns 409. The UI presents the setup
        // form only when `GET /auth/info` reports
        // `first_run_pending: true`.
        .route(
            "/v1/auth/first-run-setup",
            axum::routing::post(crate::auth::login::post_first_run_setup),
        )
        // M6 Phase 2 Step 2.9 — public auth-mode probe. The UI
        // hits this on first paint to decide which login form
        // to render (paste-a-dev-token vs. username+password
        // vs. OIDC redirect). Unauthenticated by design.
        .route("/v1/auth/info", get(get_auth_info))
        // M-Install Checkpoint 3c — first-boot setup wizard.
        // `status` is read by every authenticated request the
        // SPA router makes (it gates the `/setup` redirect);
        // `complete` is the one-shot Finish button. Both live
        // OUTSIDE the admin-gate sub-router because they
        // authenticate via `SessionContext` / `AdminContext`
        // extractors instead of the admin-bearer middleware.
        .route("/v1/setup/status", get(crate::setup::get_status))
        .route(
            "/v1/setup/complete",
            axum::routing::post(crate::setup::post_complete),
        )
        // Admin writes (gated) merged in last so they share state.
        .merge(admin);

    // M6 Phase 3 Step 3.3 — mount the OIDC auth-code routes
    // ONLY when an `OidcLoginState` is wired in. The handlers
    // extract that state via `FromRef::expect`, so registering
    // the routes here when it's `None` would panic on first
    // hit; gating on the Option keeps `auth.mode = local`
    // deployments from accidentally exposing a 500'ing OIDC
    // endpoint.
    let api = if state.oidc_login.is_some() {
        api.route(
            "/v1/auth/oidc/start",
            axum::routing::post(crate::auth::oidc_login::post_start),
        )
        .route(
            "/v1/auth/oidc/callback",
            get(crate::auth::oidc_login::get_callback),
        )
    } else {
        api
    };

    // M7 Step 6F2 — dev-only event-injection endpoint. Lives
    // OUTSIDE the admin gate by design (the e2e fixture runs
    // on loopback). Compiled out entirely unless the
    // `test-injection` cargo feature is on.
    #[cfg(feature = "test-injection")]
    let api = api.route(
        "/v1/_test/inject_event",
        axum::routing::post(crate::test_inject::post_inject_event),
    );

    // M-Install Checkpoint 3c — dev-only setup-latch reset.
    // Used by the wizard e2e spec to exercise the empty-state
    // redirect path without spawning a second engine. Same
    // gate as inject_event.
    #[cfg(feature = "test-injection")]
    let api = api.route(
        "/v1/_test/setup_reset",
        axum::routing::post(crate::test_inject::post_setup_reset),
    );

    // SPA hosting: ServeDir returns 404 for unknown paths like /dashboard
    // or /admin/users (TanStack Router uses history-mode paths). Configure
    // index.html as the not-found fallback so a hard refresh on any SPA
    // route still loads the app, which then runs its own client router.
    let index_html = state.ui_root.join("index.html");
    let static_dir = ServeDir::new(state.ui_root.clone())
        .append_index_html_on_directories(true)
        .not_found_service(ServeFile::new(index_html));

    Router::new()
        .nest("/api", api)
        .fallback_service(static_dir)
        .layer(CorsLayer::permissive())
        .layer(CompressionLayer::new())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub(crate) struct ApiError(pub(crate) StatusCode, pub(crate) String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({ "error": self.1 }))).into_response()
    }
}

impl From<nexus_store::StoreError> for ApiError {
    fn from(e: nexus_store::StoreError) -> Self {
        ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
    }
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/// `GET /api/v1/health` — unauthenticated liveness + self-assessment.
///
/// `status` is `"ok"` unless the engine is running with a known loss of
/// function, in which case it is `"degraded"` and `issues[]` explains
/// why. The issues are the engine's health roll-up
/// ([`crate::cloud_tunnel::EngineHealth`]), the same set the cloud
/// heartbeat carries: a detector that failed to build, stalled live-view
/// sources, an oversubscribed video engine, a stub clip recorder behind
/// enabled cameras, a camera whose analysis pipeline exited without being
/// stopped, a camera whose stored configuration this build cannot read.
/// Degraded is still HTTP 200.
///
/// Every caller gets `status` and each issue's `component` and `code`.
/// Only a signed-in caller gets `detail`, which can say the box keeps no
/// video and name the file to change; no unauthenticated consumer (the
/// installer's and e2e's readiness waits, `nexus-doctor`) reads it. With no
/// admin secret configured every caller counts as signed in, as on every
/// session-gated route.
async fn health(
    State(s): State<ApiState>,
    crate::auth::require_role::SignedIn(signed_in): crate::auth::require_role::SignedIn,
) -> Json<serde_json::Value> {
    Json(health_body(s.health.rollup().await, signed_in))
}

/// The body of [`health`], apart from the handler so a test can drive it
/// with the roll-up of the recorder that boot really builds.
pub(crate) fn health_body(
    health: nexus_cloud_protocol::v1::EdgeHealth,
    with_detail: bool,
) -> serde_json::Value {
    let issues: Vec<serde_json::Value> = health
        .issues
        .unwrap_or_default()
        .into_iter()
        .map(|i| {
            let mut issue = serde_json::json!({
                "component": i.component,
                "code": i.code,
            });
            if with_detail {
                issue["detail"] = serde_json::Value::String(i.detail);
            }
            issue
        })
        .collect();

    serde_json::json!({
        "status": health.status,
        // `NEXUS_BUILD_VERSION` is computed in `build.rs` from the
        // release tag (`NEXUS_RELEASE_VERSION`, e.g. `v0.1.27` →
        // `0.1.27`) at CI build-time, falling back to
        // `CARGO_PKG_VERSION` for local dev builds.
        "version": env!("NEXUS_BUILD_VERSION"),
        "issues": issues,
    })
}

/// `GET /api/v1/cloud/status` — unauthenticated liveness probe for the
/// cloud tunnel, used by the UI TopBar to render a status pill
/// next to the engine-health pill.
///
/// Wire shape:
///
/// ```json
/// {
///   "enrolled": true,
///   "connected": true
/// }
/// ```
///
/// Three observable states:
///   * `{enrolled: false, connected: false}` — no enrollment row
///     persisted; the tunnel supervisor is parked waiting for an
///     admin `POST /v1/admin/cloud/enroll`.
///   * `{enrolled: true,  connected: false}` — enrolled but the
///     WSS session is not currently established (initial connect
///     in progress, transient backoff, edge-gateway down, etc.).
///   * `{enrolled: true,  connected: true}` — WSS session is up
///     and heartbeats are flowing.
///
/// On a transient store error (very rare — the read is a single
/// SELECT on a tiny table) we surface `enrolled: false` instead of
/// returning 500, because the UI's job is to show "are we cloudy
/// right now" not to surface infrastructure errors.
async fn cloud_status(State(s): State<ApiState>) -> Json<serde_json::Value> {
    let enrolled = matches!(s.store.get_cloud_enrollment().await, Ok(Some(_)));
    let connected = s.cloud_outbox.is_connected();
    Json(serde_json::json!({
        "enrolled": enrolled,
        "connected": connected,
    }))
}

/// `GET /api/v1/auth/info` — public auth-mode probe. Returns
/// the engine's configured authentication backend so the UI
/// can pick the right login form on first paint without
/// needing to know which deployment it's pointing at.
///
/// Wire shape:
///
/// ```json
/// {
///   "mode": "local" | "oidc" | "hybrid",
///   "allows_local": bool,
///   "allows_oidc": bool
/// }
/// ```
///
/// Deliberately unauthenticated: anonymous visitors need to
/// know how to authenticate. No other fields are exposed — in
/// particular nothing about the OIDC issuer (which would leak
/// internal IdP topology), no lockout policy, no user counts.
async fn get_auth_info(State(s): State<ApiState>) -> Json<serde_json::Value> {
    // `first_run_pending` is the signal the UI's login page
    // uses to render the "Set up the initial admin password"
    // form instead of the normal sign-in form. True iff the
    // engine's `auth.mode` allows local users AND the `users`
    // table is empty (incl. tombstones). count_users() is a
    // single indexed `COUNT(*)` so calling it on every
    // /auth/info request is fine. If the DB is unreachable we
    // fall back to `false` — the operator will see the
    // "engine unreachable" banner from the broader error
    // surface anyway.
    let first_run_pending = if s.auth_mode.allows_local() {
        match s.store.count_users().await {
            Ok(n) => n == 0,
            Err(e) => {
                tracing::warn!(error = %e, "get_auth_info: count_users failed; defaulting first_run_pending=false");
                false
            }
        }
    } else {
        false
    };
    Json(serde_json::json!({
        "mode": match s.auth_mode {
            nexus_config::AuthMode::Local => "local",
            nexus_config::AuthMode::Oidc => "oidc",
            nexus_config::AuthMode::Hybrid => "hybrid",
        },
        "allows_local": s.auth_mode.allows_local(),
        "allows_oidc": s.auth_mode.allows_oidc(),
        // M6 Phase 3 Step 3.3 UI — non-null only when the
        // OIDC routes are actually mounted (discovery
        // succeeded). The SPA uses this as the single signal
        // to render the "Sign in with X" button, so a
        // misconfigured / unreachable IdP doesn't surface a
        // button that 404s on click.
        "oidc_display_name": s.oidc_display_name,
        // First-run setup signal — see comment above.
        "first_run_pending": first_run_pending,
    }))
}

/// Serves `GET /v1/cameras` and its `/v1/admin/cameras` mirror. The
/// `SessionContext` makes a bearer with an unknown role a 401 (the gate alone
/// admits any validly signed token); any known role may read.
async fn list_cameras(
    _ctx: crate::auth::require_role::SessionContext,
    State(s): State<ApiState>,
) -> Result<Json<Vec<CameraConfig>>, ApiError> {
    Ok(Json(s.store.list_cameras().await?))
}

/// SPEC-088 — `GET /v1/admin/cameras/{camera_id}/config-snapshot`. The
/// revision metadata sits beside `settings`, never inside it. SPEC-077 —
/// `settings.parking` and `parking_revision` always come together: this
/// build reports parking, and a reader takes their absence (an older build)
/// as unsupported, never as a default.
#[derive(serde::Serialize)]
struct CameraConfigSnapshot {
    schema_version: u32,
    camera_id: CameraId,
    settings: CameraZoneSettingsView,
    zones_revision: String,
    parking_revision: String,
}

/// The settings the snapshot binds to a revision, copied field by field: no
/// stream URL, ONVIF or talk-down field, credential or other camera config.
#[derive(serde::Serialize)]
struct CameraZoneSettingsView {
    zones: Vec<nexus_config::ZoneConfig>,
    parking: CameraParkingSettingsView,
}

/// SPEC-077 — the rest of the parking tuple: the mode, and the whole v2
/// policy, an explicit `null` when the camera has none.
#[derive(serde::Serialize)]
struct CameraParkingSettingsView {
    parking_lot_mode: bool,
    parking_policy_v2: Option<nexus_config::ParkingPolicyV2>,
}

/// The camera's zones and parking settings and the revisions hashed from
/// them, all taken from the one stored row this read decodes, so a save
/// racing the read cannot pair one write's settings with another's revision.
/// A row this build cannot decode answers a generic error, never the decode
/// error, which can quote the row.
async fn get_camera_config_snapshot(
    State(s): State<ApiState>,
    Path(id): Path<CameraId>,
) -> Result<Json<CameraConfigSnapshot>, ApiError> {
    let (cameras, unreadable) = s.store.list_readable_cameras().await?;
    let Some(camera) = cameras.into_iter().find(|c| c.id == id) else {
        return Err(if unreadable.contains(&id) {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "camera config unreadable".into(),
            )
        } else {
            ApiError(StatusCode::NOT_FOUND, "camera not found".into())
        });
    };
    let zones_revision = nexus_pipeline::zone_application::zone_revision(&camera.zones);
    let parking_revision = nexus_pipeline::zone_application::parking_revision(&camera);
    Ok(Json(CameraConfigSnapshot {
        schema_version: 1,
        camera_id: id,
        settings: CameraZoneSettingsView {
            parking: CameraParkingSettingsView {
                parking_lot_mode: camera.behavior.parking_lot_mode,
                parking_policy_v2: camera.behavior.parking_policy_v2,
            },
            zones: camera.zones,
        },
        zones_revision,
        parking_revision,
    }))
}

/// Body for `POST /v1/admin/cameras/reprobe`. An absent list means
/// every enabled camera.
#[derive(Debug, Default, serde::Deserialize)]
struct ReprobeRequest {
    #[serde(default)]
    camera_ids: Option<Vec<CameraId>>,
}

/// `POST /v1/admin/cameras/reprobe` — SPEC-069 Phase 2.
///
/// Probes each camera's ONVIF profiles and returns what `analysis_url`
/// *would* become. Writes nothing. Safe to run over a whole site as an
/// inspection.
///
/// The resolved URL carries the camera's credentials and therefore
/// never appears in the response (REPO_BOUNDARY R5b) — `reprobe_apply`
/// re-derives it on the appliance from the camera ids the operator
/// approved.
async fn reprobe_cameras(
    State(s): State<ApiState>,
    _operator: crate::auth::require_role::OperatorContext,
    body: Option<Json<ReprobeRequest>>,
) -> Result<Json<Vec<crate::camera_reprobe::ReprobeProposal>>, ApiError> {
    let req = body.map(|Json(b)| b).unwrap_or_default();
    Ok(Json(
        run_reprobe(&s, req.camera_ids.as_deref())
            .await?
            .into_iter()
            .map(|(p, _)| p)
            .collect(),
    ))
}

/// `POST /v1/admin/cameras/reprobe/apply` — commit approved proposals.
///
/// Takes camera ids, not URLs: the appliance re-probes and re-derives
/// each URL itself, so no credential makes the round trip through the
/// console. Only cameras whose fresh probe still yields a `Set`
/// proposal are written; anything that changed underneath the operator
/// is reported rather than forced.
async fn reprobe_apply(
    State(s): State<ApiState>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    operator: crate::auth::require_role::OperatorContext,
    Json(req): Json<ReprobeRequest>,
) -> Result<Json<Vec<crate::camera_reprobe::ReprobeProposal>>, ApiError> {
    let session = Some(operator.0);
    let ids = req.camera_ids.unwrap_or_default();
    let probed = run_reprobe(&s, Some(&ids)).await?;
    // One read for the whole batch. Re-reading inside the loop made this
    // 53 full table scans on a 53-camera core, and opened a
    // read-modify-write race with any concurrent camera edit. SPEC-088 —
    // read and written inside the save boundary, as `upsert_camera`, so a
    // zone save cannot land between the read and the write and be set back.
    let saving = s.frame_stats.zone_application().saves().write().await;
    let mut cams = s.store.list_cameras().await?;
    let mut out = Vec::with_capacity(probed.len());
    let mut applied_any = false;
    for (proposal, resolved) in probed {
        if let Some(url) = resolved {
            if let Some(cam) = cams.iter_mut().find(|c| c.id == proposal.camera_id) {
                let before_str = camera_audit_json(cam);
                cam.ingest.analysis_url = Some(url);
                let after_str = camera_audit_json(cam);
                let resource_id = cam.id.to_string();
                // Same tx-merge as `upsert_camera`: the mutation and its
                // audit row commit together, so the log can never be
                // missing a row for a change that landed. A bulk action
                // that alters what up to 53 cameras analyse is exactly the
                // kind of change someone asks about six months later.
                let mut tx = s.store.begin_tx().await?;
                s.store.upsert_camera_tx(&mut tx, cam).await?;
                crate::auth::admin_audit::audit_admin_action_in_tx(
                    &s.store,
                    &mut tx,
                    session.as_ref(),
                    &headers,
                    peer.ip(),
                    "camera.reprobe.apply",
                    "camera",
                    Some(resource_id.as_str()),
                    before_str.as_deref(),
                    after_str.as_deref(),
                )
                .await?;
                nexus_store::Store::commit_tx(tx).await?;
                // SPEC-088 — the row written back carries zones and the
                // enabled flag too: a save like any other.
                s.frame_stats.zone_application().request(
                    cam.id,
                    &nexus_pipeline::zone_application::zone_revision(&cam.zones),
                    cam.ingest.enabled,
                );
                s.frame_stats.parking_application().request(
                    cam.id,
                    &nexus_pipeline::zone_application::parking_revision(cam),
                    cam.ingest.enabled,
                );
                applied_any = true;
            }
        }
        out.push(proposal);
    }
    drop(saving);
    // The reconciler is the only thing that starts an analysis session on a
    // live engine, and it is driven purely by this event. Without the
    // publish the rows change, the console reports "applied", and not one
    // camera actually switches until the appliance is restarted.
    if applied_any {
        let _ = s
            .bus
            .publish(
                topic::CONFIG_CHANGED,
                &serde_json::json!({ "kind": "camera", "action": "upsert" }),
            )
            .await;
    }
    Ok(Json(out))
}

/// Shared probe pass behind both reprobe routes. Returns each proposal
/// beside the credential-bearing URL it resolved to; the URL stays on
/// the appliance.
async fn run_reprobe(
    s: &ApiState,
    only: Option<&[CameraId]>,
) -> Result<Vec<(crate::camera_reprobe::ReprobeProposal, Option<url::Url>)>, ApiError> {
    let cameras: Vec<CameraConfig> = s
        .store
        .list_cameras()
        .await?
        .into_iter()
        .filter(|c| match only {
            Some(ids) => ids.contains(&c.id),
            None => c.ingest.enabled,
        })
        .collect();

    // Bounded concurrency: one unreachable camera on a 53-camera site
    // must not stall the batch, and 53 simultaneous ONVIF probes must
    // not stall the appliance.
    const MAX_INFLIGHT: usize = 8;
    const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
    let default_detector_width = s.current_inference_model.input_width;
    let router = s.inference_router.as_ref();
    let out = futures::stream::iter(cameras.into_iter().map(|cam| async move {
        let probed = match (
            &cam.onvif.endpoint,
            &cam.onvif.username,
            &cam.onvif.password,
        ) {
            (Some(xaddr), Some(user), Some(pass)) => tokio::time::timeout(
                PROBE_TIMEOUT,
                crate::discovery::onvif_media::query_streams(xaddr, user, pass),
            )
            .await
            .unwrap_or_else(|_| Err("timed out".to_string())),
            _ => Err("no ONVIF endpoint or credentials configured for this camera".to_string()),
        };
        let sup =
            crate::camera_reprobe::supervisor_pixels_for(&cam, router, default_detector_width);
        crate::camera_reprobe::propose_for_camera(&cam, probed, sup, |u| {
            crate::diag_export::redact_url_credentials(u)
        })
    }))
    .buffer_unordered(MAX_INFLIGHT)
    .collect::<Vec<_>>()
    .await;

    let mut out = out;
    out.sort_by_key(|(p, _)| p.camera_id);
    Ok(out)
}

/// Strip `user:pass@` userinfo from a URL in place.
fn strip_userinfo(u: &mut url::Url) {
    if !u.username().is_empty() || u.password().is_some() {
        let _ = u.set_password(None);
        let _ = u.set_username("");
    }
}

/// Serialise a camera for an audit payload with every secret stripped.
///
/// Audit rows are not a private store. They ship verbatim in the
/// diagnostics bundle — both as `audit-log.json` and inside the
/// "secret-scrubbed" SQLite snapshot, whose `SECRET_COLUMNS` net did not
/// match `before_json` / `after_json` — and the `/admin/*` proxy serves
/// them to the cloud console. A plaintext secret in here therefore
/// crosses the line REPO_BOUNDARY R5b exists to hold.
///
/// Redaction is **structural**, not a string scrub over the serialised
/// blob. `redact_url_credentials` tokenises an authority on a delimiter
/// set that includes `,`, `(`, `)` and `'` — none of which the `url`
/// crate percent-encodes in userinfo — so a password containing one of
/// them survives it. It also cannot see `onvif.password`, which is not a
/// URL at all. Cloning and clearing the fields has neither blind spot.
fn camera_audit_json(cam: &CameraConfig) -> Option<String> {
    let mut safe = cam.clone();
    strip_userinfo(&mut safe.ingest.url);
    if let Some(a) = safe.ingest.analysis_url.as_mut() {
        strip_userinfo(a);
    }
    if safe.onvif.password.is_some() {
        safe.onvif.password = Some("[redacted]".to_string());
    }
    if let Some(b) = safe.talk_down.backchannel_url.as_mut() {
        if let Ok(mut parsed) = url::Url::parse(b) {
            strip_userinfo(&mut parsed);
            *b = parsed.to_string();
        }
    }
    serde_json::to_string(&safe).ok()
}

/// Gap G1 — `analysis_url` had no validation at all: a hand-set substream
/// on the wrong scheme, or one that's a byte-for-byte copy of `url`, was
/// accepted and would silently shift every detection zone at spawn time
/// (SPEC-069 invariant I6 tolerates a *measured* aspect-ratio drift; it
/// says nothing about an operator typo).
///
/// This is deliberately the network-free half of the check only.
/// `analysis_url` must share a scheme family with `url` (rtsp/rtsps,
/// matching the codec-autodetect precedent below) and must not be
/// identical to `url` — both are static, in-payload checks. A true
/// aspect-ratio mismatch check (comparing the substream's actual
/// resolution against the main stream's) needs a live probe of both URLs,
/// and `CameraIngest` stores no resolution today; that half stays blocked
/// on the same class of missing test/probe infrastructure as the
/// ONVIF-mock items, and is not attempted here.
fn validate_analysis_url(ingest: &nexus_config::CameraIngest) -> Result<(), ApiError> {
    let Some(analysis) = ingest.analysis_url.as_ref() else {
        return Ok(());
    };
    let scheme = analysis.scheme();
    if scheme != "rtsp" && scheme != "rtsps" {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("analysis_url scheme must be rtsp or rtsps, got {scheme:?}"),
        ));
    }
    if analysis == &ingest.url {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "analysis_url must differ from url — a substream tap can't be \
             the same stream as the main session (SPEC-069 I1–I5)"
                .into(),
        ));
    }
    Ok(())
}

/// Query of `PUT /cameras/{id}`.
#[derive(Debug, serde::Deserialize)]
struct UpsertCameraQuery {
    /// SPEC-088 — save only while the stored zones still have this revision
    /// (the config snapshot's `zones_revision`); otherwise answer 409
    /// `zones_revision_conflict` with the current one and write nothing.
    /// Absent, the save is unconditional, as before.
    expected_zones_revision: Option<String>,
    /// SPEC-077 — the same for the parking tuple (the snapshot's
    /// `parking_revision`), checked after the zones, with 409
    /// `parking_revision_conflict`: a policy-only save moves no zones revision.
    expected_parking_revision: Option<String>,
}

/// A camera write's body: the camera, and beside it SPEC-089's request-only
/// `expected_recording_policy_revision`, which is never saved.
#[derive(serde::Deserialize)]
struct CameraWrite {
    #[serde(default)]
    expected_recording_policy_revision: Option<String>,
    #[serde(flatten)]
    camera: CameraConfig,
}

fn recording_policy_conflict() -> ApiError {
    ApiError(StatusCode::CONFLICT, "recording_policy_conflict".into())
}

/// SPEC-089 — a camera write's `recording_policy` compare-and-set, made under
/// the save boundary against `current`, the row the write replaces (`None`
/// when it creates the camera). The revision is the engine's: `cam` leaves
/// with the current one, or a new one when its policy differs (absent is
/// legacy). A supplied `expected` revision must be the current one even when
/// the policy is unchanged, and a change needs it. A refusal names no
/// revision: the writer reads the camera again.
fn compare_and_set_recording_policy(
    current: Option<&CameraConfig>,
    cam: &mut CameraConfig,
    expected: Option<&str>,
) -> Result<(), ApiError> {
    let Some(saved) = current.map(|c| &c.behavior) else {
        if expected.is_some() {
            return Err(recording_policy_conflict());
        }
        cam.behavior.recording_policy_revision = nexus_store::new_recording_policy_revision();
        return Ok(());
    };
    let or_legacy = nexus_config::RecordingPolicyConfig::or_legacy;
    let unchanged = or_legacy(saved.recording_policy) == or_legacy(cam.behavior.recording_policy);
    if expected.map_or(!unchanged, |e| e != saved.recording_policy_revision) {
        return Err(recording_policy_conflict());
    }
    if unchanged {
        cam.behavior.recording_policy = saved.recording_policy;
        cam.behavior.recording_policy_revision = saved.recording_policy_revision.clone();
    } else {
        cam.behavior.recording_policy_revision = nexus_store::new_recording_policy_revision();
    }
    Ok(())
}

/// SPEC-227 — refuse a `model_override` size this core cannot run, so the
/// camera keeps the model it runs now.
fn refuse_unrunnable_size(s: &ApiState, cam: &CameraConfig) -> Result<(), String> {
    cam.detector
        .model_override
        .as_ref()
        .map_or(Ok(()), |m| s.inference_router.refuse_camera_size(m))
}

async fn upsert_camera(
    State(s): State<ApiState>,
    Path(id): Path<CameraId>,
    Query(q): Query<UpsertCameraQuery>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    operator: crate::auth::require_role::OperatorContext,
    Json(write): Json<CameraWrite>,
) -> Result<Response, ApiError> {
    let session = Some(operator.0);
    let CameraWrite {
        expected_recording_policy_revision: expected,
        camera: mut cam,
    } = write;
    cam.id = id;
    validate_analysis_url(&cam.ingest)?;
    cam.validate_finite()
        .map_err(|why| ApiError(StatusCode::BAD_REQUEST, why))?;
    // SPEC-088 — no other save commits, and no read requests, between this
    // commit and the request below, so the registry sees saves in order.
    let saving = s.frame_stats.zone_application().saves().write().await;
    // M6 Phase 4 Step 4.1 — capture pre-state for the audit row so
    // operators can diff before/after on the per-resource history
    // panel. `None` on a create; `Some(prev)` on update. Read under the
    // lock every row writer holds, so no save lands between these checks
    // and the commit. The list walk is cheap (rules / cameras are tens of
    // rows), but if it becomes hot we'd switch to a `get_camera(id)` shortcut.
    let (cameras, unreadable) = s.store.list_readable_cameras().await?;
    // SPEC-088 — a missing or unreadable row never matches the expected
    // zones revision.
    if let Some(want) = q.expected_zones_revision {
        let current = cameras
            .iter()
            .find(|c| c.id == id)
            .map(|c| nexus_pipeline::zone_application::zone_revision(&c.zones));
        if current.as_deref() != Some(want.as_str()) {
            let body = serde_json::json!({
                "error": "zones_revision_conflict",
                "zones_revision": current,
            });
            return Ok((StatusCode::CONFLICT, Json(body)).into_response());
        }
    }
    // SPEC-077 — and the expected parking revision, in the same read.
    if let Some(want) = q.expected_parking_revision {
        let current = cameras
            .iter()
            .find(|c| c.id == id)
            .map(nexus_pipeline::zone_application::parking_revision);
        if current.as_deref() != Some(want.as_str()) {
            let body = serde_json::json!({
                "error": "parking_revision_conflict",
                "parking_revision": current,
            });
            return Ok((StatusCode::CONFLICT, Json(body)).into_response());
        }
    }
    // SPEC-089 — the policy compare-and-set checks the row this write
    // replaces: a failed read refuses the write, and so does a row this
    // build cannot read, whose policy is unknown.
    if unreadable.contains(&id) {
        return Err(recording_policy_conflict());
    }
    let before = cameras.into_iter().find(|c| c.id == id);
    // SPEC-227 — only a changed override is checked: one saved earlier whose
    // file an update has since removed must not block an unrelated edit.
    if before
        .as_ref()
        .and_then(|b| b.detector.model_override.as_ref())
        != cam.detector.model_override.as_ref()
    {
        refuse_unrunnable_size(&s, &cam).map_err(|why| ApiError(StatusCode::BAD_REQUEST, why))?;
    }
    compare_and_set_recording_policy(before.as_ref(), &mut cam, expected.as_deref())?;
    // SPEC-252 — only the cloud sets the ALPR mode; a local save keeps the stored one.
    cam.behavior.alpr_mode = before
        .as_ref()
        .map_or(nexus_config::AlprMode::Off, |b| b.behavior.alpr_mode);
    commit_camera_write(
        &s,
        &headers,
        peer,
        session.as_ref(),
        before.as_ref(),
        &cam,
        saving,
    )
    .await?;
    Ok(Json(cam).into_response())
}

/// Delete `<state_dir>/static_objects/cam-<id>.json`; `id` must be a stored
/// camera's own id, never the request path. A missing file is fine.
fn remove_static_anchors_file(s: &ApiState, id: CameraId) {
    let path = s
        .state_dir
        .join("static_objects")
        .join(format!("cam-{id}.json"));
    if let Err(e) = std::fs::remove_file(&path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!(camera_id = id, path = %path.display(), "static-anchors file removal failed: {e}");
        }
    }
}

/// Body of `PUT /cameras/{id}/recording-policy`: the policy alone, with the
/// same compare-and-set revision a camera write takes.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordingPolicyWrite {
    #[serde(default)]
    recording_policy: Option<nexus_config::RecordingPolicyConfig>,
    #[serde(default)]
    expected_recording_policy_revision: Option<String>,
}

/// SPEC-089 — `PUT /cameras/{id}/recording-policy`: replace only the stored
/// camera's `recording_policy`, under the same save lock and compare-and-set
/// as `upsert_camera`, so a field another operator saved after the caller's
/// read is never written back. Answers the saved camera, as the camera PUT.
async fn put_camera_recording_policy(
    State(s): State<ApiState>,
    Path(id): Path<CameraId>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    operator: crate::auth::require_role::OperatorContext,
    Json(write): Json<RecordingPolicyWrite>,
) -> Result<Response, ApiError> {
    let session = Some(operator.0);
    let saving = s.frame_stats.zone_application().saves().write().await;
    let (cameras, unreadable) = s.store.list_readable_cameras().await?;
    if unreadable.contains(&id) {
        return Err(recording_policy_conflict());
    }
    let Some(before) = cameras.into_iter().find(|c| c.id == id) else {
        return Err(ApiError(StatusCode::NOT_FOUND, "camera not found".into()));
    };
    let mut cam = before.clone();
    cam.behavior.recording_policy = write.recording_policy;
    compare_and_set_recording_policy(
        Some(&before),
        &mut cam,
        write.expected_recording_policy_revision.as_deref(),
    )?;
    commit_camera_write(
        &s,
        &headers,
        peer,
        session.as_ref(),
        Some(&before),
        &cam,
        saving,
    )
    .await?;
    Ok(Json(cam).into_response())
}

/// Commit a camera write made under `saving` (the SPEC-088 save lock) with
/// its audit row, request its zones, release the lock and tell the
/// reconciler, which applies the saved row to the running pipeline.
async fn commit_camera_write<G>(
    s: &ApiState,
    headers: &HeaderMap,
    peer: SocketAddr,
    session: Option<&crate::auth::require_role::SessionContext>,
    before: Option<&CameraConfig>,
    cam: &CameraConfig,
    saving: G,
) -> Result<(), ApiError> {
    let id = cam.id;
    let resource_id = id.to_string();
    let after_str = camera_audit_json(cam);
    let before_str = before.and_then(camera_audit_json);
    // M6 Phase 4 Step 4.1 (tx-merge) — the domain mutation
    // and the success audit row commit together in one SQLite
    // tx. If the audit write fails, the tx drops and the camera
    // upsert is rolled back too — so the audit log can never
    // be missing a row for a mutation that actually landed.
    let tx_res: Result<(), nexus_store::StoreError> = async {
        let mut tx = s.store.begin_tx().await?;
        s.store.upsert_camera_tx(&mut tx, cam).await?;
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            session,
            headers,
            peer.ip(),
            "camera.upsert",
            "camera",
            Some(resource_id.as_str()),
            before_str.as_deref(),
            after_str.as_deref(),
        )
        .await?;
        nexus_store::Store::commit_tx(tx).await?;
        Ok(())
    }
    .await;
    if let Err(e) = tx_res {
        // Failure-path audit — standalone tx, so it survives even
        // if the in-tx audit was what failed above.
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            session,
            headers,
            peer.ip(),
            "camera.upsert",
            "camera",
            Some(resource_id.as_str()),
            nexus_store::audit::AuditOutcome::Failure,
            before_str.as_deref(),
            None,
        )
        .await;
        if matches!(e, nexus_store::StoreError::NotFound(_)) {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "camera_cleanup_pending".into(),
            ));
        }
        return Err(e.into());
    }
    // SPEC-088 — every save is a request, so A→B→A saved before the next
    // reconcile pass or read still needs a new acknowledgement.
    s.frame_stats.zone_application().request(
        id,
        &nexus_pipeline::zone_application::zone_revision(&cam.zones),
        cam.ingest.enabled,
    );
    // SPEC-077 — and its parking tuple, which a policy-only save changes.
    s.frame_stats.parking_application().request(
        id,
        &nexus_pipeline::zone_application::parking_revision(cam),
        cam.ingest.enabled,
    );
    drop(saving);
    // Fire-and-forget: the engine's `config.changed` reconciler
    // listens for this and hot-starts a supervisor + pre-roll
    // ingester for the new (or modified) camera. `action` lets the
    // reconciler skip a DB roundtrip for the trivial cases.
    let _ = s
        .bus
        .publish(
            topic::CONFIG_CHANGED,
            &serde_json::json!({ "kind": "camera", "action": "upsert", "camera_id": id }),
        )
        .await;
    Ok(())
}

/// `POST /cameras` — create a new camera with a server-assigned
/// `id`. The engine `CameraId` is `i64`, so the UI has no way to
/// pick a stable id at create time (a derived string like
/// `cam-<ip>` won't deserialise as i64 and the path extractor
/// rejects it with 400 before we ever reach the handler). This
/// endpoint accepts the camera body verbatim, ignores any `id`
/// the caller passed, lets SQLite's `INTEGER PRIMARY KEY` rowid
/// alias assign one, and returns the populated config so the UI
/// can update its local state with the new id.
async fn create_camera(
    State(s): State<ApiState>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    operator: crate::auth::require_role::OperatorContext,
    Json(mut cam): Json<CameraConfig>,
) -> Result<Json<CameraConfig>, ApiError> {
    let session = Some(operator.0);
    // Force the id to zero so a careless body field can't trick
    // us into update-via-create — the store helper binds NULL
    // regardless, but zeroing here keeps the placeholder JSON
    // honest before the post-insert rewrite.
    cam.id = 0;
    // SPEC-252 — only the cloud sets the ALPR mode.
    cam.behavior.alpr_mode = nexus_config::AlprMode::Off;
    validate_analysis_url(&cam.ingest)?;
    cam.validate_finite()
        .and_then(|()| refuse_unrunnable_size(&s, &cam))
        .map_err(|why| ApiError(StatusCode::BAD_REQUEST, why))?;
    // Codec autodetect: if the operator didn't specify a codec
    // and the source is rtsp/rtsps, run one RTSP DESCRIBE probe
    // against the URL and stamp the result. Best-effort — if
    // the probe fails (auth challenge URL creds didn't satisfy,
    // network unreachable, non-H26x codec) we leave codec=None
    // and the reconciler's spawn-time warning fires instead.
    if cam.ingest.codec.is_none() {
        let scheme = cam.ingest.url.scheme();
        if scheme == "rtsp" || scheme == "rtsps" {
            match crate::discovery::rtsp_probe::probe_codec_for_url(&cam.ingest.url).await {
                Some(codec) => {
                    tracing::info!(
                        name = %cam.name,
                        codec = %codec,
                        "codec autodetected at camera-create"
                    );
                    cam.ingest.codec = Some(codec);
                }
                None => {
                    tracing::info!(
                        name = %cam.name,
                        "codec autodetect failed; leaving codec unspecified \
                         — pipeline will default to H.264 at spawn"
                    );
                }
            }
        }
    }
    // SPEC-088 — as `upsert_camera`.
    let saving = s.frame_stats.zone_application().saves().write().await;
    let tx_res: Result<(), nexus_store::StoreError> = async {
        let mut tx = s.store.begin_tx().await?;
        s.store.create_camera_tx(&mut tx, &mut cam).await?;
        let after_str = camera_audit_json(&cam);
        let resource_id = cam.id.to_string();
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            session.as_ref(),
            &headers,
            peer.ip(),
            "camera.create",
            "camera",
            Some(resource_id.as_str()),
            None,
            after_str.as_deref(),
        )
        .await?;
        nexus_store::Store::commit_tx(tx).await?;
        Ok(())
    }
    .await;
    if let Err(e) = tx_res {
        // Failure-path audit (standalone tx) — see upsert_camera
        // for the same pattern. `before` is unconditionally
        // `None` on a create, so we just record the attempted
        // payload as the failed "after".
        let attempted_str = camera_audit_json(&cam);
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            session.as_ref(),
            &headers,
            peer.ip(),
            "camera.create",
            "camera",
            None,
            nexus_store::audit::AuditOutcome::Failure,
            None,
            attempted_str.as_deref(),
        )
        .await;
        return Err(e.into());
    }
    // SPEC-088 — as `upsert_camera`.
    s.frame_stats.zone_application().request(
        cam.id,
        &nexus_pipeline::zone_application::zone_revision(&cam.zones),
        cam.ingest.enabled,
    );
    s.frame_stats.parking_application().request(
        cam.id,
        &nexus_pipeline::zone_application::parking_revision(&cam),
        cam.ingest.enabled,
    );
    drop(saving);
    let _ = s
        .bus
        .publish(
            topic::CONFIG_CHANGED,
            &serde_json::json!({
                "kind": "camera",
                "action": "create",
                "camera_id": cam.id,
            }),
        )
        .await;
    Ok(Json(cam))
}

async fn delete_camera(
    State(s): State<ApiState>,
    Path(id): Path<CameraId>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    operator: crate::auth::require_role::OperatorContext,
) -> Result<StatusCode, ApiError> {
    let session = Some(operator.0);
    // Keep the audit snapshot and removal ordered with saves and re-creation.
    let saving = s.frame_stats.zone_application().saves().write().await;
    let before = s
        .store
        .list_readable_cameras()
        .await
        .ok()
        .and_then(|(all, _)| all.into_iter().find(|c| c.id == id));
    let before_str = before.as_ref().and_then(camera_audit_json);
    let resource_id = id.to_string();
    // M6 Phase 4 Step 4.1 (tx-merge) — see upsert_camera.
    let tx_res: Result<bool, nexus_store::StoreError> = async {
        let mut tx = s.store.begin_tx().await?;
        if !s.store.delete_camera_tx(&mut tx, id).await? {
            // A retry after an ambiguous response must not audit a second removal.
            nexus_store::Store::commit_tx(tx).await?;
            return Ok(false);
        }
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            session.as_ref(),
            &headers,
            peer.ip(),
            "camera.delete",
            "camera",
            Some(resource_id.as_str()),
            before_str.as_deref(),
            None,
        )
        .await?;
        nexus_store::Store::commit_tx(tx).await?;
        Ok(true)
    }
    .await;
    if let Ok(false) = tx_res {
        return Ok(StatusCode::NO_CONTENT);
    }
    if let Err(e) = tx_res {
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            session.as_ref(),
            &headers,
            peer.ip(),
            "camera.delete",
            "camera",
            Some(resource_id.as_str()),
            nexus_store::audit::AuditOutcome::Failure,
            before_str.as_deref(),
            None,
        )
        .await;
        return Err(e.into());
    }
    // The delete cascaded its speaker assignment; its stop would now 404.
    s.talkdown.stop_where(|_, camera, _| camera == Some(id));
    // SPEC-088 — a deleted camera has no zone application left to report.
    s.frame_stats.zone_application().remove(id);
    s.frame_stats.parking_application().remove(id);
    // SPEC-252: its plate pipeline state, whatever its mode was.
    s.alpr_handle.forget(id);
    drop(saving);
    // Same channel as upsert — the reconciler diffs the live set
    // against the DB and stops the supervisor for any removed id.
    let _ = s
        .bus
        .publish(
            topic::CONFIG_CHANGED,
            &serde_json::json!({ "kind": "camera", "action": "delete", "camera_id": id }),
        )
        .await;
    Ok(StatusCode::NO_CONTENT)
}

/// A rule as `GET /v1/rules` and `GET /v1/admin/rules` list it: the rule and
/// the zone ids it names that a camera in its scope does not have (SPEC-223).
#[derive(serde::Serialize)]
struct RuleWithZoneReport {
    #[serde(flatten)]
    rule: RuleConfig,
    unresolved_zones: Vec<nexus_rules::UnresolvedZone>,
}

async fn list_rules(State(s): State<ApiState>) -> Result<Json<Vec<RuleWithZoneReport>>, ApiError> {
    let (cameras, _) = s.store.list_readable_cameras().await?;
    let rules = s.store.list_rules().await?.into_iter();
    Ok(Json(
        rules
            .map(|rule| RuleWithZoneReport {
                unresolved_zones: nexus_rules::unresolved_zones(&rule, &cameras),
                rule,
            })
            .collect(),
    ))
}

async fn upsert_rule(
    State(s): State<ApiState>,
    Path(id): Path<RuleId>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    admin: crate::auth::require_role::AdminContext,
    Json(mut rule): Json<RuleConfig>,
) -> Result<Json<RuleConfig>, ApiError> {
    let session = Some(admin.0);
    rule.id = id.clone();
    // M-Admin Phase 5 — compile the CEL before we touch the store.
    // Pre-Phase-5 a bad `when` field was silently accepted and only
    // crashed the engine on next restart (compile happens at load).
    // Returning 400 here lets the admin UI surface the precise
    // parser error instead of a generic 500/timeout. The upstream
    // `cel-interpreter` parser panics on some malformed inputs
    // (e.g. trailing operators), and the release profile aborts on
    // panic, so the compile runs in a child process (`cel_check`).
    if let Err(msg) = crate::cel_check::compile_isolated(&rule).await {
        // M6 Phase 4 Step 4.1 — record validation failures too so
        // operators can see "user tried to ship a broken CEL"
        // events in the audit log without scraping engine logs.
        let rule_id_str = id.to_string();
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            session.as_ref(),
            &headers,
            peer.ip(),
            "rule.upsert",
            "rule",
            Some(rule_id_str.as_str()),
            nexus_store::audit::AuditOutcome::Failure,
            None,
            None,
        )
        .await;
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid CEL in `when`: {msg}"),
        ));
    }
    validate_rule_talk_down_on_save(&s, &rule).await?;
    let before = s
        .store
        .list_rules()
        .await
        .ok()
        .and_then(|all| all.into_iter().find(|r| r.id == id));
    let before_str = before.as_ref().and_then(|b| serde_json::to_string(b).ok());
    let after_str = serde_json::to_string(&rule).ok();
    let rule_id_str = id.to_string();
    // M6 Phase 4 Step 4.1 (tx-merge) — see upsert_camera.
    let tx_res: Result<(), nexus_store::StoreError> = async {
        let mut tx = s.store.begin_tx().await?;
        s.store.upsert_rule_tx(&mut tx, &rule).await?;
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            session.as_ref(),
            &headers,
            peer.ip(),
            "rule.upsert",
            "rule",
            Some(rule_id_str.as_str()),
            before_str.as_deref(),
            after_str.as_deref(),
        )
        .await?;
        nexus_store::Store::commit_tx(tx).await?;
        Ok(())
    }
    .await;
    if let Err(e) = tx_res {
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            session.as_ref(),
            &headers,
            peer.ip(),
            "rule.upsert",
            "rule",
            Some(rule_id_str.as_str()),
            nexus_store::audit::AuditOutcome::Failure,
            before_str.as_deref(),
            None,
        )
        .await;
        return Err(e.into());
    }
    reload_rules_into_evaluator(&s, "upsert", &id).await;
    Ok(Json(rule))
}

/// `POST /rules` — create a new rule with a server-assigned id.
/// Mirrors `POST /cameras`: any `id` the caller passed in the body
/// is discarded and replaced with the next available `rule-<N>`
/// sequence (allocated inside the same tx that performs the
/// INSERT so concurrent creates can't collide). Returns the
/// populated [`RuleConfig`] so the UI can refresh its local state
/// with the new id without a second `list_rules` roundtrip.
async fn create_rule(
    State(s): State<ApiState>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    admin: crate::auth::require_role::AdminContext,
    Json(mut rule): Json<RuleConfig>,
) -> Result<Json<RuleConfig>, ApiError> {
    let session = Some(admin.0);
    // Same defence-in-depth as `create_camera` — zero the id field
    // before the tx so a careless body field can't trick us into
    // update-via-create. The tx will overwrite it with the freshly
    // allocated `rule-<N>` id before INSERT.
    rule.id.clear();
    // Compile the CEL up-front so a bad `when` produces a 400 with
    // the precise parser error, not a transactional INSERT-then-
    // rollback-without-context. Mirrors the upsert path.
    if let Err(msg) = crate::cel_check::compile_isolated(&rule).await {
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            session.as_ref(),
            &headers,
            peer.ip(),
            "rule.create",
            "rule",
            None,
            nexus_store::audit::AuditOutcome::Failure,
            None,
            None,
        )
        .await;
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid CEL in `when`: {msg}"),
        ));
    }
    validate_rule_talk_down_on_save(&s, &rule).await?;
    let tx_res: Result<(), nexus_store::StoreError> = async {
        let mut tx = s.store.begin_tx().await?;
        // Allocate the id INSIDE the tx so two concurrent
        // `POST /rules` calls can't both pick the same suffix.
        rule.id = s.store.next_rule_id_tx(&mut tx).await?;
        s.store.upsert_rule_tx(&mut tx, &rule).await?;
        let after_str = serde_json::to_string(&rule).ok();
        let resource_id = rule.id.clone();
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            session.as_ref(),
            &headers,
            peer.ip(),
            "rule.create",
            "rule",
            Some(resource_id.as_str()),
            None,
            after_str.as_deref(),
        )
        .await?;
        nexus_store::Store::commit_tx(tx).await?;
        Ok(())
    }
    .await;
    if let Err(e) = tx_res {
        // Failure-path audit — `before` is always None on create.
        let attempted_str = serde_json::to_string(&rule).ok();
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            session.as_ref(),
            &headers,
            peer.ip(),
            "rule.create",
            "rule",
            None,
            nexus_store::audit::AuditOutcome::Failure,
            None,
            attempted_str.as_deref(),
        )
        .await;
        return Err(e.into());
    }
    reload_rules_into_evaluator(&s, "create", &rule.id).await;
    Ok(Json(rule))
}

async fn delete_rule(
    State(s): State<ApiState>,
    Path(id): Path<RuleId>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    admin: crate::auth::require_role::AdminContext,
) -> Result<StatusCode, ApiError> {
    let session = Some(admin.0);
    let before = s
        .store
        .list_rules()
        .await
        .ok()
        .and_then(|all| all.into_iter().find(|r| r.id == id));
    let before_str = before.as_ref().and_then(|b| serde_json::to_string(b).ok());
    let rule_id_str = id.to_string();
    // M6 Phase 4 Step 4.1 (tx-merge) — see upsert_camera.
    let tx_res: Result<(), nexus_store::StoreError> = async {
        let mut tx = s.store.begin_tx().await?;
        s.store.delete_rule_tx(&mut tx, &id).await?;
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            session.as_ref(),
            &headers,
            peer.ip(),
            "rule.delete",
            "rule",
            Some(rule_id_str.as_str()),
            before_str.as_deref(),
            None,
        )
        .await?;
        nexus_store::Store::commit_tx(tx).await?;
        Ok(())
    }
    .await;
    if let Err(e) = tx_res {
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            session.as_ref(),
            &headers,
            peer.ip(),
            "rule.delete",
            "rule",
            Some(rule_id_str.as_str()),
            nexus_store::audit::AuditOutcome::Failure,
            before_str.as_deref(),
            None,
        )
        .await;
        return Err(e.into());
    }
    reload_rules_into_evaluator(&s, "delete", &id).await;
    Ok(StatusCode::NO_CONTENT)
}

/// Push the current rule set from the store into the shared
/// [`RuleEvaluator`] so the next frame evaluated by every
/// per-camera supervisor sees the edit. Best-effort: we already
/// returned success to the admin caller (DB write + audit
/// succeeded), so a reload failure here is logged at WARN but
/// does not fail the response. On next engine restart the rules
/// are recompiled from the store regardless, so this is
/// strictly a hot-reload accelerator — never the source of
/// truth.
///
/// Failure modes:
///   * `store.list_rules` fails — almost certainly a DB-level
///     issue that the caller's previous write would also have
///     surfaced; log it.
///   * `evaluator.reload` fails — a *different* rule in the
///     store has an invalid `when` clause that `cel_check::compile_isolated`
///     never had a chance to catch (e.g. it was written by an
///     older build that didn't validate). Log the offending
///     rule id so the operator can find and fix it.
pub(crate) async fn reload_rules_into_evaluator(s: &ApiState, op: &str, rule_id: &RuleId) {
    // List, vet and reload as one step: vetting can take a child spawn per new
    // expression, and two interleaved reloads could store the older set last.
    static RELOAD: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _one_at_a_time = RELOAD.lock().await;
    match s.store.list_rules().await {
        Ok(rules) => {
            // Compiled in a child first, as at boot (BUG-385): the reload
            // re-parses every stored rule, not only the one just written.
            let rules = match crate::cel_check::vet_rules(rules).await {
                Ok(rules) => rules,
                Err(e) => {
                    tracing::warn!(
                        op,
                        rule = %rule_id,
                        "rule {op} persisted but the CEL check could not run: {e}; \
                         supervisors will keep using the previously-compiled \
                         rule set until the next rule change"
                    );
                    return publish_rules_changed(s).await;
                }
            };
            if let Err(e) = s.evaluator.reload(&rules) {
                tracing::warn!(
                    op,
                    rule = %rule_id,
                    "rule {op} persisted but evaluator reload failed: {e}; \
                     supervisors will keep using the previously-compiled \
                     rule set until next engine restart"
                );
            } else {
                tracing::info!(
                    op,
                    rule = %rule_id,
                    count = rules.len(),
                    "rule {op}: evaluator reloaded"
                );
            }
        }
        Err(e) => {
            tracing::warn!(
                op,
                rule = %rule_id,
                "rule {op} persisted but re-reading rules from store \
                 for evaluator reload failed: {e}"
            );
        }
    }
    publish_rules_changed(s).await;
}

/// Every rules mutation funnels through the reload above, so one publish here
/// is what stops a local edit from diverging unreported (BUG-165/BUG-163).
/// Unconditional: the store moved even when the evaluator reload failed, so the
/// hash is stale either way. `kind` keeps the camera reconciler from running a
/// pointless pass.
async fn publish_rules_changed(s: &ApiState) {
    let _ = s
        .bus
        .publish(
            topic::CONFIG_CHANGED,
            &serde_json::json!({ "kind": "rules" }),
        )
        .await;
}

/// M-Admin Phase 5 — compile-only CEL validation endpoint.
///
/// Lets the admin UI surface "is this `when` expression syntactically
/// valid + references only known fields" on textarea blur, without
/// having to PUT the whole rule (which would also persist + audit).
///
/// Always returns 200 with a `{ok, error?}` body so the UI can render
/// the error inline; a 4xx would force the caller to special-case
/// "valid response" vs "invalid input" vs "transport failure".
#[derive(serde::Deserialize, Default)]
struct ValidateRuleReq {
    when: String,
    /// Optional: lets validate warn about steps the core cannot play.
    #[serde(default)]
    talk_down: Option<nexus_config::RuleTalkDown>,
}

#[derive(serde::Serialize)]
struct ValidateRuleResp {
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    /// Non-blocking findings; `ok` stays true.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<String>,
}

async fn validate_rule(
    State(s): State<ApiState>,
    Json(req): Json<ValidateRuleReq>,
) -> Json<ValidateRuleResp> {
    let mut warnings = Vec::new();
    for step in req.talk_down.iter().flat_map(|t| &t.steps) {
        // Same lookup the responder's library uses; a store error is not a warning.
        if matches!(s.store.get_talkdown_audio(&step.audio_uid).await, Ok(None)) {
            warnings.push(format!(
                "talk_down audio {} is not in this core's library; the step will be skipped",
                step.audio_uid
            ));
        }
    }
    // Build a stub RuleConfig — only `when` is read by the compiler;
    // every other field is filled with a harmless default so we can
    // reuse the exact `CelEngine::compile()` path the loader uses.
    let stub = RuleConfig {
        id: "__validate__".into(),
        name: "validate".into(),
        predicate: nexus_config::RulePredicate {
            when: req.when,
            severity: "low".into(),
        },
        gates: nexus_config::RuleGates::default(),
        debounce: nexus_config::RuleDebounce {
            min_track_age_ms: 0,
            consecutive_frames: 1,
            cooldown_ms: 0,
            ..Default::default()
        },
        enabled: true,
        sinks: Vec::new(),
        verify: false,
        talk_down: None,
    };
    match crate::cel_check::compile_isolated(&stub).await {
        Ok(()) => Json(ValidateRuleResp {
            ok: true,
            error: None,
            warnings,
        }),
        Err(msg) => Json(ValidateRuleResp {
            ok: false,
            error: Some(msg),
            warnings,
        }),
    }
}

/// `GET /api/v1/rules/schema` — what the CEL editor's completion source
/// can suggest from a live engine instance.
///
/// Two slices:
///
/// * `labels` — every detector label the currently-loaded model kinds
///   are known to emit. Sourced from the prompt catalog the camera
///   form already consumes.
/// * `attribute_keys` — every `object.attributes['...']` key the
///   annotator stamps. Hardcoded for now (this matches the static
///   list in `crates/nexus-tracker/src/annotator.rs`); future
///   annotators can extend this without a UI rebuild.
///
/// Both are advisory: the UI keeps its own static fallback so the
/// editor still completes when the engine is unreachable.
#[derive(serde::Serialize)]
struct RulesSchemaResp {
    labels: Vec<String>,
    attribute_keys: Vec<&'static str>,
}

async fn get_rules_schema(State(s): State<ApiState>) -> Json<RulesSchemaResp> {
    let mut labels: Vec<String> = s
        .model_prompts
        .kinds
        .iter()
        .flat_map(|k| k.prompts.iter().cloned())
        .collect();
    labels.sort();
    labels.dedup();
    Json(RulesSchemaResp {
        labels,
        attribute_keys: vec![
            "motion.speed_class",
            "motion.direction",
            "motion.parked_vehicle",
            "motion.dwell_seconds",
            "motion.zone_state",
            "motion.zone_ids",
            "group.size",
            "plate_list",
            "plate_list_possible",
        ],
    })
}

/// ADR-095 save-time check of a rule's talk-down action (shape, D10 window,
/// and that a named `speaker_id` exists on this core).
pub(crate) async fn validate_rule_talk_down_on_save(
    s: &ApiState,
    rule: &RuleConfig,
) -> Result<(), ApiError> {
    rule.validate_talk_down()
        .map_err(|e| ApiError(StatusCode::BAD_REQUEST, format!("rule {:?}: {e}", rule.id)))?;
    if let Some(id) = rule.talk_down.as_ref().and_then(|t| t.speaker_id) {
        if s.store.get_speaker(id).await?.is_none() {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!(
                    "rule {:?}: talk_down speaker_id {id} is not a speaker on this core",
                    rule.id
                ),
            ));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// POST /rules/preview — "what would this rule have fired on?"
//
// Replays the candidate rule against the last N hours of
// `motion_events` (the per-track lifecycle table from M2.1) and
// returns the rows whose synthetic TrackedObject matches the
// rule's CEL predicate AND zone gate. Lets operators tune a rule
// against real data before saving it.
//
// Approximations vs. the live pipeline:
//   * Debounce gates (min_track_age_ms, consecutive_frames,
//     cooldown_ms) are NOT applied — the preview wants to surface
//     every raw match so the operator can see what gets filtered.
//     The "Debounce" panel still lets them tune those numbers
//     separately; the preview is for the predicate + zone work.
//   * `age_ms` on the synthetic object is set to 0 because we
//     can't reconstruct true track-age from a single row. Rules
//     that read `object.age_ms` will see 0 in preview — call out
//     in the UI hint.
//   * `now.*` reflects the wall-clock at preview time, not the
//     historical timestamp the row came from. Time-of-day rules
//     (e.g. "after 22:00") preview against the operator's current
//     hour, which matches what they're about to deploy.
// ---------------------------------------------------------------------------

/// Request body for `POST /rules/preview`.
#[derive(serde::Deserialize)]
struct PreviewRuleReq {
    /// The candidate rule. Compiled fresh per request; never
    /// persisted. The pipeline's loaded ruleset is unaffected.
    rule: RuleConfig,
    /// Window start, milliseconds since the Unix epoch. Defaults
    /// to `until_ms - 24h` when omitted.
    #[serde(default)]
    since_ms: Option<i64>,
    /// Window end, milliseconds since the Unix epoch. Defaults to
    /// "now" when omitted.
    #[serde(default)]
    until_ms: Option<i64>,
    /// Hard cap on rows scanned + returned. Default 500; clamped
    /// to `[1, 5000]`. The UI shows "stopped at N — widen the
    /// window to see more" rather than paginating.
    #[serde(default)]
    limit: Option<u32>,
}

/// One past detection that would have matched the candidate rule.
/// Fields mirror the columns of `motion_events` plus the camera
/// name (joined client-side via the cameras list the caller
/// already has cached). `clip_id` lets the UI deep-link into the
/// existing clip playback view.
#[derive(serde::Serialize)]
struct PreviewMatch {
    motion_event_id: nexus_store::MotionEventId,
    camera_id: CameraId,
    clip_id: nexus_store::ClipId,
    track_id: nexus_types::TrackId,
    captured_at: String,
    label: String,
    confidence: f32,
    bbox: nexus_types::BBox,
}

/// Response body for `POST /rules/preview`.
#[derive(serde::Serialize)]
struct PreviewRuleResp {
    /// Matching rows, most-recent-first.
    matches: Vec<PreviewMatch>,
    /// Total `motion_events` rows scanned (i.e. the SQL result
    /// length before predicate filtering). Lets the UI show
    /// "scanned 500 of 12,431 in the last 24h".
    scanned: u32,
    /// The window the scan actually used, echoed back as ISO-8601
    /// so the UI can render "from <X> to <Y>" without re-parsing
    /// the operator's input.
    window_start: String,
    window_end: String,
    /// `true` if `scanned == limit` — i.e. there were more rows
    /// in the window than the cap allowed. The UI nudges the
    /// operator to either widen the window or accept the truncation.
    limit_hit: bool,
    /// Histogram of the distinct labels in the scanned window,
    /// most-frequent first. Lets the UI show a "saw these
    /// labels in the window" hint when the rule returned zero
    /// matches — the single most useful diagnostic for the
    /// common foot-gun of writing `object.label == 'vehicle'`
    /// against a YOLO/COCO pipeline that emits namespaced
    /// labels like `vehicle.car`, `vehicle.truck`, etc.
    /// Truncated to the top 32 labels so a noisy pipeline can't
    /// blow up the response body.
    scanned_labels: Vec<ScannedLabel>,
    /// Number of scanned rows whose per-row CEL evaluation
    /// returned an `Err` (e.g. missing attribute, type mismatch,
    /// `startsWith` arity wrong). These are silently skipped by
    /// the matcher so a single malformed row can't poison the
    /// whole preview, but we still need to surface the count
    /// because a non-zero value here is almost always the cause
    /// of "my rule should match this label but it doesn't".
    eval_errors: u32,
    /// First per-row eval error message (deduped). Mirrors the
    /// shape of `error` but at the per-row layer instead of
    /// compile-time. Lets the UI show "15 of 49 rows errored:
    /// <msg>" so the operator can fix the predicate.
    #[serde(skip_serializing_if = "Option::is_none")]
    eval_first_error: Option<String>,
    /// Total number of rows rejected by the zone gate before
    /// reaching the CEL matcher. Non-zero here when the rule
    /// has `zones` configured AND some rows' bbox-centres fall
    /// outside every resolved zone polygon. The fourth silent
    /// rejection path (after compile-error, eval-error, and
    /// CEL-returns-false) — surfaced because it's invisible
    /// from the predicate alone: the rule looks correct but
    /// zones are filtering everything.
    zone_filtered: u32,
    /// Echo of the CEL `when` string the engine actually compiled.
    /// Verbatim from `req.rule.when` — lets the UI sanity-check
    /// that the form really sent what the operator typed (the
    /// most common cause of "my rule doesn't match" complaints
    /// turns out to be a stale form state sending the wrong
    /// expression entirely).
    effective_when: String,
    /// Compile / validation error if the rule's CEL didn't parse.
    /// When set, `matches` is empty and the UI shows the error
    /// inline (same pattern as `/rules/validate`).
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// One bucket in `PreviewRuleResp::scanned_labels`. Kept as a
/// tuple-ish struct rather than `HashMap<String, u32>` so the JSON
/// preserves the most-frequent-first ordering the UI displays.
///
/// `matched` lets the UI render the per-label scoreboard the
/// operator needs to see when a rule "should" match a known
/// label but doesn't: "vehicle.car: 49 scanned / 49 matched,
/// person: 12 scanned / 0 matched" — the latter line points the
/// finger directly at the broken predicate.
#[derive(serde::Serialize)]
struct ScannedLabel {
    label: String,
    count: u32,
    /// Subset of `count` that satisfied the rule's CEL predicate
    /// (post zone-gate). 0 = none, == count = all.
    matched: u32,
    /// Subset of `count` rejected by the zone gate BEFORE
    /// reaching the CEL matcher. Surfacing this per-label is
    /// crucial: it's how an operator distinguishes "my
    /// predicate is wrong" (matched=0 with zone_filtered=0)
    /// from "my zones don't cover where this label appears"
    /// (zone_filtered == count).
    zone_filtered: u32,
    /// Byte-level representation of the label, as a JSON array of
    /// u8 values, attached ONLY when `matched == 0 && count > 0
    /// && zone_filtered == 0`. This is the tiebreaker for the
    /// very-confusing case where the chip text reads identical
    /// to the operator's literal but `==` still returns false
    /// AND no zone filtering happened — invisible characters
    /// (zero-width-joiner, BOM, NBSP, smart quotes) are the
    /// usual culprit, and only a byte dump reveals them.
    #[serde(skip_serializing_if = "Option::is_none")]
    label_bytes: Option<Vec<u8>>,
}

async fn preview_rule(
    State(s): State<ApiState>,
    Json(req): Json<PreviewRuleReq>,
) -> Result<Json<PreviewRuleResp>, ApiError> {
    use chrono::TimeZone;

    // Default window: last 24h. Caller may override either bound.
    let now_ms = chrono::Utc::now().timestamp_millis();
    let until_ms = req.until_ms.unwrap_or(now_ms);
    let since_ms = req.since_ms.unwrap_or(until_ms - 24 * 3600 * 1000);
    if since_ms >= until_ms {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "since_ms must be < until_ms".into(),
        ));
    }
    let limit = req.limit.unwrap_or(500).clamp(1, 5000);

    // Compile first so a bad CEL string is reported immediately
    // (and we avoid scanning motion_events on a doomed request).
    if let Err(msg) = crate::cel_check::compile_isolated(&req.rule).await {
        let window_start = chrono::Utc
            .timestamp_millis_opt(since_ms)
            .single()
            .unwrap_or_else(chrono::Utc::now)
            .to_rfc3339();
        let window_end = chrono::Utc
            .timestamp_millis_opt(until_ms)
            .single()
            .unwrap_or_else(chrono::Utc::now)
            .to_rfc3339();
        return Ok(Json(PreviewRuleResp {
            matches: vec![],
            scanned: 0,
            window_start,
            window_end,
            limit_hit: false,
            scanned_labels: vec![],
            eval_errors: 0,
            eval_first_error: None,
            zone_filtered: 0,
            effective_when: req.rule.predicate.when.clone(),
            error: Some(msg),
        }));
    }

    // Build a one-rule RuleEvaluator. We bypass it on purpose for
    // the per-object loop (we want raw predicate matches, no
    // debounce), but the compile path is the same. This in-process compile
    // is safe only because `compile_isolated` above has just accepted the
    // same expression (BUG-385).
    let engine = CelEngine::new();
    let compiled = engine
        .compile(&req.rule)
        .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.to_string()))?;

    // Resolve the camera scope: `camera_filter` on the rule wins.
    // We also need every camera's zones so the per-row zone gate
    // can look them up by id (same logic as RuleEvaluator).
    let all_cameras = s.store.list_cameras().await?;
    let camera_scope: Option<Vec<CameraId>> = req.rule.gates.camera_filter.clone();

    let from = chrono::Utc
        .timestamp_millis_opt(since_ms)
        .single()
        .ok_or_else(|| ApiError(StatusCode::BAD_REQUEST, "since_ms out of range".into()))?;
    let to = chrono::Utc
        .timestamp_millis_opt(until_ms)
        .single()
        .ok_or_else(|| ApiError(StatusCode::BAD_REQUEST, "until_ms out of range".into()))?;

    let rows = s
        .store
        .list_motion_events_across_cameras(camera_scope.as_deref(), from, to, limit as i64)
        .await?;
    let scanned = rows.len() as u32;
    let limit_hit = scanned == limit;

    // Build a camera_id → &[ZoneConfig] lookup once so the
    // per-row zone gate is O(1) instead of O(cameras).
    let zones_by_camera: std::collections::HashMap<CameraId, &[nexus_config::ZoneConfig]> =
        all_cameras
            .iter()
            .map(|c| (c.id, c.zones.as_slice()))
            .collect();

    let mut matches: Vec<PreviewMatch> = Vec::new();
    // Track silently-swallowed CEL eval errors so the response
    // can surface them. A non-zero count here is almost always
    // the explanation when a rule "should" match but doesn't:
    // e.g. predicate references `object.attributes['x']` on a
    // synthetic preview object whose attributes are empty.
    let mut eval_errors: u32 = 0;
    let mut eval_first_error: Option<String> = None;
    // Per-label scoreboards. `matched` counts rows that
    // produced `Ok(true)`. `zone_filtered` counts rows that
    // were rejected by the zone gate BEFORE reaching the CEL
    // matcher — the third silent rejection path that
    // produces "label scanned 12 times, matched 0" with no
    // other explanation. Surfacing the two separately is the
    // only way the operator can tell "my CEL is wrong" from
    // "my zones reject this label's bboxes".
    let mut matched_by_label: std::collections::HashMap<String, u32> =
        std::collections::HashMap::new();
    let mut zone_filtered_by_label: std::collections::HashMap<String, u32> =
        std::collections::HashMap::new();
    let mut zone_filtered_total: u32 = 0;
    for row in &rows {
        let synthetic = nexus_types::TrackedObject {
            track_id: row.track_id,
            label: row.label.clone(),
            confidence: row.confidence,
            bbox: row.bbox,
            // Reconstructed from a persisted motion_events row; we don't know
            // whether that box was a live detection or a predicted position,
            // so leave it None (rule eval falls back to `bbox`).
            detection_bbox: None,
            age_frames: 0,
            age_ms: 0,
            attributes: Default::default(),
        };

        // Apply the zone gate the same way RuleEvaluator does —
        // we want preview parity for the gate path even though we
        // deliberately skip the debounce/cooldown gates.
        if let Some(zone_ids) = req.rule.gates.zones.as_ref().filter(|ids| !ids.is_empty()) {
            let cam_zones = zones_by_camera.get(&row.camera_id).copied().unwrap_or(&[]);
            let resolved: Vec<&nexus_config::ZoneConfig> = zone_ids
                .iter()
                .filter_map(|id| cam_zones.iter().find(|z| &z.id == id))
                .collect();
            // Mirror the "all-unresolved ⇒ suppress everywhere"
            // semantics from RuleEvaluator. We need the frame
            // dims to normalise; motion_events doesn't carry
            // them, so fall back to the camera's most recent
            // cached frame (almost always present once the
            // pipeline has been running for a few seconds). If
            // no cache entry exists yet, default to (1920,1080)
            // — operator-facing preview, not security-critical
            // path; the only cost of a wrong default is a
            // slight bbox-centre offset.
            let (fw, fh) = s
                .cache
                .get(row.camera_id)
                .map(|e| (e.frame.width.max(1), e.frame.height.max(1)))
                .unwrap_or((1920, 1080));
            let (cx, cy) = synthetic.bbox.center();
            let nx = (cx / fw as f32).clamp(0.0, 1.0);
            let ny = (cy / fh as f32).clamp(0.0, 1.0);
            let inside_any = resolved
                .iter()
                .any(|z| preview_point_in_polygon(nx, ny, &z.polygon));
            if !inside_any {
                *zone_filtered_by_label.entry(row.label.clone()).or_insert(0) += 1;
                zone_filtered_total += 1;
                continue;
            }
        }

        match s
            .evaluator
            .matches_in_timezone(&compiled, &synthetic, row.camera_id)
        {
            Ok(true) => {
                *matched_by_label.entry(row.label.clone()).or_insert(0) += 1;
                matches.push(PreviewMatch {
                    motion_event_id: row.id,
                    camera_id: row.camera_id,
                    clip_id: row.clip_id,
                    track_id: row.track_id,
                    captured_at: row.captured_at.to_rfc3339(),
                    label: row.label.clone(),
                    confidence: row.confidence,
                    bbox: row.bbox,
                });
            }
            Ok(false) => {}
            // Per-row errors are intentionally swallowed for the
            // matcher (a single malformed attribute shouldn't
            // poison the whole result set), but we count them
            // and capture the first message so the response can
            // surface them. The UI shows "X of N rows errored:
            // <msg>" — the missing piece that turns a silent
            // zero-match into an actionable error.
            Err(e) => {
                eval_errors += 1;
                if eval_first_error.is_none() {
                    let msg = e.to_string();
                    tracing::warn!(
                        rule_id = %req.rule.id,
                        label = %row.label,
                        error = %msg,
                        "preview: CEL eval error on row (counted, swallowed)"
                    );
                    eval_first_error = Some(msg);
                }
            }
        }
    }

    if eval_errors > 0 {
        tracing::warn!(
            rule_id = %req.rule.id,
            eval_errors,
            scanned,
            "preview: {} of {} scanned rows errored during CEL eval (first: {:?})",
            eval_errors,
            scanned,
            eval_first_error.as_deref().unwrap_or(""),
        );
    }

    Ok(Json(PreviewRuleResp {
        matches,
        scanned,
        window_start: from.to_rfc3339(),
        window_end: to.to_rfc3339(),
        limit_hit,
        scanned_labels: tally_scanned_labels(&rows, 32, &matched_by_label, &zone_filtered_by_label),
        eval_errors,
        eval_first_error,
        zone_filtered: zone_filtered_total,
        effective_when: req.rule.predicate.when.clone(),
        error: None,
    }))
}

/// Bucket the scanned rows by `label`, return the top-N most
/// frequent (descending). Powers the "saw these labels in the
/// window" hint the UI shows when a rule returns zero matches —
/// the single fastest way to spot the common foot-gun of writing
/// `object.label == 'vehicle'` against a COCO pipeline that emits
/// `vehicle.car`, `vehicle.truck`, etc. (see
/// `nexus-inference/src/yolo.rs::map_coco_to_domain_label`).
///
/// `top_n` caps the response so a noisy pipeline (e.g. an
/// open-vocab detector with 200 distinct prompts) can't make the
/// preview JSON huge. 32 is enough headroom for every label the
/// COCO-domain mapper emits plus typical open-vocab prompt sets.
///
/// `matched_by_label` is the per-label scoreboard from the
/// matcher loop, used to populate `ScannedLabel.matched` (and
/// `label_bytes` for the byte-level diagnostic when a label was
/// scanned but matched zero times).
fn tally_scanned_labels(
    rows: &[nexus_store::MotionEventRow],
    top_n: usize,
    matched_by_label: &std::collections::HashMap<String, u32>,
    zone_filtered_by_label: &std::collections::HashMap<String, u32>,
) -> Vec<ScannedLabel> {
    use std::collections::HashMap;
    let mut counts: HashMap<&str, u32> = HashMap::new();
    for row in rows {
        *counts.entry(row.label.as_str()).or_insert(0) += 1;
    }
    let mut v: Vec<ScannedLabel> = counts
        .into_iter()
        .map(|(label, count)| {
            let matched = matched_by_label.get(label).copied().unwrap_or(0);
            let zone_filtered = zone_filtered_by_label.get(label).copied().unwrap_or(0);
            // Only attach the byte dump for the genuinely
            // surprising case ("label appears N times, matched
            // 0, AND none were zone-filtered"); when
            // zone_filtered > 0 the explanation is the zone
            // gate, not the predicate, so a byte dump would
            // just be noise.
            let label_bytes = if matched == 0 && count > 0 && zone_filtered == 0 {
                Some(label.as_bytes().to_vec())
            } else {
                None
            };
            ScannedLabel {
                label: label.to_string(),
                count,
                matched,
                zone_filtered,
                label_bytes,
            }
        })
        .collect();
    // Descending by count, then ascending by label for stable
    // ordering when two labels tie (otherwise HashMap iteration
    // order makes the response flap between requests).
    v.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.label.cmp(&b.label)));
    v.truncate(top_n);
    v
}

/// Even-odd winding on a normalised polygon. Inlined here (copy of
/// the helper inside `nexus-rules`) so the preview path doesn't
/// have to expose its internals or pull in nexus-tracker.
fn preview_point_in_polygon(x: f32, y: f32, poly: &[(f32, f32)]) -> bool {
    if poly.len() < 3 {
        return false;
    }
    let mut inside = false;
    let n = poly.len();
    let xd = x as f64;
    let yd = y as f64;
    for i in 0..n {
        let (p1x, p1y) = poly[i];
        let (p2x, p2y) = poly[(i + 1) % n];
        let p1x = p1x as f64;
        let p1y = p1y as f64;
        let p2x = p2x as f64;
        let p2y = p2y as f64;
        let intersects = ((p1y > yd) != (p2y > yd))
            && (xd < ((p2x - p1x) * (yd - p1y) / ((p2y - p1y) + 1e-9) + p1x));
        if intersects {
            inside = !inside;
        }
    }
    inside
}

#[derive(serde::Deserialize)]
struct EventsQuery {
    limit: Option<i64>,
    /// M-Event-Audit filter: `true` = alert queue only, `false` =
    /// audit-only (off-schedule) events, omitted = the full audit.
    alerted: Option<bool>,
}

/// M_PERF_CROWD F1 — `?attributes=full` opts the SSE subscriber in
/// to the heavy `FrameMetadata` topic (per-object attributes map).
/// Any other value (or absent) keeps the default bandwidth-lite
/// `FrameMetadataLite` topic.
#[derive(serde::Deserialize)]
struct StreamMetadataQuery {
    attributes: Option<String>,
}

/// Events-list item: the recorded `AlertEvent` plus its M-Event-Audit
/// `alerted` classification. The flag is flattened onto the event so
/// existing consumers that read only the `AlertEvent` fields are
/// unaffected, while the console can split Events (all) from Alerts
/// (`alerted`).
#[derive(serde::Serialize)]
struct EventListItem {
    #[serde(flatten)]
    event: AlertEvent,
    alerted: bool,
}

async fn list_events(
    State(s): State<ApiState>,
    Query(q): Query<EventsQuery>,
) -> Result<Json<Vec<EventListItem>>, ApiError> {
    let limit = q.limit.unwrap_or(100).clamp(1, 1000);
    let evs = s
        .store
        .list_recent_events_with_alerted(limit, q.alerted)
        .await?;
    Ok(Json(
        evs.into_iter()
            .map(|(event, alerted)| EventListItem { event, alerted })
            .collect(),
    ))
}

async fn get_latest_frame_meta(
    State(s): State<ApiState>,
    Path(id): Path<CameraId>,
) -> Result<Json<FrameMetadata>, ApiError> {
    let entry = s
        .cache
        .get(id)
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "no frame for camera".into()))?;
    let f = &entry.frame;
    // `objects` trail `frame`: the frame is published at decode rate and the
    // objects at inference rate (BUG-136), so `objects_frame_id` names the
    // frame they were actually computed on. They are reported anyway — the
    // local viewer draws every bbox from this route, and a blank overlay is
    // worse than one that lags the video.
    Ok(Json(FrameMetadata {
        camera_id: f.camera_id,
        frame_id: f.frame_id,
        captured_at: f.captured_at,
        width: f.width,
        height: f.height,
        trace_id: f.trace_id.clone(),
        objects: entry.objects.clone(),
    }))
}

/// M-Admin Phase 0 closeout — per-camera frame stats response.
/// Returned by `GET /v1/cameras/:id/stats`. `last_frame_age_ms`
/// is computed at request time so the UI doesn't have to maintain
/// its own wall-clock offset; `null` means no frame has ever been
/// observed for this camera (supervisor hasn't started or source
/// hasn't yet produced a frame).
#[derive(serde::Serialize)]
struct CameraFrameStatsView {
    camera_id: CameraId,
    last_frame_at: Option<chrono::DateTime<chrono::Utc>>,
    last_frame_age_ms: Option<i64>,
    fps_ema: f64,
    frames_emitted: u64,
    frames_dropped: u64,
    /// Frames the source produced that the analysis loop never saw, counted
    /// from `frame_id` gaps — the bounded source channel overflowing, plus
    /// the latest-wins tap coalescing while the loop is slow or wedged.
    /// Distinct from `frames_dropped`, which is the motion gate doing its job.
    frames_backpressure_dropped: u64,
    /// SPEC-263 — tracks the never-moved filter marked static on the latest
    /// analysed frame. Counts marks, not distinct objects: a track the
    /// parking-lot filter had already marked is included.
    unmoved_marked: u32,
    /// SPEC-263 — marks the never-moved filter has newly made since the
    /// camera was last (re)spawned. Counts marks, not distinct objects: one
    /// is added for every newly marked track, including a track marked at
    /// birth from the filter's memory of a fixture's box.
    unmoved_marked_total: u64,
    /// Frames per second that reached the tracker: the rate association
    /// and the rules work at, as opposed to the source rate in `fps_ema`.
    analysed_fps: f32,
    source_width: u32,
    source_height: u32,
    /// Number of frames with a successful stage-2 pass, including
    /// long-distance discovery and the crowded-scene tile cascade.
    tile_invocations: u64,
    /// Total tile boxes stage-1 did not already have (after the merge's
    /// de-duplication and the global `top_k`) across all `tile_invocations`.
    tile_detections_added: u64,
    /// The share of `tile_detections_added` found by discovery cells;
    /// the rest came from density tiles.
    tile_discovery_detections_added: u64,
    /// Cumulative wall-clock ms spent inside `run_tile_inference`.
    /// Divide by `tile_invocations` for mean per-cascade latency.
    tile_inference_ms_total: u64,
    /// BUG-071 — compressed access units the RGB branch's decoder-input
    /// queue leaked, i.e. frames damaged *before* the decoder saw them.
    /// Sustained non-zero means the decoder cannot keep up with the camera
    /// and the picture is being corrupted to make room; the visible symptom
    /// is smeared motion and blocky residue until the next keyframe, not a
    /// dropped frame. Distinct from `frames_dropped`, which counts whole
    /// decoded frames the motion gate discarded on purpose.
    decoder_input_drops: u64,
    /// BUG-071 — frames the decoder actually produced, counted on its src
    /// pad. The only honest decode-throughput number: every chain ends in a
    /// `videorate` that pads a starved decoder back to the requested rate
    /// by duplicating buffers, so `sampled_frames` below reads a flat
    /// nominal figure however little the hardware managed. A large gap
    /// between the two means the picture is mostly duplicated padding.
    decoder_output_frames: u64,
    /// Frames delivered to the RGB appsink — **after** `videorate` padding,
    /// so duplicates count as real frames. Correct denominator for
    /// `duplicate_frames`; wrong one for decode throughput.
    sampled_frames: u64,
    /// Of `sampled_frames`, how many re-served a picture seen 2–12 frames
    /// earlier — the decoder handing back a surface it had already given
    /// us. Repeats at distance 1 (static scene, `videorate` padding) are
    /// excluded and never counted.
    duplicate_frames: u64,
    /// `duplicate_frames` per thousand `sampled_frames`, precomputed so a
    /// dashboard doesn't have to guard the divide.
    duplicate_per_mille: u64,
    /// SPEC-069 Phase 1 (P2) — windowed (5s trailing) output rate off the
    /// decoder's own src pad. This is the throughput number ceiling
    /// calibration is calculated from; `sampled_fps` below can read a flat
    /// nominal rate even while this one is starved.
    decoder_output_fps: f32,
    /// SPEC-069 Phase 1 (P2) — windowed (5s trailing) delivery rate at the
    /// RGB appsink, i.e. what the engine is actually fed post-padding. Shares
    /// its window with `decoder_output_fps` above, which is what makes the
    /// gap between the two a legitimate measure of `videorate` padding.
    sampled_fps: f32,
    /// SPEC-069 Phase 1 (P2) — geometry read off the decoder's src pad
    /// caps, i.e. the true decoded resolution (not whatever a downstream
    /// `videoscale` produces). Zero until the first frame lands.
    decoder_width: u32,
    decoder_height: u32,
    /// SPEC-069 Phase 1 — one word an operator can act on:
    /// `unknown` | `healthy` | `near` | `over` | `substream_unavailable`.
    /// See `decode_verdict::compute_decode_verdict` for the precedence
    /// rules that pick it.
    decode_verdict: &'static str,
    /// Human-readable expansion of `decode_verdict`, naming the specific
    /// fixed-function GPU engine that is binding (per the P2 amendment,
    /// this is whichever `video-*` engine class is saturating, not
    /// necessarily decode).
    decode_summary: String,
    /// SPEC-069 Phase 1 (P2) — rough fps ceiling for this camera's decode
    /// path, extrapolated from `decoder_output_fps` at the binding
    /// engine's current utilization. `null` when the engine has never
    /// been observed doing meaningful work (never-saturated fallback —
    /// extrapolating from a near-zero divisor would fabricate a number).
    decode_ceiling_fps: Option<f32>,
    /// SPEC-069 Phase 1 (P3) — which stream analysis is actually reading
    /// right now (substream vs. mainstream fallback) and at what geometry
    /// / rate. `null` if this camera has no supervisor spawned yet.
    analysis_stream: Option<nexus_pipeline::AnalysisStreamStatus>,
    /// SPEC-088 — the zone revision and enabled flag saved now against what
    /// the camera's supervisor generations acknowledged. Absent only for a
    /// camera that is not saved, which a reader takes as "not reported",
    /// never as applied.
    #[serde(skip_serializing_if = "Option::is_none")]
    zones_runtime: Option<ZonesReceipt>,
    /// SPEC-077 — the same receipt for the camera's parking tuple (zones,
    /// `parking_lot_mode` and `parking_policy_v2`), from its own registry, so
    /// a policy-only save is told apart from the unchanged zones. Absent
    /// exactly when `zones_runtime` is.
    #[serde(skip_serializing_if = "Option::is_none")]
    parking_runtime: Option<ZonesReceipt>,
    /// SPEC-089 — the recording policy the camera's supervisor runs. Present
    /// whenever one runs it: legacy (an unsupported tracker included) names
    /// only its mode, generation, applied revision and clip, with no
    /// diagnostics. Absent only when no supervisor runs the camera, which a
    /// reader never takes as legacy.
    #[serde(skip_serializing_if = "Option::is_none")]
    recording_activity: Option<RecordingActivityView>,
    /// SPEC-093 — always present: its presence tells a reader this build
    /// honours `long_distance_mode`.
    long_distance: LongDistanceView,
    /// SPEC-252 — the camera's ALPR mode, whether the plate worker runs, and
    /// the projected decode load of its main stream. Information only.
    alpr: AlprStatsView,
}

/// SPEC-252 — a camera's ALPR mode and the worker's availability, with the
/// binding engine's percent projected for the camera decoding its main
/// stream. Information only: nothing is refused on it.
#[derive(Debug, serde::Serialize)]
struct AlprStatsView {
    /// `null` when the camera's saved row was not read: unknown never reads as off.
    mode: Option<nexus_config::AlprMode>,
    available: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    unavailable_reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    projected_binding_pct: Option<f32>,
    /// At or above `OVERSUBSCRIBED_PCT`; false when the projection is unknown.
    over_ceiling: bool,
}

fn alpr_stats_view(
    mode: Option<nexus_config::AlprMode>,
    available: Result<(), &'static str>,
    projected_binding_pct: Option<f32>,
) -> AlprStatsView {
    AlprStatsView {
        mode,
        available: available.is_ok(),
        unavailable_reason: available.err(),
        projected_binding_pct,
        over_ceiling: projected_binding_pct
            .is_some_and(|pct| pct >= crate::system_metrics::OVERSUBSCRIBED_PCT),
    }
}

/// SPEC-093 — a camera's long-distance detector as its stats report it. The
/// effective pair is the layer the router really runs the camera on; the
/// inherited pair is always the core's active model, even under an override.
/// With no readable camera config the effective values and `in_effect` are
/// `null` and `reason` says so; unknown never reads as off.
#[derive(serde::Serialize)]
struct LongDistanceView {
    effective_detector_input_width: Option<u32>,
    effective_model_kind: Option<String>,
    /// SPEC-227 — the size the camera runs: a saved size whose layer boot
    /// did not build runs only after the next engine restart.
    effective_detector_size: Option<nexus_config::DetectorSize>,
    inherited_detector_input_width: u32,
    inherited_model_kind: String,
    in_effect: Option<bool>,
    reason: Option<&'static str>,
}

/// SPEC-093 — `cam`'s [`LongDistanceView`]: the layer `router` runs it on and
/// the core's active model; `None` when its config was not read.
fn long_distance_view(
    core: &nexus_config::ModelConfig,
    router: &nexus_inference::InferenceRouter,
    cam: Option<&CameraConfig>,
) -> LongDistanceView {
    let Some(cam) = cam else {
        return LongDistanceView {
            effective_detector_input_width: None,
            effective_model_kind: None,
            effective_detector_size: None,
            inherited_detector_input_width: core.input_width,
            inherited_model_kind: core.kind.clone(),
            in_effect: None,
            reason: Some("Camera configuration could not be read."),
        };
    };
    let (kind, width, _) = router.main_model(cam);
    let tiling = cam.behavior.effective_tiling(width, &kind);
    LongDistanceView {
        effective_detector_input_width: Some(width),
        effective_model_kind: Some(kind),
        effective_detector_size: Some(router.main_size(cam)),
        inherited_detector_input_width: core.input_width,
        inherited_model_kind: core.kind.clone(),
        in_effect: Some(tiling.long_distance_in_effect),
        reason: tiling.long_distance_inactive_reason,
    }
}

/// SPEC-089 — the supervisor's runtime snapshot plus what only the recorder knows.
#[derive(serde::Serialize)]
struct RecordingActivityView {
    #[serde(flatten)]
    runtime: nexus_pipeline::recording_diagnostics::RecordingActivityRuntime,
    /// Bytes of legacy's open clip so far; `null` when none is open or the
    /// recorder cannot tell.
    active_clip_bytes: Option<u64>,
    /// The recorder's current motion-recording failure for this camera.
    recorder_error: Option<String>,
}

async fn recording_activity(
    s: &ApiState,
    id: CameraId,
    now: std::time::Instant,
) -> Option<RecordingActivityView> {
    let runtime = s.frame_stats.recording_activity().snapshot(id, now)?;
    let active_clip_bytes = match runtime.active_clip_id {
        Some(clip_id) => {
            s.recorder
                .inflight_size_bytes(nexus_pipeline::ClipHandle {
                    clip_id,
                    camera_id: id,
                })
                .await
        }
        None => None,
    };
    let recorder_error = s
        .recorder
        .recording_degradations()
        .into_iter()
        .find(|d| {
            d.camera_id == id && d.kind == nexus_pipeline::recording_health::RecordingKind::Motion
        })
        .map(|d| d.reason);
    Some(RecordingActivityView {
        runtime,
        active_clip_bytes,
        recorder_error,
    })
}

/// SPEC-088 — a camera's `zones_runtime`: its receipt, or `read_error` with
/// every other key but the schema version `null` when its saved zones could
/// not be read (the store failed, or this build cannot read its row). A
/// reader takes that for a failed read, neither applied nor an engine that
/// does not report zone application, and keeps reading.
#[derive(serde::Serialize)]
#[serde(untagged)]
enum ZonesReceipt {
    Read(nexus_pipeline::zone_application::ZonesRuntime),
    ReadError {
        schema_version: u32,
        desired_revision: (),
        applied_revision: (),
        generation: (),
        applied_generation: (),
        state: &'static str,
        applied_at: (),
        error_code: (),
    },
}

const ZONES_READ_ERROR: ZonesReceipt = ZonesReceipt::ReadError {
    schema_version: 1,
    desired_revision: (),
    applied_revision: (),
    generation: (),
    applied_generation: (),
    state: "read_error",
    applied_at: (),
    error_code: (),
};

/// A camera's (`zones_runtime`, `parking_runtime`, `long_distance`, ALPR
/// mode), all from one read of its saved row; the mode is `None` when the row
/// was not read.
type SavedRow = (
    ZonesReceipt,
    ZonesReceipt,
    LongDistanceView,
    Option<nexus_config::AlprMode>,
);

/// The [`SavedRow`] of a camera whose saved row could not be read.
fn saved_row_read_error(s: &ApiState) -> SavedRow {
    (
        ZONES_READ_ERROR,
        ZONES_READ_ERROR,
        long_distance_view(&s.current_inference_model, &s.inference_router, None),
        None,
    )
}

/// SPEC-088 — each saved camera's zone application status, its desired
/// revision hashed from the zones in the store now and its enabled flag read
/// with them, so a read straight after a save already reports the saved
/// zones, never the running ones as applied. SPEC-077 — beside it, the same
/// for its parking tuple, read from the same row. SPEC-093 — and its
/// long-distance detector, from the same row. `None` when the saved
/// cameras could not be read: then no camera's status is known, and each
/// reads [`saved_row_read_error`].
async fn saved_rows(
    s: &ApiState,
    now: std::time::Instant,
) -> Option<std::collections::HashMap<CameraId, SavedRow>> {
    let registry = s.frame_stats.zone_application();
    let parking = s.frame_stats.parking_application();
    // No save commits between this read and the requests it makes.
    let _reading = registry.saves().read().await;
    let (cameras, unreadable) = match s.store.list_readable_cameras().await {
        Ok(read) => read,
        Err(e) => {
            tracing::warn!(error = %e, "camera stats: saved zones unreadable; zone application reported as a read error");
            return None;
        }
    };
    let receipts = cameras.iter().map(|cam| {
        let desired = nexus_pipeline::zone_application::zone_revision(&cam.zones);
        let receipt = registry.snapshot(cam.id, &desired, cam.ingest.enabled, now);
        let desired = nexus_pipeline::zone_application::parking_revision(cam);
        let parking = parking.snapshot(cam.id, &desired, cam.ingest.enabled, now);
        (
            cam.id,
            (
                ZonesReceipt::Read(receipt),
                ZonesReceipt::Read(parking),
                long_distance_view(&s.current_inference_model, &s.inference_router, Some(cam)),
                Some(cam.behavior.alpr_mode),
            ),
        )
    });
    Some(
        receipts
            .chain(
                unreadable
                    .into_iter()
                    .map(|id| (id, saved_row_read_error(s))),
            )
            .collect(),
    )
}

/// 404 only when there is nothing to report: no frame since the supervisor
/// last (re)started, and no saved camera to report zone application for (a
/// failed read of the saved cameras cannot tell, so it reports that). A
/// restarting camera reads as no frame yet, with its zone status, rather than
/// as missing.
async fn get_camera_stats(
    State(s): State<ApiState>,
    Path(id): Path<CameraId>,
) -> Result<Json<CameraFrameStatsView>, ApiError> {
    let now = std::time::Instant::now();
    let zones = saved_rows(&s, now).await.map_or_else(
        || Some(saved_row_read_error(&s)),
        |mut rows| rows.remove(&id),
    );
    let snap = match (s.frame_stats.snapshot(id), &zones) {
        (Some(snap), _) => snap,
        (None, Some(_)) => nexus_pipeline::CameraFrameStats::default(),
        (None, None) => {
            return Err(ApiError(
                StatusCode::NOT_FOUND,
                "no stats for camera".into(),
            ))
        }
    };
    let activity = recording_activity(&s, id, now).await;
    Ok(Json(build_camera_stats_view(
        &s, id, &snap, now, zones, activity,
    )))
}

/// Shared by `GET /v1/cameras/:id/stats` and the batch
/// `GET /v1/cameras/stats` so the two endpoints can never disagree about
/// how a `decode_verdict` is derived.
fn build_camera_stats_view(
    s: &ApiState,
    id: CameraId,
    snap: &nexus_pipeline::CameraFrameStats,
    now: std::time::Instant,
    row: Option<SavedRow>,
    recording_activity: Option<RecordingActivityView>,
) -> CameraFrameStatsView {
    // No saved row: a camera with frames that is not saved.
    let (zones_runtime, parking_runtime, long_distance, alpr) = match row {
        Some((zones, parking, long_distance, alpr)) => {
            (Some(zones), Some(parking), long_distance, alpr)
        }
        None => (
            None,
            None,
            long_distance_view(&s.current_inference_model, &s.inference_router, None),
            None,
        ),
    };
    // Absent (camera has no RGB tap, or none of its frames have reached the
    // loop guard yet) reads as all-zero rather than 404 — the caller asked
    // for stats, and "no decode health recorded" is a zero, not an error.
    let decode = s.decode_health.snapshot(id).unwrap_or_default();
    let analysis = s.analysis_stream.snapshot(id);
    // Decode capacity is a per-core sample (one GPU, shared by every
    // camera on this box), not per-camera — read it fresh on every call
    // rather than caching, so a verdict never lags the box's real state.
    let capacity = crate::system_metrics::snapshot().decode_capacity.clone();
    let (verdict, summary) = crate::decode_verdict::compute_decode_verdict(
        capacity.as_ref(),
        &decode,
        analysis.as_ref(),
    );
    // SPEC-252 — the main stream is read on purpose, for plates.
    let analysis = analysis.map(|mut a| {
        if alpr.is_some_and(|m| !m.is_off()) && a.mode == "mainstream" {
            a.reason = Some("alpr".into());
        }
        a
    });
    let decode_ceiling_fps = capacity.as_ref().and_then(|c| {
        crate::decode_verdict::estimate_decode_ceiling_fps(
            c.binding_engine_pct,
            decode.decoder_output_fps,
        )
    });
    let cameras: Vec<nexus_pipeline::DecodeHealth> =
        s.decode_health.snapshot_all().into_values().collect();
    let alpr = alpr_stats_view(
        alpr,
        s.alpr_handle.available(),
        crate::decode_verdict::project_alpr_binding_pct(
            capacity.as_ref().map(|c| c.binding_engine_pct),
            &cameras,
            &decode,
        ),
    );
    CameraFrameStatsView {
        camera_id: id,
        last_frame_at: snap.last_frame_at,
        last_frame_age_ms: snap.last_frame_age_ms(now),
        fps_ema: snap.fps_ema,
        frames_emitted: snap.frames_emitted,
        frames_dropped: snap.frames_dropped,
        frames_backpressure_dropped: snap.frames_backpressure_dropped,
        unmoved_marked: snap.unmoved_marked,
        unmoved_marked_total: snap.unmoved_marked_total,
        analysed_fps: snap.analysed_fps,
        source_width: snap.source_width,
        source_height: snap.source_height,
        tile_invocations: snap.tile_invocations,
        tile_detections_added: snap.tile_detections_added,
        tile_discovery_detections_added: snap.tile_discovery_detections_added,
        tile_inference_ms_total: snap.tile_inference_ms_total,
        decoder_input_drops: decode.decoder_input_drops,
        decoder_output_frames: decode.decoder_output_frames,
        sampled_frames: decode.sampled_frames,
        duplicate_frames: decode.duplicate_frames,
        duplicate_per_mille: decode.duplicate_per_mille(),
        decoder_output_fps: decode.decoder_output_fps,
        sampled_fps: decode.sampled_fps,
        decoder_width: decode.decoder_width,
        decoder_height: decode.decoder_height,
        decode_verdict: verdict.as_str(),
        decode_summary: summary,
        decode_ceiling_fps,
        analysis_stream: analysis,
        zones_runtime,
        parking_runtime,
        recording_activity,
        long_distance,
        alpr,
    }
}

/// SPEC-069 Phase 1 (P2) — batch counterpart to `GET /v1/cameras/:id/stats`.
/// Returns every camera the single read answers for, in the same shape, so a
/// fleet-wide decode-capacity dashboard doesn't have to make one request per
/// camera.
async fn get_all_camera_stats(
    State(s): State<ApiState>,
) -> Result<Json<Vec<CameraFrameStatsView>>, ApiError> {
    let now = std::time::Instant::now();
    let mut zones = saved_rows(&s, now).await;
    let mut stats = s.frame_stats.snapshot_all();
    for id in zones.iter().flat_map(|zones| zones.keys()) {
        stats.entry(*id).or_default();
    }
    let mut views = Vec::with_capacity(stats.len());
    for (id, snap) in stats {
        let receipt = zones
            .as_mut()
            .map_or_else(|| Some(saved_row_read_error(&s)), |rows| rows.remove(&id));
        let activity = recording_activity(&s, id, now).await;
        views.push(build_camera_stats_view(
            &s, id, &snap, now, receipt, activity,
        ));
    }
    Ok(Json(views))
}

/// On-disk shape of `<state_dir>/static_objects/cam-<id>.json` —
/// mirrors `nexus_tracker::static_object::RegistryFile` without
/// pulling that crate (private struct) into the engine. The
/// `version` field is read-and-ignored for forward compatibility;
/// only `anchors` is surfaced on the wire.
#[derive(serde::Deserialize)]
struct StaticAnchorsFile {
    #[serde(default)]
    anchors: Vec<StaticAnchor>,
}

/// `GET /api/v1/cameras/:id/static-anchors` — returns the persisted
/// static-object map for the camera. Missing file, empty list, or
/// a parse error all collapse to `{ camera_id, anchors: [] }` (no
/// 404 / 500) so the UI overlay can poll without bothering the
/// operator about a registry that simply hasn't been written yet
/// (e.g. camera has `behavior.parking_lot_mode = false`, or the
/// supervisor hasn't promoted any vehicle to "static" yet).
async fn get_static_anchors(
    State(s): State<ApiState>,
    Path(id): Path<CameraId>,
) -> Result<Json<StaticAnchorsResponse>, ApiError> {
    // The file name comes from a stored camera's own id, never the request
    // path; an unknown id answers empty without touching the filesystem.
    // shortcut: full camera list walk (tens of rows), add a store get-by-id if hot.
    let (cameras, _unreadable) = s.store.list_readable_cameras().await?;
    let Some(known_id) = cameras.iter().find(|c| c.id == id).map(|c| c.id) else {
        return Ok(Json(StaticAnchorsResponse {
            camera_id: id,
            anchors: Vec::new(),
        }));
    };
    let path = s
        .state_dir
        .join("static_objects")
        .join(format!("cam-{known_id}.json"));
    let anchors = match std::fs::read(&path) {
        Ok(bytes) => match serde_json::from_slice::<StaticAnchorsFile>(&bytes) {
            Ok(doc) => doc.anchors,
            Err(e) => {
                tracing::warn!(
                    camera_id = id,
                    path = %path.display(),
                    "static-anchors registry parse failed (returning empty): {e}"
                );
                Vec::new()
            }
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => {
            tracing::warn!(
                camera_id = id,
                path = %path.display(),
                "static-anchors registry read failed (returning empty): {e}"
            );
            Vec::new()
        }
    };
    Ok(Json(StaticAnchorsResponse {
        camera_id: id,
        anchors,
    }))
}

/// `DELETE /api/v1/cameras/:id/static-anchors` — operator-initiated
/// wipe of the persisted + in-memory static-object map for one
/// camera. Bumps the per-camera entry in the shared
/// [`StaticAnchorClearRegistry`]; the camera's supervisor task
/// notices the delta on its next frame and calls
/// `StaticObjectFilter::clear`, which empties the in-memory anchor
/// vector + per-track state and removes
/// `<state_dir>/static_objects/cam-<id>.json` from disk.
///
/// Idempotent — calling it on a camera with no anchors (or on a
/// camera with `behavior.parking_lot_mode = false` where no
/// filter is even running) is a no-op that still returns
/// `204 No Content`. The actual disk file removal happens
/// asynchronously inside the supervisor; callers that immediately
/// re-`GET` may briefly see the pre-clear state on a quiet camera.
async fn delete_static_anchors(
    State(s): State<ApiState>,
    Path(id): Path<CameraId>,
    _operator: crate::auth::require_role::OperatorContext,
) -> Result<StatusCode, ApiError> {
    // Also remove the file here: the supervisor only clears it while a
    // parking filter runs. Same stored-id rule as `get_static_anchors`.
    // Unreadable rows are still stored cameras: their file must go too.
    let (cameras, unreadable) = s.store.list_readable_cameras().await?;
    let stored = cameras
        .iter()
        .map(|c| c.id)
        .chain(unreadable.iter().copied())
        .find(|k| *k == id);
    if let Some(known_id) = stored {
        remove_static_anchors_file(&s, known_id);
    }
    let seq = s.static_clear.request_clear(id);
    tracing::info!(
        camera_id = id,
        seq,
        "operator requested static-anchor clear",
    );
    Ok(StatusCode::NO_CONTENT)
}

/// Wire shape for `GET /api/v1/system/static-object-defaults`.
/// Engine-wide fallback values used by every camera that hasn't
/// set its own override. Restart-required \u2014 the snapshot is taken
/// at boot.
#[derive(serde::Serialize)]
struct StaticObjectDefaultsView {
    anchor_ttl_secs: u32,
}

async fn get_static_object_defaults(State(s): State<ApiState>) -> Json<StaticObjectDefaultsView> {
    Json(StaticObjectDefaultsView {
        anchor_ttl_secs: s.default_anchor_ttl_secs,
    })
}

/// JPEG-encode a camera's most recent **analysis (supervisor) frame** —
/// the low-bit-rate stream the pipeline already decodes and runs
/// detection over (`supervisor_frame_for()`, e.g. 960x540 RGB).
///
/// Shared by `GET /api/v1/cameras/:id/frames/latest` and by the ONVIF
/// snapshot route's fallback path
/// ([`crate::device_control::snapshot_get`]), which reaches for it when
/// the camera has no ONVIF endpoint configured or answers
/// `GetSnapshotUri` with `ter:ActionNotSupported` — a very common gap on
/// Profile-S-only devices. The frame is already in memory, so this costs
/// one JPEG encode and never touches the camera.
pub(crate) fn latest_frame_jpeg(
    cache: &LatestFrameCache,
    id: CameraId,
) -> Result<Vec<u8>, ApiError> {
    let entry = cache
        .get(id)
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "no frame for camera".into()))?;
    let frame = &entry.frame;

    // Convert NV12/I420 → RGB on demand for the snapshot. M0 supports RGB24.
    let rgb = frame.rgb24().map_err(|format| {
        ApiError(
            StatusCode::NOT_IMPLEMENTED,
            format!("snapshot for {format:?} not yet implemented"),
        )
    })?;

    nexus_pipeline::jpeg::encode_rgb24(&rgb, frame.width, frame.height, 80)
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e))
}

async fn get_latest_frame_jpeg(
    State(s): State<ApiState>,
    Path(id): Path<CameraId>,
) -> Result<Response, ApiError> {
    let out = latest_frame_jpeg(&s.cache, id)?;
    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "image/jpeg"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        out,
    )
        .into_response())
}

async fn stream_metadata(
    State(s): State<ApiState>,
    Query(q): Query<StreamMetadataQuery>,
) -> Result<Response, ApiError> {
    // M_PERF_CROWD F1 — default subscribers get the bandwidth-lite
    // topic (`FrameMetadataLite`, no per-object attributes map);
    // `?attributes=full` opts in to the heavy `FrameMetadata` topic
    // for the attributes panel.
    let full = matches!(q.attributes.as_deref(), Some("full"));
    if full {
        let mut sub = s
            .bus
            .subscribe::<FrameMetadata>(topic::FRAME_METADATA)
            .await
            .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let stream = async_stream::stream! {
            while let Some(item) = sub.next().await {
                match item {
                    Ok(meta) => {
                        if let Ok(ev) = Event::default().json_data(&meta) {
                            yield Ok::<_, Infallible>(ev);
                        }
                    }
                    Err(_) => break,
                }
            }
        };
        Ok(Sse::new(stream)
            .keep_alive(KeepAlive::default())
            .into_response())
    } else {
        let mut sub = s
            .bus
            .subscribe::<FrameMetadataLite>(topic::FRAME_METADATA_LITE)
            .await
            .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let stream = async_stream::stream! {
            while let Some(item) = sub.next().await {
                match item {
                    Ok(meta) => {
                        if let Ok(ev) = Event::default().json_data(&meta) {
                            yield Ok::<_, Infallible>(ev);
                        }
                    }
                    Err(_) => break,
                }
            }
        };
        Ok(Sse::new(stream)
            .keep_alive(KeepAlive::default())
            .into_response())
    }
}

async fn stream_events(
    State(s): State<ApiState>,
) -> Result<Sse<impl futures::Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let mut sub = s
        .bus
        .subscribe::<AlertEvent>(topic::ALERT_EVENT)
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let store = s.store.clone();
    let stream = async_stream::stream! {
        while let Some(item) = sub.next().await {
            match item {
                Ok(ev) => {
                    // The supervisor records the event (with its `alerted`
                    // classification) before publishing it, so the stored
                    // row is the source. No row or a failed read leaves the
                    // field out: unknown, never a guessed alert.
                    let alerted = store
                        .event_alerted(&ev.event_id.to_string())
                        .await
                        .ok()
                        .flatten();
                    if let Ok(e) = Event::default().json_data(StreamedEvent { event: ev, alerted }) {
                        yield Ok(e);
                    }
                }
                Err(_) => break,
            }
        }
    };
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

/// An SSE event: the `AlertEvent` plus its stored `alerted` classification,
/// when one could be read. Same flattened shape as [`EventListItem`].
#[derive(serde::Serialize)]
struct StreamedEvent {
    #[serde(flatten)]
    event: AlertEvent,
    #[serde(skip_serializing_if = "Option::is_none")]
    alerted: Option<bool>,
}

#[derive(serde::Serialize)]
struct BackendsResponse {
    mode: &'static str,
    slots: Vec<BackendStatus>,
}

async fn get_backends(State(s): State<ApiState>) -> Json<BackendsResponse> {
    match &s.pool {
        Some(p) => Json(BackendsResponse {
            mode: "pool",
            slots: p.snapshot(),
        }),
        None => Json(BackendsResponse {
            mode: "in_process",
            slots: vec![],
        }),
    }
}

// ---------------------------------------------------------------------------
// M-Admin Phase 5 — detector prompt catalog (read-only).
// ---------------------------------------------------------------------------

/// `GET /api/v1/models/prompts` — surface the prompt vocabulary the
/// engine's currently-loaded detector kinds will actually emit. The
/// UI uses this so the camera + rules forms render a kind-appropriate
/// chip strip (closed-vocab COCO) or free-text + suggestions box
/// (open-vocab yolo_world). See `models_catalog.rs` for how the
/// catalog is built.
async fn get_model_prompts(
    State(s): State<ApiState>,
) -> Json<crate::models_catalog::ModelPromptsCatalog> {
    Json((*s.model_prompts).clone())
}

// ---------------------------------------------------------------------------
// M2.1 Stage A — storage / motion / clips endpoints
// ---------------------------------------------------------------------------

/// Spec'd response shape for `GET /api/v1/storage/local` per
/// `docs/M2_STORAGE.md`. The UI's Storage tab renders the global gauge
/// + per-camera occupancy strip directly off this body.
#[derive(serde::Serialize)]
struct StorageLocalResponse {
    /// The running recorder's `kind()`: `gstreamer`, or `stub`, which
    /// writes a 0-byte placeholder for every clip.
    recorder_kind: &'static str,
    /// True iff the watermark sampler has the recorder paused. UI
    /// uses this to render the "evicting / no new clips" banner.
    /// Aliases `watermark_state == "panic"`; kept for backwards
    /// compatibility with early Stage A consumers.
    panic: bool,
    clips_dir: PathBuf,

    // --- filesystem ---
    /// Total bytes on `clips_dir`'s mount, per `statvfs`. None on
    /// platforms without `statvfs` (currently: windows in Stage A).
    fs_total_bytes: Option<u64>,
    /// Bytes in use on `clips_dir`'s mount (`total - free`).
    fs_used_bytes: Option<u64>,
    /// User-available free bytes on `clips_dir`'s mount
    /// (`bavail * frsize`, NOT raw `bfree` — matches what the
    /// watermark sampler observes).
    fs_free_bytes: Option<u64>,
    /// Free-pct under clips_dir, 0..=100.
    free_pct: Option<f32>,
    /// Read-only database/WAL and database-filesystem snapshot.
    database: Option<crate::database_storage::DatabaseStorage>,

    // --- watermark FSM snapshot ---
    /// Current watermark level: `"ok" | "low" | "panic"`. Derived
    /// from `recorder.is_panic()` + the latest `free_pct` against
    /// the configured thresholds. May briefly disagree with the
    /// FSM during a sample-interval window because the FSM has
    /// hysteresis and this snapshot does not — UI badges should
    /// poll once per second and treat the value as advisory.
    watermark_state: &'static str,
    watermark_low_pct: u8,
    watermark_panic_pct: u8,

    // --- per-camera occupancy strip ---
    /// One entry per camera that currently owns at least one clip.
    /// Cameras with zero clips are omitted; the UI may render them
    /// as zero-rows on its own. Sorted by `camera_id`.
    per_camera: Vec<nexus_store::PerCameraClipStats>,
}

async fn get_storage_local(
    State(s): State<ApiState>,
) -> Result<Json<StorageLocalResponse>, ApiError> {
    let stats = compute_fs_stats(&s.clips_dir).await;
    let panic = s.recorder.is_panic();
    let watermark_state = derive_watermark_state(
        panic,
        stats.free_pct,
        s.low_watermark_pct,
        s.panic_watermark_pct,
    );
    let per_camera = s.store.per_camera_clip_stats().await?;
    let database = crate::database_storage::sample(&s.store, &s.clips_dir).await;
    Ok(Json(StorageLocalResponse {
        recorder_kind: s.recorder.kind(),
        panic,
        clips_dir: s.clips_dir.clone(),
        fs_total_bytes: stats.total_bytes,
        fs_used_bytes: stats.used_bytes,
        fs_free_bytes: stats.free_bytes,
        free_pct: stats.free_pct,
        database,
        watermark_state,
        watermark_low_pct: s.low_watermark_pct,
        watermark_panic_pct: s.panic_watermark_pct,
        per_camera,
    }))
}

/// Filesystem stats snapshot consumed by `get_storage_local`.
/// All fields are `None` on platforms without `statvfs`.
#[derive(Default)]
struct FsStats {
    total_bytes: Option<u64>,
    used_bytes: Option<u64>,
    free_bytes: Option<u64>,
    free_pct: Option<f32>,
}

#[cfg(unix)]
async fn compute_fs_stats(path: &std::path::Path) -> FsStats {
    let path = path.to_path_buf();
    let r = tokio::task::spawn_blocking(move || nix::sys::statvfs::statvfs(path.as_path())).await;
    match r {
        Ok(Ok(stat)) => {
            // `fragment_size` is already `u64` on every platform we
            // support; `blocks`/`blocks_available` may be either
            // `u32` (older glibc) or `u64` (macOS/musl), so the
            // explicit casts are still needed there. The allow
            // suppresses the macOS-only lint without removing
            // portability on Linux.
            let frag = stat.fragment_size();
            #[allow(clippy::unnecessary_cast)]
            let blocks = stat.blocks() as u64;
            #[allow(clippy::unnecessary_cast)]
            let avail = stat.blocks_available() as u64;
            let total_bytes = blocks.saturating_mul(frag);
            let free_bytes = avail.saturating_mul(frag);
            let used_bytes = total_bytes.saturating_sub(free_bytes);
            let free_pct = if blocks == 0 {
                Some(0.0)
            } else {
                Some(((avail as f64 / blocks as f64) * 100.0) as f32)
            };
            FsStats {
                total_bytes: Some(total_bytes),
                used_bytes: Some(used_bytes),
                free_bytes: Some(free_bytes),
                free_pct,
            }
        }
        _ => FsStats::default(),
    }
}

#[cfg(not(unix))]
async fn compute_fs_stats(_path: &std::path::Path) -> FsStats {
    FsStats::default()
}

/// Derive a watermark-state label from the recorder panic flag + a
/// fresh `free_pct` reading. Mirrors the order
/// [`nexus_engine::storage_safety::WatermarkController`] uses, minus
/// the hysteresis (which only the FSM owns).
fn derive_watermark_state(
    panic: bool,
    free_pct: Option<f32>,
    low_pct: u8,
    panic_pct: u8,
) -> &'static str {
    if panic {
        return "panic";
    }
    match free_pct {
        Some(pct) if pct <= panic_pct as f32 => "panic",
        Some(pct) if pct <= low_pct as f32 => "low",
        Some(_) => "ok",
        None => "unknown",
    }
}

#[derive(serde::Deserialize)]
struct MotionQuery {
    /// RFC3339, inclusive lower bound. Defaults to now-1h.
    from: Option<String>,
    /// RFC3339, inclusive upper bound. Defaults to now.
    to: Option<String>,
    /// Cap the result page. Defaults to 1000, max 5000.
    limit: Option<i64>,
}

async fn list_motion_for_camera(
    State(s): State<ApiState>,
    Path(camera_id): Path<CameraId>,
    Query(q): Query<MotionQuery>,
) -> Result<Json<Vec<nexus_store::MotionEventRow>>, ApiError> {
    let now = chrono::Utc::now();
    let from = match q.from.as_deref() {
        Some(s) => chrono::DateTime::parse_from_rfc3339(s)
            .map_err(|e| ApiError(StatusCode::BAD_REQUEST, format!("from: {e}")))?
            .with_timezone(&chrono::Utc),
        None => now - chrono::Duration::hours(1),
    };
    let to = match q.to.as_deref() {
        Some(s) => chrono::DateTime::parse_from_rfc3339(s)
            .map_err(|e| ApiError(StatusCode::BAD_REQUEST, format!("to: {e}")))?
            .with_timezone(&chrono::Utc),
        None => now,
    };
    if to < from {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "`to` must be >= `from`".into(),
        ));
    }
    let limit = q.limit.unwrap_or(1000).clamp(1, 5000);
    let rows = s
        .store
        .list_motion_events_for_camera(camera_id, from, to, limit)
        .await?;
    Ok(Json(rows))
}

#[derive(serde::Deserialize)]
struct MotionHistogramQuery {
    /// RFC3339, inclusive lower bound. Defaults to now-24h.
    from: Option<String>,
    /// RFC3339, inclusive upper bound. Defaults to now.
    to: Option<String>,
    /// Bucket width in seconds. Defaults to 3600 (one hour).
    /// Clamped to [60, 86400] so the UI can't blow up sqlite with
    /// per-second buckets over a multi-day window.
    bucket_seconds: Option<i64>,
}

async fn list_motion_histogram_for_camera(
    State(s): State<ApiState>,
    Path(camera_id): Path<CameraId>,
    Query(q): Query<MotionHistogramQuery>,
) -> Result<Json<Vec<nexus_store::MotionHistogramBucket>>, ApiError> {
    let now = chrono::Utc::now();
    let from = match q.from.as_deref() {
        Some(s) => chrono::DateTime::parse_from_rfc3339(s)
            .map_err(|e| ApiError(StatusCode::BAD_REQUEST, format!("from: {e}")))?
            .with_timezone(&chrono::Utc),
        None => now - chrono::Duration::hours(24),
    };
    let to = match q.to.as_deref() {
        Some(s) => chrono::DateTime::parse_from_rfc3339(s)
            .map_err(|e| ApiError(StatusCode::BAD_REQUEST, format!("to: {e}")))?
            .with_timezone(&chrono::Utc),
        None => now,
    };
    if to < from {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "`to` must be >= `from`".into(),
        ));
    }
    let bucket_seconds = q.bucket_seconds.unwrap_or(3600).clamp(60, 86_400);
    let buckets = s
        .store
        .list_motion_histogram_for_camera(camera_id, from, to, bucket_seconds)
        .await?;
    Ok(Json(buckets))
}

// ---------------------------------------------------------------------------
// M2.2 — combined storage view + admin mutations
// ---------------------------------------------------------------------------

/// Response shape for `GET /api/v1/storage`. Always includes a
/// `hot` section (re-using the M2.1 [`StorageLocalResponse`] body
/// verbatim so the UI can keep its existing watermark / per-camera
/// rendering paths). The `cold` section is `null` when no cold
/// backend is configured (`storage_cold_replica.backend_handle IS
/// NULL`); when set, it carries the active handle, throttle, and
/// the full [`nexus_store::ColdReplicaStats`] counter set.
///
/// `cold_only_count` is also surfaced at top-level so the UI's
/// storage tab can render the "N clips cold-only" subtitle even
/// when cold replication is currently disabled (the count reflects
/// previously-replicated clips that have since been soft-evicted).
#[derive(serde::Serialize)]
struct StorageResponse {
    hot: StorageLocalResponse,
    cold: Option<ColdStatus>,
    backends: Vec<StorageBackendOut>,
    /// Clips with `hot_path IS NULL AND cold_handle IS NOT NULL`.
    /// First-request playback for these incurs a cold round-trip
    /// and triggers the M2.2 Phase 4 background rehydrate. Always
    /// present (independent of whether cold replication is
    /// currently configured).
    cold_only_count: i64,
    /// M2.2 Phase 3 — USB hot-plug visibility. Surfaces the live
    /// `usb_watch::UsbRegistry` snapshot + the configured
    /// `preferred_usb_label` so the UI can show the operator
    /// which USB volumes are attached and whether the recorder
    /// will route new clips to one of them.
    usb: UsbSection,
    /// SPEC-090 — versioned recording generation / upload-queue /
    /// delivery snapshot (`schema_version` 1). `null` when it could not
    /// be read, never zero-filled. Payload bytes, not network usage.
    recording_delivery: Option<nexus_store::RecordingDeliverySnapshot>,
}

#[derive(serde::Serialize)]
struct UsbSection {
    /// Currently-attached `NEXUS_*`-labeled volumes the watcher
    /// has seen under `<clips_dir>/usb/` (Linux production layout
    /// shipped via the udev rule, or `/Volumes` symlinked into
    /// `<clips_dir>/usb` on macOS dev). Sorted by label.
    attached: Vec<UsbVolumeOut>,
    /// `cfg.runtime.clips.preferred_usb_label` echoed back. When
    /// non-null AND the matching label appears in `attached`, the
    /// recorder routes new clips under that volume's mount path
    /// and stamps `motion_clips.hot_handle = "usb-<label>"`.
    /// Editing requires `nexus.toml` + a restart in this build —
    /// runtime mutation is a follow-up.
    preferred_label: Option<String>,
    /// Convenience: `true` iff `preferred_label` is set AND the
    /// matching volume is currently attached. The UI uses this
    /// to color the preferred row green vs. amber ("configured
    /// but not currently mounted").
    preferred_active: bool,
}

#[derive(serde::Serialize)]
struct UsbVolumeOut {
    label: String,
    /// Mount path **relative to `clips_dir`** (e.g.
    /// `"usb/NEXUS_VAULT"`). Joining with `clips_dir` gives the
    /// absolute mount root the recorder writes under.
    mount_relpath: std::path::PathBuf,
}

#[derive(serde::Serialize)]
struct ColdStatus {
    /// Handle of the active cold backend (matches a row in
    /// `storage_backends`).
    handle: String,
    /// Backend kind (`"lan"`, etc.). Convenience field — same as
    /// `backends[].kind` for the same handle, surfaced here so the
    /// UI doesn't need a join.
    kind: String,
    throttle_bps: i64,
    /// Last time the cold-replica policy row was updated.
    updated_at: chrono::DateTime<chrono::Utc>,
    /// Count of clips with `cold_handle IS NULL AND sha256 IS NOT
    /// NULL`. The replicator drains this on every tick; a
    /// persistent non-zero number with the backend `Ok` is the
    /// signal to widen `BATCH_SIZE` or check throttle config.
    pending_count: i64,
    /// Count of clips with `cold_handle IS NOT NULL`. Includes
    /// both still-hot replicated clips and soft-evicted (cold-only)
    /// clips. Strictly monotonic for a given backend.
    replicated_count: i64,
    /// Count of clips that are cold-only (soft-evicted). First
    /// request rehydrates from cold via the Phase 4 cache job.
    /// Mirrors the top-level [`StorageResponse::cold_only_count`]
    /// for clients that read only the cold section.
    cold_only_count: i64,
    /// Lifetime bytes uploaded to cold across all clips that
    /// currently carry a cold pointer. Cumulative — the replicator
    /// never deletes from cold so this only grows.
    lifetime_uploaded_bytes: i64,
    /// Backend health pill. Probed inline by the handler so the UI
    /// has fresh truth rather than a cached value; kept fast (no
    /// I/O beyond the backend's own `health()`).
    health: ColdHealthOut,
    /// SPEC-204 — which closed motion clips the replicator uploads.
    upload_selection: nexus_store::UploadSelection,
    /// Last `rule_matches -> all` switch; held clips older than it stay.
    upload_all_since: Option<chrono::DateTime<chrono::Utc>>,
    /// Clips the selection holds on this core (local media only).
    held_count: i64,
    held_bytes: i64,
}

#[derive(serde::Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum ColdHealthOut {
    Ok,
    ReadOnly {
        reason: String,
    },
    Unreachable {
        reason: String,
    },
    /// The configured backend handle is not in the runtime registry
    /// (e.g. it failed to construct at boot from its `config_json`).
    /// Distinct from `Unreachable` because the fix is operator
    /// re-config, not waiting for a transient outage to recover.
    NotRegistered,
}

#[derive(serde::Serialize)]
struct StorageBackendOut {
    handle: String,
    kind: String,
    /// Opaque per-kind config (e.g. `{"root":"/mnt/lan-archive"}`
    /// for `lan`). Parsed as JSON for easier client consumption.
    /// Validated at write time, so an invalid blob here means an
    /// out-of-band edit happened.
    config: serde_json::Value,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: chrono::DateTime<chrono::Utc>,
}

async fn get_storage(State(s): State<ApiState>) -> Result<Json<StorageResponse>, ApiError> {
    // Reuse the M2.1 hot-section computation verbatim so the two
    // endpoints stay in sync.
    let stats = compute_fs_stats(&s.clips_dir).await;
    let panic = s.recorder.is_panic();
    let watermark_state = derive_watermark_state(
        panic,
        stats.free_pct,
        s.low_watermark_pct,
        s.panic_watermark_pct,
    );
    let per_camera = s.store.per_camera_clip_stats().await?;
    let database = crate::database_storage::sample(&s.store, &s.clips_dir).await;
    let hot = StorageLocalResponse {
        recorder_kind: s.recorder.kind(),
        panic,
        clips_dir: s.clips_dir.clone(),
        fs_total_bytes: stats.total_bytes,
        fs_used_bytes: stats.used_bytes,
        fs_free_bytes: stats.free_bytes,
        free_pct: stats.free_pct,
        database,
        watermark_state,
        watermark_low_pct: s.low_watermark_pct,
        watermark_panic_pct: s.panic_watermark_pct,
        per_camera,
    };

    // The floor decides the before-enrollment partition, so an unreadable
    // enrollment yields no recording_delivery snapshot rather than a
    // misclassified one. SPEC-249: the held figures take the same floor.
    let enrollment = s.store.get_cloud_enrollment().await.inspect_err(|e| {
        tracing::warn!(error = %e, "storage: get_cloud_enrollment failed; no recording_delivery");
    });
    let floor = enrollment
        .as_ref()
        .ok()
        .and_then(|e| crate::cold_replicator::upload_floor(e.as_ref()));
    let policy = s.store.read_cold_replica().await?;
    let stats = s.store.cold_replica_stats(floor).await?;
    let cold = match policy.backend_handle.as_deref() {
        None => None,
        Some(handle) => {
            let (kind, health) = match s.registry.get(handle) {
                Some(b) => {
                    // M2.2 closeout — bound the worst-case page-load
                    // blocking time on a hung backend. reqwest's
                    // default connect timeout is ~30s; we don't want
                    // the Storage tab to hang on a flaky LAN mount
                    // or a stalled OAuth refresh against Drive /
                    // OneDrive. 2s is well above any healthy probe
                    // latency (LAN stat ~ µs, cloud /about ~ 50-300
                    // ms) and below a human's patience threshold.
                    // On timeout we surface Unreachable; the
                    // replicator will continue probing on its own
                    // tick and the next page load will reflect
                    // the recovered state.
                    let probe =
                        tokio::time::timeout(std::time::Duration::from_secs(2), b.health()).await;
                    let h = match probe {
                        Ok(nexus_storage::HealthStatus::Ok) => ColdHealthOut::Ok,
                        Ok(nexus_storage::HealthStatus::ReadOnly { reason }) => {
                            ColdHealthOut::ReadOnly { reason }
                        }
                        Ok(nexus_storage::HealthStatus::Unreachable { reason }) => {
                            ColdHealthOut::Unreachable { reason }
                        }
                        Err(_elapsed) => ColdHealthOut::Unreachable {
                            reason: "health probe timed out (>2s)".into(),
                        },
                    };
                    (b.kind().to_string(), h)
                }
                None => ("unknown".to_string(), ColdHealthOut::NotRegistered),
            };
            Some(ColdStatus {
                handle: handle.to_string(),
                kind,
                throttle_bps: policy.throttle_bps,
                updated_at: policy.updated_at,
                pending_count: stats.pending_count,
                replicated_count: stats.replicated_count,
                cold_only_count: stats.cold_only_count,
                lifetime_uploaded_bytes: stats.lifetime_uploaded_bytes,
                health,
                upload_selection: policy.upload_selection,
                upload_all_since: policy.upload_all_since,
                held_count: stats.held_count,
                held_bytes: stats.held_bytes,
            })
        }
    };

    let backends_rows = s.store.list_storage_backends().await?;
    let backends = backends_rows
        .into_iter()
        .map(|r| StorageBackendOut {
            handle: r.handle,
            kind: r.kind,
            config: serde_json::from_str(&r.config_json).unwrap_or(serde_json::Value::Null),
            created_at: r.created_at,
            updated_at: r.updated_at,
        })
        .collect();

    let attached: Vec<UsbVolumeOut> = s
        .usb_registry
        .list()
        .into_iter()
        .map(|v| UsbVolumeOut {
            label: v.label,
            mount_relpath: v.mount_relpath,
        })
        .collect();
    let preferred_label = s.preferred_usb_label.get();
    let preferred_active = preferred_label
        .as_deref()
        .map(|l| attached.iter().any(|v| v.label == l))
        .unwrap_or(false);
    let usb = UsbSection {
        attached,
        preferred_label,
        preferred_active,
    };

    let recording_delivery = match enrollment {
        Ok(_) => s
            .store
            .recording_delivery_stats(chrono::Utc::now, floor)
            .await
            .inspect_err(|e| tracing::warn!(error = %e, "storage: recording_delivery_stats failed"))
            .ok(),
        Err(_) => None,
    };

    Ok(Json(StorageResponse {
        hot,
        cold,
        backends,
        cold_only_count: stats.cold_only_count,
        usb,
        recording_delivery,
    }))
}

// --- Admin mutations ----------------------------------------------------

/// `PUT /api/v1/admin/storage/cold` — switch the active cold
/// backend (or disable cold replication by passing `handle: null`).
#[derive(serde::Deserialize)]
struct PutColdReq {
    /// Backend handle to point cold replication at, or `null` to
    /// disable. The handle MUST exist in `storage_backends` (the
    /// FK on `storage_cold_replica.backend_handle` is `ON DELETE
    /// RESTRICT` — a 4xx surfaces if it doesn't).
    handle: Option<String>,
    /// Per-second throttle for the replicator's token bucket. `0`
    /// disables throttling. Defaults to the current value if
    /// omitted.
    throttle_bps: Option<i64>,
    /// SPEC-204 — `"all"` or `"rule_matches"`; omitted keeps the stored
    /// value. `rule_matches` needs the cloud backend; a request that
    /// leaves any other backend (or none) stores `all`.
    upload_selection: Option<String>,
}

async fn put_storage_cold(
    State(s): State<ApiState>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    crate::auth::require_role::AdminContext(session): crate::auth::require_role::AdminContext,
    Json(req): Json<PutColdReq>,
) -> Result<Json<serde_json::Value>, ApiError> {
    use nexus_store::UploadSelection;
    let bad = |m: String| ApiError(StatusCode::BAD_REQUEST, m);
    let requested = req
        .upload_selection
        .as_deref()
        .map(str::parse::<UploadSelection>)
        .transpose()
        .map_err(|e| bad(e.to_string()))?;
    // Read from the store, not the runtime registry, so this holds with the
    // tunnel down. Only the cloud tunnel writes `azure_blob` rows.
    let cloud = match req.handle.as_deref() {
        Some(h) => s
            .store
            .list_storage_backends()
            .await?
            .iter()
            .any(|b| b.handle == h && b.kind == crate::cold_replicator::CLOUD_KIND),
        None => false,
    };
    let selection = match (cloud, requested) {
        (true, requested) => requested,
        (false, Some(UploadSelection::RuleMatches)) => {
            return Err(bad(
                "upload_selection rule_matches needs the cloud backend".into()
            ))
        }
        (false, _) => Some(UploadSelection::All),
    };
    let mut before_str = None;
    // M6 Phase 4 Step 4.1 (tx-merge) — the cold-replica UPDATE
    // and its audit row commit together. Mapping FK errors to
    // 400 has to happen inside the async block so the error
    // surfaces from the same `?` chain. SPEC-204 — `begin_tx` takes
    // the write lock first, so the row read here is the row replaced.
    let tx_res: Result<serde_json::Value, ApiError> = async {
        let mut tx = s.store.begin_tx().await.map_err(ApiError::from)?;
        let current = s
            .store
            .read_cold_replica_tx(&mut tx)
            .await
            .map_err(ApiError::from)?;
        // Default throttle: keep whatever's already set so the caller
        // can switch handles without re-specifying bandwidth.
        let throttle = req.throttle_bps.unwrap_or(current.throttle_bps);
        let after_json = serde_json::json!({
            "handle": req.handle,
            "throttle_bps": throttle,
            "upload_selection": selection.unwrap_or(current.upload_selection),
        });
        let after_str = serde_json::to_string(&after_json).ok();
        before_str = serde_json::to_string(&serde_json::json!({
            "handle": current.backend_handle,
            "throttle_bps": current.throttle_bps,
            "upload_selection": current.upload_selection,
        }))
        .ok();
        s.store
            .write_cold_replica_tx(
                &mut tx,
                req.handle.as_deref(),
                throttle,
                selection,
                chrono::Utc::now(),
            )
            .await
            .map_err(|e| match e {
                nexus_store::StoreError::Sqlx(ref se) if se.to_string().contains("FOREIGN KEY") => {
                    ApiError(
                        StatusCode::BAD_REQUEST,
                        format!("cold backend handle does not exist: {e}"),
                    )
                }
                other => other.into(),
            })?;
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            Some(&session),
            &headers,
            peer.ip(),
            "storage.cold.put",
            "admin/storage/cold",
            Some("singleton"),
            before_str.as_deref(),
            after_str.as_deref(),
        )
        .await
        .map_err(ApiError::from)?;
        nexus_store::Store::commit_tx(tx)
            .await
            .map_err(ApiError::from)?;
        Ok(after_json)
    }
    .await;
    let after_json = match tx_res {
        Ok(v) => v,
        Err(e) => {
            crate::auth::admin_audit::audit_admin_action(
                &s.store,
                Some(&session),
                &headers,
                peer.ip(),
                "storage.cold.put",
                "admin/storage/cold",
                Some("singleton"),
                nexus_store::audit::AuditOutcome::Failure,
                before_str.as_deref(),
                None,
            )
            .await;
            return Err(e);
        }
    };
    let _ = s
        .bus
        .publish(
            topic::STORAGE_BACKENDS_CHANGED,
            &serde_json::json!({ "reason": "cold_replica_updated" }),
        )
        .await;
    Ok(Json(after_json))
}

/// `PUT /api/v1/admin/storage/backends/:handle` — register or
/// update a backend. Body shape:
/// ```json
/// { "kind": "lan", "config": { "root": "/mnt/lan-archive" } }
/// ```
/// On success the backend is built via
/// [`nexus_storage::build_backend`] and inserted into the runtime
/// [`Registry`], so the cold replicator picks it up on the next
/// tick without an engine restart.
#[derive(serde::Deserialize)]
struct PutBackendReq {
    kind: String,
    config: serde_json::Value,
}

async fn put_storage_backend(
    State(s): State<ApiState>,
    Path(handle): Path<String>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    crate::auth::require_role::AdminContext(session): crate::auth::require_role::AdminContext,
    Json(req): Json<PutBackendReq>,
) -> Result<Json<StorageBackendOut>, ApiError> {
    // Validate the URL-path handle BEFORE touching the DB. Same
    // shape `start_oauth` enforces on its body field: lowercase
    // ASCII alnum + [_-], must not be empty, must not collide with
    // the engine-owned `'local'` row. Without this an operator
    // could PUT `/v1/admin/storage/backends/local` and silently
    // rewrite the implicit local backend's config_json, or PUT a
    // handle containing `../` and create a row whose handle would
    // confuse downstream string-matching (eviction sweeper, audit
    // log). DB-level CHECK constraints don't exist on this column
    // because the M2.1 migration predates the regex.
    if !is_valid_handle(&handle) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!(
                "handle '{handle}' must match ^[a-z0-9][a-z0-9_-]*$ and not be a reserved handle ('local' or 'cloud')"
            ),
        ));
    }
    // For cloud kinds, the API accepts either:
    //   1. `refresh_token: "<cleartext>"` (synthesised by the
    //      engine's own OAuth callback handler, or supplied by an
    //      external admin tool) — we encrypt before persist.
    //   2. `refresh_token: { ciphertext, nonce, ... }` — already-
    //      encrypted from a prior round-trip (e.g. re-PUT of an
    //      unchanged config) — we leave it alone.
    //
    // Cleartext is never persisted: encryption happens BEFORE
    // `upsert_storage_backend` so a `SELECT config_json` from disk
    // can never expose a refresh token even if the encryption step
    // panics mid-way (the panic surfaces as a 500, not a half-write).
    let mut config = req.config.clone();
    if matches!(req.kind.as_str(), "gdrive" | "onedrive") {
        encrypt_cloud_refresh_token_in_place(&s, &mut config)?;
    }
    let config_json = config.to_string();

    // Build first so we never insert a row we can't actually
    // construct an impl for. This catches missing config keys
    // (e.g. `lan` without `root`, or a cloud config whose
    // already-encrypted token won't decrypt with the current
    // admin secret) at the API boundary.
    let _probe = build_any_backend(
        &handle,
        &req.kind,
        &config_json,
        s.admin_auth.admin_secret(),
    )
    .map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid backend config: {e}"),
        )
    })?;
    let audited_config = redacted_config_for_audit(&config);
    let after_str =
        serde_json::to_string(&serde_json::json!({ "kind": req.kind, "config": audited_config }))
            .ok();
    // M6 Phase 4 Step 4.1 (tx-merge) — upsert + audit commit
    // together. `rebuild_registry` stays outside the tx because
    // it only updates in-memory state; if it fails after commit
    // the reconciler picks it up on next tick.
    let tx_res: Result<(), nexus_store::StoreError> = async {
        let mut tx = s.store.begin_tx().await?;
        s.store
            .upsert_storage_backend_tx(&mut tx, &handle, &req.kind, &config_json)
            .await?;
        // Audit log: redact the encrypted refresh token blob even
        // though it's only ciphertext — it's still operator
        // credential material and ops logs should not carry it.
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            Some(&session),
            &headers,
            peer.ip(),
            "storage.backend.put",
            "admin/storage/backend",
            Some(handle.as_str()),
            None,
            after_str.as_deref(),
        )
        .await?;
        nexus_store::Store::commit_tx(tx).await?;
        Ok(())
    }
    .await;
    if let Err(e) = tx_res {
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            Some(&session),
            &headers,
            peer.ip(),
            "storage.backend.put",
            "admin/storage/backend",
            Some(handle.as_str()),
            nexus_store::audit::AuditOutcome::Failure,
            None,
            None,
        )
        .await;
        return Err(e.into());
    }
    rebuild_registry(&s).await?;
    let _ = s
        .bus
        .publish(
            topic::STORAGE_BACKENDS_CHANGED,
            &serde_json::json!({ "reason": "backend_upserted", "handle": handle }),
        )
        .await;
    let row = s
        .store
        .list_storage_backends()
        .await?
        .into_iter()
        .find(|r| r.handle == handle)
        .ok_or_else(|| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "upsert succeeded but row not found".to_string(),
            )
        })?;
    Ok(Json(StorageBackendOut {
        handle: row.handle,
        kind: row.kind,
        config: serde_json::from_str(&row.config_json).unwrap_or(serde_json::Value::Null),
        created_at: row.created_at,
        updated_at: row.updated_at,
    }))
}

async fn delete_storage_backend(
    State(s): State<ApiState>,
    Path(handle): Path<String>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    crate::auth::require_role::AdminContext(session): crate::auth::require_role::AdminContext,
) -> Result<StatusCode, ApiError> {
    // SPEC-249 — the cloud tunnel owns this row.
    if handle == crate::cold_replicator::CLOUD_HANDLE {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("backend '{handle}' is reserved for the cloud tunnel and cannot be deleted"),
        ));
    }
    // M6 Phase 4 Step 4.1 (tx-merge) — the DELETE and its audit
    // commit together. The pre-checks (local-handle reject,
    // active-cold replica, in-use motion_clips) run inside the
    // tx so a concurrent change can't slip past us between
    // check and delete. `rebuild_registry` stays outside the
    // tx — see put_storage_backend.
    let tx_res: Result<(), ApiError> = async {
        let mut tx = s.store.begin_tx().await.map_err(ApiError::from)?;
        s.store
            .delete_storage_backend_tx(&mut tx, &handle)
            .await
            .map_err(|e| match e {
                nexus_store::DeleteBackendError::InUse(h) => ApiError(
                    StatusCode::CONFLICT,
                    format!(
                        "backend '{h}' is referenced by motion_clips; clear cold pointers first"
                    ),
                ),
                nexus_store::DeleteBackendError::ActiveCold(h) => ApiError(
                    StatusCode::CONFLICT,
                    format!(
                        "backend '{h}' is the active cold replica; PUT /admin/storage/cold {{handle:null}} first"
                    ),
                ),
                nexus_store::DeleteBackendError::Local(h) => ApiError(
                    StatusCode::BAD_REQUEST,
                    format!("backend '{h}' is the implicit local backend and cannot be deleted"),
                ),
                nexus_store::DeleteBackendError::Store(e) => e.into(),
            })?;
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            Some(&session),
            &headers,
            peer.ip(),
            "storage.backend.delete",
            "admin/storage/backend",
            Some(handle.as_str()),
            None,
            None,
        )
        .await
        .map_err(ApiError::from)?;
        nexus_store::Store::commit_tx(tx)
            .await
            .map_err(ApiError::from)?;
        Ok(())
    }
    .await;
    if let Err(e) = tx_res {
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            Some(&session),
            &headers,
            peer.ip(),
            "storage.backend.delete",
            "admin/storage/backend",
            Some(handle.as_str()),
            nexus_store::audit::AuditOutcome::Failure,
            None,
            None,
        )
        .await;
        return Err(e);
    }
    rebuild_registry(&s).await?;
    let _ = s
        .bus
        .publish(
            topic::STORAGE_BACKENDS_CHANGED,
            &serde_json::json!({ "reason": "backend_deleted", "handle": handle }),
        )
        .await;
    Ok(StatusCode::NO_CONTENT)
}

/// Rehydrate the runtime [`Registry`] from the `storage_backends`
/// table. Called after every admin write so the cold replicator's
/// next tick sees the new state without an engine restart.
async fn rebuild_registry(s: &ApiState) -> Result<(), ApiError> {
    let rows = s.store.list_storage_backends().await?;
    let mut backends = Vec::with_capacity(rows.len());
    for row in rows {
        match build_any_backend(
            &row.handle,
            &row.kind,
            &row.config_json,
            s.admin_auth.admin_secret(),
        ) {
            Ok(b) => backends.push(b),
            Err(_)
                if crate::cold_replicator::expected_unbuildable_at_boot(&row.handle, &row.kind) =>
            {
                tracing::debug!(handle = %row.handle, kind = %row.kind, "rebuild_registry: skipping expected-unbuildable backend");
            }
            Err(e) => {
                tracing::warn!(
                    handle = %row.handle,
                    kind = %row.kind,
                    error = %e,
                    "rebuild_registry: skipping backend that failed to build"
                );
            }
        }
    }
    s.registry.replace_all(backends);
    Ok(())
}

/// Cross-crate dispatcher: pick between [`nexus_storage::build_backend`]
/// (LAN) and [`nexus_storage_cloud::build_from_config_json`] (cloud)
/// based on the discriminator. The engine is the only place that
/// knows both crates exist; the trait + factories live in the leaf
/// crates and don't know about each other.
///
/// `admin_secret` is required for cloud kinds so the encrypted
/// refresh-token in `config_json` can be decrypted in-memory at
/// backend construction. None for `lan` because that backend has
/// nothing secret to decrypt.
///
/// Phase 2 Step 2.1b: `azure_blob` is special — the cloud-tunnel
/// supervisor owns the backend's lifecycle (it has the mTLS cert
/// material already in hand from the enrollment artefact and
/// constructs `GatewaySasIssuer` + `AzureBlobBackend` once
/// post-enrollment, then installs them via
/// [`nexus_storage::Registry::insert_reserved`]). The rebuild path
/// MUST therefore refuse to construct an `azure_blob` backend so an
/// admin update to an unrelated LAN/Drive row does not race the
/// cloud-tunnel supervisor by trying to (re)build a backend without
/// the cert material. The `Other` error is logged as a warning by
/// [`rebuild_registry`]; the reserved entry the cloud tunnel
/// installed survives the [`Registry::replace_all`] swap untouched.
fn build_any_backend(
    handle: &str,
    kind: &str,
    config_json: &str,
    admin_secret: Option<&str>,
) -> Result<std::sync::Arc<dyn nexus_storage::ColdBackend>, nexus_storage::BackendError> {
    match kind {
        "lan" | "local" => nexus_storage::build_backend(handle, kind, config_json),
        "gdrive" | "onedrive" => {
            let secret = admin_secret.ok_or_else(|| {
                nexus_storage::BackendError::Other(
                    "cloud backends require auth.admin_secret_path configured (used to \
                     encrypt/decrypt the OAuth refresh token at rest)"
                        .to_string(),
                )
            })?;
            nexus_storage_cloud::build_from_config_json(handle, kind, config_json, secret)
        }
        "azure_blob" => Err(nexus_storage::BackendError::Other(
            "azure_blob backends are owned by the cloud-tunnel supervisor and registered \
             as reserved entries; rebuild_registry must skip them"
                .to_string(),
        )),
        other => Err(nexus_storage::BackendError::Other(format!(
            "unknown backend kind '{other}'"
        ))),
    }
}

/// If `config["refresh_token"]` is a plain string, encrypt it using
/// [`nexus_storage::token_crypto::encrypt`] and replace it with the
/// JSON-serialised [`nexus_storage::token_crypto::EncryptedToken`].
/// If it's already a JSON object (already encrypted or operator
/// supplied), leave it alone. Missing key → 400.
fn encrypt_cloud_refresh_token_in_place(
    s: &ApiState,
    config: &mut serde_json::Value,
) -> Result<(), ApiError> {
    let admin_secret = s.admin_auth.admin_secret().ok_or_else(|| {
        ApiError(
            StatusCode::BAD_REQUEST,
            "cloud backend writes require auth.admin_secret_path to be configured \
             (used to encrypt the OAuth refresh token at rest)"
                .to_string(),
        )
    })?;

    let obj = config.as_object_mut().ok_or_else(|| {
        ApiError(
            StatusCode::BAD_REQUEST,
            "cloud backend `config` must be a JSON object".to_string(),
        )
    })?;

    let Some(rt) = obj.get("refresh_token") else {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "cloud backend `config.refresh_token` is required".to_string(),
        ));
    };

    if let Some(cleartext) = rt.as_str() {
        if cleartext.is_empty() {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "cloud backend `config.refresh_token` must be non-empty".to_string(),
            ));
        }
        let encrypted =
            nexus_storage::token_crypto::encrypt(admin_secret, cleartext).map_err(|e| {
                ApiError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("refresh-token encryption failed: {e}"),
                )
            })?;
        let serialised = serde_json::to_value(&encrypted).map_err(|e| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("refresh-token serialise: {e}"),
            )
        })?;
        obj.insert("refresh_token".to_string(), serialised);
    }
    // Already-object case: trust the caller's pre-encrypted blob;
    // build_any_backend will reject it at the probe step if the
    // ciphertext is malformed or signed under a different secret.
    Ok(())
}

/// Strip the ciphertext blob from the audit-log surface. The
/// encrypted refresh token is already AES-GCM, but operators' log
/// pipelines (Splunk, journald, etc.) routinely ship audit rows to
/// long-term archives where any token-shaped value is a liability.
/// Replace with `"<redacted>"`.
fn redacted_config_for_audit(config: &serde_json::Value) -> serde_json::Value {
    let mut copy = config.clone();
    if let Some(obj) = copy.as_object_mut() {
        if obj.contains_key("refresh_token") {
            obj.insert(
                "refresh_token".to_string(),
                serde_json::Value::String("<redacted>".to_string()),
            );
        }
        if obj.contains_key("client_secret") {
            obj.insert(
                "client_secret".to_string(),
                serde_json::Value::String("<redacted>".to_string()),
            );
        }
    }
    copy
}

/// `PUT /api/v1/admin/runtime/usb_preferred` — flip the preferred
/// USB label live. Persists to `engine_runtime_settings` so the
/// next engine boot also picks up the new value, and updates the
/// in-memory [`PreferredUsbLabel`] handle so the recorder honours
/// it on the very next clip without waiting for a restart.
///
/// Body shape: `{ "label": "NEXUS_VAULT" }` to set; `{ "label": null }`
/// to clear (and the recorder falls back to the implicit local clips
/// directory). A persisted NULL row is distinct from a missing row
/// — the missing-row path falls back to `nexus.toml`; the NULL row
/// is an explicit "do not use USB even though toml says so".
#[derive(serde::Deserialize)]
struct UsbPreferredReq {
    /// `None` = clear (no USB tiering). `Some(s)` must be
    /// non-empty after trimming.
    label: Option<String>,
}

#[derive(serde::Serialize)]
struct UsbPreferredOut {
    label: Option<String>,
}

async fn put_usb_preferred(
    State(s): State<ApiState>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    crate::auth::require_role::AdminContext(session): crate::auth::require_role::AdminContext,
    Json(req): Json<UsbPreferredReq>,
) -> Result<Json<UsbPreferredOut>, ApiError> {
    let normalised = match req.label {
        Some(raw) => {
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                crate::auth::admin_audit::audit_admin_action(
                    &s.store,
                    Some(&session),
                    &headers,
                    peer.ip(),
                    "runtime.usb_preferred.put",
                    "admin/runtime/usb_preferred",
                    Some("singleton"),
                    nexus_store::audit::AuditOutcome::Failure,
                    None,
                    None,
                )
                .await;
                return Err(ApiError(
                    StatusCode::BAD_REQUEST,
                    "label must be non-empty (send null to clear)".to_string(),
                ));
            }
            Some(trimmed)
        }
        None => None,
    };

    let before_label = s
        .store
        .read_runtime_setting("preferred_usb_label")
        .await
        .ok()
        .flatten();
    let before_str = serde_json::to_string(&serde_json::json!({ "label": before_label })).ok();
    let after_str = serde_json::to_string(&serde_json::json!({ "label": normalised })).ok();

    // Persist first so a crash between the in-memory flip and the
    // SQLite write doesn't leave the recorder pointed at a label
    // the next boot won't reconstruct.
    //
    // M6 Phase 4 Step 4.1 (tx-merge) — setting + audit commit
    // together. The in-memory `preferred_usb_label.set(...)` stays
    // OUTSIDE the tx so a commit failure cannot leave the cache
    // pointing at a value the DB doesn't agree with.
    let tx_res: Result<(), nexus_store::StoreError> = async {
        let mut tx = s.store.begin_tx().await?;
        s.store
            .write_runtime_setting_tx(&mut tx, "preferred_usb_label", normalised.as_deref())
            .await?;
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            Some(&session),
            &headers,
            peer.ip(),
            "runtime.usb_preferred.put",
            "admin/runtime/usb_preferred",
            Some("singleton"),
            before_str.as_deref(),
            after_str.as_deref(),
        )
        .await?;
        nexus_store::Store::commit_tx(tx).await?;
        Ok(())
    }
    .await;
    if let Err(e) = tx_res {
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            Some(&session),
            &headers,
            peer.ip(),
            "runtime.usb_preferred.put",
            "admin/runtime/usb_preferred",
            Some("singleton"),
            nexus_store::audit::AuditOutcome::Failure,
            before_str.as_deref(),
            None,
        )
        .await;
        return Err(e.into());
    }
    s.preferred_usb_label.set(normalised.clone());
    Ok(Json(UsbPreferredOut { label: normalised }))
}

// ===========================================================================
// M7 Step 6 — delivery-policy admin surface.
//
// Five HTTP endpoints wire the `CascadingPolicy` (steps 1–5) to the
// admin UI:
//
//   GET  /api/v1/admin/delivery                 — global settings + schedule
//   PUT  /api/v1/admin/delivery                 — atomic update; bus signal
//   GET  /api/v1/admin/sinks/health             — per-sink counts (1h, 24h)
//   GET  /api/v1/rules/{id}/delivery            — override + effective policy
//   PUT  /api/v1/rules/{id}/delivery            — set/clear override
//   GET  /api/v1/events/{event_id}/delivery     — per-sink × attempt history
//
// All writes round-trip through `Store::*` (the source of truth)
// and publish on the bus so `delivery_reload.rs` picks them up;
// the API handler never touches `CascadingPolicy` directly.
// ===========================================================================

/// `PUT /api/v1/admin/delivery` request body. We accept exactly
/// what the GET returns minus `updated_at` (server-stamped). Both
/// `schedule` and `timezone` are optional in the wire shape so the
/// UI can ship a "toggle only" PUT without re-sending the grid;
/// missing fields collapse to the obvious defaults
/// (schedule=None, timezone="UTC").
#[derive(serde::Deserialize)]
struct PutAdminDeliveryReq {
    enabled: bool,
    #[serde(default)]
    schedule: Option<nexus_types::DeliverySchedule>,
    #[serde(default)]
    timezone: Option<String>,
    /// M-Alert-Clip on/off. `None` (omitted, e.g. a toggle-only PUT)
    /// preserves the stored value rather than resetting it.
    #[serde(default)]
    attach_alert_clip: Option<bool>,
}

async fn get_admin_delivery(
    State(s): State<ApiState>,
) -> Result<Json<nexus_types::DeliverySettings>, ApiError> {
    let settings = s.store.delivery_settings_get().await?;
    Ok(Json(settings))
}

async fn put_admin_delivery(
    State(s): State<ApiState>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    crate::auth::require_role::AdminContext(session): crate::auth::require_role::AdminContext,
    Json(req): Json<PutAdminDeliveryReq>,
) -> Result<Json<nexus_types::DeliverySettings>, ApiError> {
    let timezone = req
        .timezone
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "UTC".to_string());
    // Defend the dispatcher: a tz string we can't parse would
    // silently fall back to UTC inside the policy with a warn.
    // 400'ing here surfaces operator typos at form-submit time.
    if timezone.parse::<chrono_tz::Tz>().is_err() {
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            Some(&session),
            &headers,
            peer.ip(),
            "delivery.settings.put",
            "admin/delivery",
            Some("singleton"),
            nexus_store::audit::AuditOutcome::Failure,
            None,
            None,
        )
        .await;
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("unknown IANA timezone: {timezone:?}"),
        ));
    }
    let before = s.store.delivery_settings_get().await.ok();
    let before_str = before.as_ref().and_then(|b| serde_json::to_string(b).ok());
    // Preserve the stored alert-clip toggle when the PUT omits it (a
    // toggle-only delivery PUT must not silently re-enable it).
    let attach_alert_clip = req
        .attach_alert_clip
        .unwrap_or_else(|| before.as_ref().map(|b| b.attach_alert_clip).unwrap_or(true));
    let settings = nexus_types::DeliverySettings {
        enabled: req.enabled,
        schedule: req.schedule,
        timezone,
        attach_alert_clip,
        // SPEC-229: the override is set and ended from the fleet only.
        delivery_override: before.as_ref().and_then(|b| b.delivery_override),
        updated_at: chrono::Utc::now(),
    };
    let after_str = serde_json::to_string(&settings).ok();
    // `delivery_settings_put` re-validates the schedule grid
    // (7 × 48) and surfaces a 500 on shape mismatch via the
    // default StoreError conversion — that's fine because the
    // caller has no way to produce a malformed grid through a
    // well-formed JSON body unless they bypassed the UI.
    //
    // M6 Phase 4 Step 4.1 (tx-merge) — settings + audit commit
    // together.
    let tx_res: Result<(), nexus_store::StoreError> = async {
        let mut tx = s.store.begin_tx().await?;
        s.store.delivery_settings_put_tx(&mut tx, &settings).await?;
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            Some(&session),
            &headers,
            peer.ip(),
            "delivery.settings.put",
            "admin/delivery",
            Some("singleton"),
            before_str.as_deref(),
            after_str.as_deref(),
        )
        .await?;
        nexus_store::Store::commit_tx(tx).await?;
        Ok(())
    }
    .await;
    if let Err(e) = tx_res {
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            Some(&session),
            &headers,
            peer.ip(),
            "delivery.settings.put",
            "admin/delivery",
            Some("singleton"),
            nexus_store::audit::AuditOutcome::Failure,
            before_str.as_deref(),
            None,
        )
        .await;
        return Err(e.into());
    }
    // Sentinel payload — the reload task always re-reads the
    // store. `_ =`d so a saturated bus doesn't fail the write.
    let _ = s
        .bus
        .publish(topic::DELIVERY_SETTINGS_CHANGED, &serde_json::json!({}))
        .await;
    Ok(Json(settings))
}

/// Response body for `GET /api/v1/rules/{id}/delivery`. The
/// `effective` block is the same shape regardless of inheritance,
/// so the UI can render it without a conditional. `inherited =
/// true` ⇔ `policy = null`.
#[derive(serde::Serialize)]
struct RuleDeliveryResp {
    /// The per-rule override exactly as stored. `None` means the
    /// rule inherits global.
    policy: Option<nexus_types::RuleDeliveryPolicy>,
    /// Resolved policy after the cascade: rule.enabled (or
    /// global.enabled if no override), rule.schedule (or
    /// global.schedule if no rule schedule).
    effective: nexus_types::RuleDeliveryPolicy,
    /// True ⇔ `policy is None`. Convenience so the UI doesn't
    /// have to introspect.
    inherited: bool,
}

async fn get_rule_delivery(
    State(s): State<ApiState>,
    Path(rule_id): Path<RuleId>,
) -> Result<Json<RuleDeliveryResp>, ApiError> {
    let policy = s.store.rule_delivery_policy_get(&rule_id).await?;
    let settings = s.store.delivery_settings_get().await?;
    let effective = nexus_types::RuleDeliveryPolicy {
        // Both gates must be open for delivery; the dispatcher's
        // cascade lives in `nexus_sinks::policy::evaluate_cascade`.
        // Here we just project the same logic into a UI shape.
        enabled: settings.enabled && policy.as_ref().map(|p| p.enabled).unwrap_or(true),
        // Rule schedule REPLACES global (does not intersect),
        // matching the dispatcher's resolution order.
        schedule: policy
            .as_ref()
            .and_then(|p| p.schedule.clone())
            .or_else(|| settings.schedule.clone()),
    };
    let inherited = policy.is_none();
    Ok(Json(RuleDeliveryResp {
        policy,
        effective,
        inherited,
    }))
}

/// `PUT /api/v1/rules/{id}/delivery` body. Use `{"policy": null}`
/// to clear the override and revert the rule to inheriting global;
/// use `{"policy": { ... }}` to set/replace it. A bare-null body
/// is technically valid JSON but tends to surprise callers, so we
/// require the wrapper.
#[derive(serde::Deserialize)]
struct PutRuleDeliveryReq {
    #[serde(default)]
    policy: Option<nexus_types::RuleDeliveryPolicy>,
}

async fn put_rule_delivery(
    State(s): State<ApiState>,
    Path(rule_id): Path<RuleId>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    admin: crate::auth::require_role::AdminContext,
    Json(req): Json<PutRuleDeliveryReq>,
) -> Result<StatusCode, ApiError> {
    let session = Some(admin.0);
    let rule_id_str = rule_id.to_string();
    let before = s.store.rule_delivery_policy_get(&rule_id).await.ok();
    let before_str = before.as_ref().and_then(|b| serde_json::to_string(b).ok());
    let after_str = serde_json::to_string(&req.policy).ok();
    // M6 Phase 4 Step 4.1 (tx-merge) — policy + audit commit
    // together. `NotFound` from the store still maps to 404.
    let tx_res: Result<(), ApiError> = async {
        let mut tx = s.store.begin_tx().await.map_err(ApiError::from)?;
        s.store
            .rule_delivery_policy_put_tx(&mut tx, &rule_id, req.policy.as_ref())
            .await
            .map_err(|e| match e {
                nexus_store::StoreError::NotFound(msg) => ApiError(StatusCode::NOT_FOUND, msg),
                other => other.into(),
            })?;
        crate::auth::admin_audit::audit_admin_action_in_tx(
            &s.store,
            &mut tx,
            session.as_ref(),
            &headers,
            peer.ip(),
            "rule.delivery.put",
            "rule/delivery",
            Some(rule_id_str.as_str()),
            before_str.as_deref(),
            after_str.as_deref(),
        )
        .await
        .map_err(ApiError::from)?;
        nexus_store::Store::commit_tx(tx)
            .await
            .map_err(ApiError::from)?;
        Ok(())
    }
    .await;
    if let Err(e) = tx_res {
        crate::auth::admin_audit::audit_admin_action(
            &s.store,
            session.as_ref(),
            &headers,
            peer.ip(),
            "rule.delivery.put",
            "rule/delivery",
            Some(rule_id_str.as_str()),
            nexus_store::audit::AuditOutcome::Failure,
            before_str.as_deref(),
            None,
        )
        .await;
        return Err(e);
    }
    let _ = s
        .bus
        .publish(
            topic::RULE_DELIVERY_POLICY_CHANGED,
            &serde_json::json!({ "rule_id": rule_id }),
        )
        .await;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_event_delivery(
    State(s): State<ApiState>,
    Path(event_id): Path<String>,
) -> Result<Json<Vec<nexus_store::OutboxRow>>, ApiError> {
    let rows = s.store.outbox_for_event(&event_id).await?;
    Ok(Json(rows))
}

/// Response body for `GET /api/v1/admin/sinks/health`. The window
/// labels (`1h`, `24h`) double as object keys so the UI can index
/// directly without a switch on numeric seconds.
#[derive(serde::Serialize)]
struct SinksHealthResp {
    /// Window definitions for the UI's tab strip / column headers.
    /// Order matches the `last_*` keys on `SinkHealthRow.counts`
    /// so a future "last 7d" tab is a one-line add.
    windows: Vec<SinksHealthWindow>,
    /// One row per sink. Rows are union of (configured sinks,
    /// historical sinks present in the outbox) so the UI shows a
    /// card for a freshly-added sink that hasn't seen traffic AND
    /// for an orphan from a deleted sink (so operators can
    /// reconcile).
    sinks: Vec<SinkHealthRow>,
    /// Liveness of the drain loop itself. Per-sink counts cannot show
    /// this: during BUG-048 every window read zero deliveries, which is
    /// indistinguishable from "quiet night" unless you can also see
    /// that the dispatcher stopped completing ticks.
    dispatcher: DispatcherHealthResp,
}

/// Drain-loop liveness. See [`nexus_sinks::dispatcher::DispatcherHealth`].
#[derive(serde::Serialize)]
struct DispatcherHealthResp {
    /// False when no tick has completed within [`DISPATCHER_STALL_AFTER`]
    /// — including before the very first tick completes.
    live: bool,
    /// Milliseconds since the last completed tick; `null` before the
    /// first one.
    last_tick_age_ms: Option<i64>,
    last_tick_completed_ms: Option<i64>,
    last_tick_started_ms: Option<i64>,
    ticks_completed: u64,
    rows_processed: u64,
    /// Rows in the most recent batch. Sustained equality with the
    /// dispatcher's batch size means the backlog is outgrowing the drain.
    last_batch_rows: u64,
    /// The threshold `live` is computed against, so the UI can label it
    /// without hardcoding a duplicate constant.
    stall_after_ms: u64,
}

#[derive(serde::Serialize)]
struct SinksHealthWindow {
    label: &'static str,
    secs: i64,
}

#[derive(serde::Serialize)]
struct SinkHealthRow {
    sink_id: String,
    /// True ⇔ this sink id is present in the live `SinkRegistry`.
    /// False ⇔ the rows belong to a deleted sink (still listed so
    /// operators can see the orphan and run the dead-letter purge).
    configured: bool,
    /// Counts keyed by window label.
    counts: std::collections::BTreeMap<&'static str, nexus_store::OutboxSinkCounts>,
}

const HEALTH_WINDOWS: &[(&str, i64)] = &[("1h", 3_600), ("24h", 86_400)];

/// How stale the last completed dispatcher tick may get before the
/// endpoint reports the drain loop as not live.
///
/// The loop ticks every second, so this is a wide margin — it is meant
/// to catch a wedged loop, not a slow batch. A single tick can
/// legitimately run long when a sink is mid-delivery.
const DISPATCHER_STALL_AFTER: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(serde::Serialize)]
struct LiveStatusResp {
    /// Seconds of silence after which a pump reports its source stalled.
    stall_after_s: u64,
    cameras: Vec<crate::live_view::LivePumpStatus>,
}

/// `GET /api/v1/admin/live/status` — per-camera LBR pump state.
///
/// Only subscribed cameras appear: the cloud `LiveHub` sends one
/// `lbr_subscribe` per watched `(core, camera)`, so an empty list means
/// nobody has the wall open, not that every camera is broken.
async fn get_admin_live_status(State(s): State<ApiState>) -> Json<LiveStatusResp> {
    Json(LiveStatusResp {
        stall_after_s: crate::live_view::STALL_AFTER.as_secs(),
        cameras: s.live_view.status(),
    })
}

async fn get_admin_sinks_health(
    State(s): State<ApiState>,
) -> Result<Json<SinksHealthResp>, ApiError> {
    let now = chrono::Utc::now();
    // Per-window stats keyed by sink_id.
    let mut by_sink: std::collections::BTreeMap<
        String,
        std::collections::BTreeMap<&'static str, nexus_store::OutboxSinkCounts>,
    > = std::collections::BTreeMap::new();
    for (label, secs) in HEALTH_WINDOWS {
        let since = now - chrono::Duration::seconds(*secs);
        let rows = s.store.outbox_counts_since(since).await?;
        for r in rows {
            by_sink
                .entry(r.sink_id.clone())
                .or_default()
                .insert(*label, r);
        }
    }
    // Union with the live registry so configured-but-quiet sinks
    // still appear. `SinkId::to_string()` matches the format the
    // outbox stores. `reserved_ids()` is included so subsystem-owned
    // sinks (e.g. the always-on `cloud:console` audit sink) — which
    // are excluded from `ids()` — are reported as `configured`, not
    // mislabeled as orphaned dead-letter rows.
    let configured: std::collections::BTreeSet<String> = s
        .sink_registry
        .ids()
        .into_iter()
        .chain(s.sink_registry.reserved_ids())
        .map(|id| id.to_string())
        .collect();
    for id in &configured {
        by_sink.entry(id.clone()).or_default();
    }

    let sinks = by_sink
        .into_iter()
        .map(|(sink_id, mut counts)| {
            // Backfill every window so the UI doesn't have to
            // null-check — a window with no rows shows as zeros.
            for (label, _) in HEALTH_WINDOWS {
                counts
                    .entry(*label)
                    .or_insert_with(|| nexus_store::OutboxSinkCounts {
                        sink_id: sink_id.clone(),
                        ..Default::default()
                    });
            }
            SinkHealthRow {
                configured: configured.contains(&sink_id),
                sink_id,
                counts,
            }
        })
        .collect();

    let windows = HEALTH_WINDOWS
        .iter()
        .map(|(label, secs)| SinksHealthWindow { label, secs: *secs })
        .collect();

    let h = &s.dispatcher_health;
    let dispatcher = DispatcherHealthResp {
        live: h.is_live(now, DISPATCHER_STALL_AFTER),
        last_tick_age_ms: h.age_ms(now),
        last_tick_completed_ms: h.last_tick_completed_ms(),
        last_tick_started_ms: h.last_tick_started_ms(),
        ticks_completed: h.ticks_completed(),
        rows_processed: h.rows_processed(),
        last_batch_rows: h.last_batch_rows(),
        stall_after_ms: DISPATCHER_STALL_AFTER.as_millis() as u64,
    };

    Ok(Json(SinksHealthResp {
        windows,
        sinks,
        dispatcher,
    }))
}

// ===========================================================================
// M7 cloud-managed sinks — runtime CRUD.
//
// The runtime sink set is the UNION of `nexus.toml` `[[sinks]]`
// (file sinks, frozen at boot) and the `alert_sinks` db rows
// (cloud / admin-UI managed). These handlers expose the db half as
// a REST collection so the cloud console can add / edit / remove a
// sink without a config edit + restart — mirroring the camera +
// delivery-settings precedent.
//
// Secret discipline: every secret (SureView `api_key`, webhook
// `hmac_secret`) is replaced with `SinkConfig::REDACTED_SECRET`
// before it leaves the box (GET responses AND audit rows). A PUT
// that echoes the sentinel back means "keep the stored secret"; the
// edge re-fills it from the db. The cloud NEVER persists the secret
// — it forwards the operator's input verbatim to the edge, which
// stores it locally (same trust boundary as camera RTSP creds).
// ===========================================================================

/// One sink in the `GET /v1/admin/sinks` response.
#[derive(serde::Serialize)]
struct AdminSinkView {
    /// `"<kind>:<name>"` — the dispatcher's SinkId.
    sink_id: String,
    kind: String,
    name: String,
    /// `"file"` = pinned in `nexus.toml` (read-only from the
    /// console); `"cloud"` = a runtime `alert_sinks` row
    /// (editable / deletable).
    source: &'static str,
    /// True ⇔ this sink id is present in the live `SinkRegistry`.
    active: bool,
    /// Full `SinkConfig` with every secret replaced by
    /// [`nexus_config::SinkConfig::REDACTED_SECRET`].
    config: nexus_config::SinkConfig,
}

#[derive(serde::Serialize)]
struct AdminSinksResp {
    sinks: Vec<AdminSinkView>,
}

async fn get_admin_sinks(State(s): State<ApiState>) -> Result<Json<AdminSinksResp>, ApiError> {
    // Effective set = file sinks overlaid with db sinks (db wins on
    // `<kind>:<name>`). Preserve file order; append db-only sinks.
    let mut order: Vec<String> = Vec::new();
    let mut by_id: std::collections::HashMap<String, (&'static str, nexus_config::SinkConfig)> =
        std::collections::HashMap::new();
    for cfg in s.file_sinks.iter() {
        let id = format!("{}:{}", cfg.kind(), cfg.name());
        if by_id.insert(id.clone(), ("file", cfg.clone())).is_none() {
            order.push(id);
        }
    }
    for row in s.store.alert_sinks_list().await? {
        let cfg: nexus_config::SinkConfig =
            serde_json::from_str(&row.config_json).map_err(|e| {
                ApiError(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("corrupt persisted sink '{}': {e}", row.sink_id),
                )
            })?;
        if by_id.insert(row.sink_id.clone(), ("cloud", cfg)).is_none() {
            order.push(row.sink_id);
        }
    }
    let active: std::collections::BTreeSet<String> = s
        .sink_registry
        .ids()
        .into_iter()
        .map(|id| id.to_string())
        .collect();
    let sinks = order
        .into_iter()
        .map(|id| {
            #[expect(clippy::expect_used, reason = "`order` is built from the same ids that populated `by_id`, and each id appears once")]
            let (source, mut config) = by_id.remove(&id).expect("id present in order map");
            config.redact_secrets();
            AdminSinkView {
                kind: config.kind().to_string(),
                name: config.name().to_string(),
                active: active.contains(&id),
                source,
                sink_id: id,
                config,
            }
        })
        .collect();
    Ok(Json(AdminSinksResp { sinks }))
}

/// Serialise a `SinkConfig` with secrets redacted, for audit rows.
fn redacted_sink_json(cfg: &nexus_config::SinkConfig) -> Option<String> {
    let mut c = cfg.clone();
    c.redact_secrets();
    serde_json::to_string(&c).ok()
}

async fn put_admin_sink(
    State(s): State<ApiState>,
    Path((kind, name)): Path<(String, String)>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    admin: crate::auth::require_role::AdminContext,
    Json(mut cfg): Json<nexus_config::SinkConfig>,
) -> Result<Json<AdminSinkView>, ApiError> {
    // The path id must agree with the body so a console bug can't
    // upsert a sink under the wrong key.
    if cfg.kind() != kind || cfg.name() != name {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!(
                "path sink id '{kind}:{name}' does not match body '{}:{}'",
                cfg.kind(),
                cfg.name()
            ),
        ));
    }
    let sink_id = format!("{kind}:{name}");

    // Restore any secret the console echoed back as the redaction
    // sentinel from the currently-stored row.
    let existing = s.store.alert_sink_get(&sink_id).await?;
    let existing_cfg = existing
        .as_ref()
        .and_then(|r| serde_json::from_str::<nexus_config::SinkConfig>(&r.config_json).ok());
    if let Some(old) = &existing_cfg {
        cfg.restore_redacted_secrets_from(old);
    }
    if cfg.has_redacted_secret() {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "secret required: a new sink must carry its secret (the redaction \
             sentinel has nothing to restore from)"
                .into(),
        ));
    }
    cfg.validate()
        .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.to_string()))?;

    let config_json = serde_json::to_string(&cfg)
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    s.store
        .alert_sink_upsert(&sink_id, &kind, &name, &config_json)
        .await?;

    crate::auth::admin_audit::audit_admin_action(
        &s.store,
        Some(&admin.0),
        &headers,
        peer.ip(),
        "sink.config.put",
        "admin/sinks",
        Some(sink_id.as_str()),
        nexus_store::audit::AuditOutcome::Success,
        existing_cfg
            .as_ref()
            .and_then(redacted_sink_json)
            .as_deref(),
        redacted_sink_json(&cfg).as_deref(),
    )
    .await;
    // Sentinel — the reload task re-reads the db. `_ =`d so a
    // saturated bus doesn't fail the write.
    let _ = s
        .bus
        .publish(topic::SINK_CONFIG_CHANGED, &serde_json::json!({}))
        .await;

    let active = s
        .sink_registry
        .ids()
        .iter()
        .any(|id| id.to_string() == sink_id);
    cfg.redact_secrets();
    Ok(Json(AdminSinkView {
        kind: cfg.kind().to_string(),
        name: cfg.name().to_string(),
        source: "cloud",
        active,
        sink_id,
        config: cfg,
    }))
}

async fn delete_admin_sink(
    State(s): State<ApiState>,
    Path((kind, name)): Path<(String, String)>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    admin: crate::auth::require_role::AdminContext,
) -> Result<StatusCode, ApiError> {
    let sink_id = format!("{kind}:{name}");
    let existing = s.store.alert_sink_get(&sink_id).await?;
    let before = existing
        .as_ref()
        .and_then(|r| serde_json::from_str::<nexus_config::SinkConfig>(&r.config_json).ok())
        .as_ref()
        .and_then(redacted_sink_json);
    let removed = s.store.alert_sink_delete(&sink_id).await?;
    if !removed {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!(
                "no cloud-managed sink '{sink_id}' (a sink defined in nexus.toml \
                 cannot be removed from the console)"
            ),
        ));
    }
    crate::auth::admin_audit::audit_admin_action(
        &s.store,
        Some(&admin.0),
        &headers,
        peer.ip(),
        "sink.config.delete",
        "admin/sinks",
        Some(sink_id.as_str()),
        nexus_store::audit::AuditOutcome::Success,
        before.as_deref(),
        None,
    )
    .await;
    let _ = s
        .bus
        .publish(topic::SINK_CONFIG_CHANGED, &serde_json::json!({}))
        .await;
    Ok(StatusCode::NO_CONTENT)
}

/// Outcome of `POST /v1/admin/sinks/config/{kind}/{name}/test`.
#[derive(serde::Serialize)]
struct TestSinkOut {
    /// The sink id (`<kind>:<name>`) that was exercised.
    sink_id: String,
    /// True ⇔ the sink accepted the synthetic alert (the remote
    /// system took ownership — 2xx / accepted).
    ok: bool,
    /// Human-readable failure reason when `ok == false`; `None` on
    /// success.
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    /// When `ok == false`, whether the dispatcher would treat the
    /// failure as transient (worth a retry) vs permanent
    /// (misconfiguration). `None` on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    transient: Option<bool>,
}

/// On-demand delivery test for a single configured sink.
///
/// Resolves the *live* sink from the registry — so it exercises the
/// exact instance the dispatcher uses, real secrets and all — and
/// calls [`nexus_sinks::AlertSink::deliver`] once with a synthetic,
/// clearly-labelled test alert. The `alert_sink_outbox` is bypassed
/// entirely: this is a fire-once probe, not an enqueue, and no retry
/// is attempted.
///
/// The synthetic alert is stamped `context.test = true`, carries a
/// `"Nexus sink test"` label and the reserved `__nexus_sink_test__`
/// rule id, and uses `camera_id = 0` so any per-camera alarm-point
/// override falls back to the sink's default. A downstream monitoring
/// station (SureView, etc.) can key off any of these to recognise a
/// drill and avoid dispatching a real response.
///
/// Returns HTTP 200 with `{ ok, error?, transient? }` for BOTH a
/// successful and a failed delivery — the *request* succeeded; the
/// delivery outcome rides in the body so the console can render a
/// precise message. A 4xx is reserved for a malformed sink id or a
/// sink that isn't currently active.
async fn post_admin_sink_test(
    State(s): State<ApiState>,
    Path((kind, name)): Path<(String, String)>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    admin: crate::auth::require_role::AdminContext,
) -> Result<Json<TestSinkOut>, ApiError> {
    let sink_id_str = format!("{kind}:{name}");
    let sink_id = nexus_sinks::SinkId::parse(&sink_id_str).ok_or_else(|| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid sink id '{sink_id_str}'"),
        )
    })?;

    // Resolve the LIVE sink — file, cloud, or reserved. A config that
    // exists but failed to build (or a stale id) simply isn't in the
    // registry; report that distinctly so the operator knows the sink
    // is not actually running and a test would be meaningless.
    let sink = s.sink_registry.get(&sink_id).ok_or_else(|| {
        ApiError(
            StatusCode::CONFLICT,
            format!(
                "sink '{sink_id_str}' is not active — it may have failed to build from \
                 its config, or the config changed and the engine has not reloaded yet"
            ),
        )
    })?;

    // Synthetic, unmistakably-a-test alert. `camera_id = 0` → sinks
    // fall back to their default alarm point; `context.test = true` is
    // the machine-readable "this is a drill" flag.
    let mut context = serde_json::Map::new();
    context.insert("test".to_string(), serde_json::Value::Bool(true));
    context.insert(
        "note".to_string(),
        serde_json::Value::String(
            "Manual delivery test from the Nexus console — no real detection occurred.".to_string(),
        ),
    );
    let event = AlertEvent {
        event_id: uuid::Uuid::now_v7(),
        camera_id: 0,
        rule_id: "__nexus_sink_test__".to_string(),
        track_id: None,
        label: "Nexus sink test".to_string(),
        severity: nexus_types::Severity::Low,
        bbox: None,
        frame_id: 0,
        captured_at: chrono::Utc::now(),
        // 32-hex-lowercase, matching the cloud `alerts.trace_id` CHECK
        // in case this exercises the reserved `cloud:console` sink.
        trace_id: uuid::Uuid::now_v7().simple().to_string(),
        frame_w: 0,
        frame_h: 0,
        artifacts: nexus_types::Artifacts::default(),
        context,
    };

    let out = match sink.deliver(&event).await {
        Ok(()) => TestSinkOut {
            sink_id: sink_id_str.clone(),
            ok: true,
            error: None,
            transient: None,
        },
        Err(e) => TestSinkOut {
            sink_id: sink_id_str.clone(),
            ok: false,
            error: Some(e.to_string()),
            transient: Some(e.is_transient()),
        },
    };

    // Audit — a test fires a REAL delivery to the configured
    // destination, so it belongs in the trail alongside config edits.
    let after_json = serde_json::to_string(&serde_json::json!({
        "ok": out.ok,
        "error": out.error,
        "transient": out.transient,
    }))
    .ok();
    crate::auth::admin_audit::audit_admin_action(
        &s.store,
        Some(&admin.0),
        &headers,
        peer.ip(),
        "sink.config.test",
        "admin/sinks",
        Some(sink_id_str.as_str()),
        if out.ok {
            nexus_store::audit::AuditOutcome::Success
        } else {
            nexus_store::audit::AuditOutcome::Failure
        },
        None,
        after_json.as_deref(),
    )
    .await;

    Ok(Json(out))
}

// ===========================================================================
// Phase 5.6 · R7 — re-identification local diagnostic.
//
// `GET /v1/admin/reid/status` is the local-only operator-facing
// dashboard for the cross-camera re-ID pipeline. It pairs the
// boot-time `[reid]` config snapshot with the live per-camera emit
// counters from `ReidStatsRegistry` so an operator standing next
// to the box can answer the question "is the re-ID worker actually
// firing for the camera I'm walking in front of?". It also lists
// every re-ID model with whether its file is on this core, and any
// switch or model choice waiting for a restart.
//
// Shape is intentionally stable across the disabled / enabled
// branches: when `reid.enabled = false`, the `cameras` array is
// just empty and the config fields reflect whatever the operator
// left in the toml. The UI uses the `enabled` flag to flip to a
// "feature off — set `[reid] enabled = true` in /etc/nexus/nexus.toml
// and restart" empty state.
// ===========================================================================

#[derive(Debug, serde::Serialize)]
struct ReidStatusResp {
    enabled: bool,
    /// The model running now, `mock_…` when none could be opened (nothing
    /// is then sent to the cloud). With re-ID off, the model that is set.
    model_id: String,
    /// Embedding dimension of that model. The worker only publishes
    /// snapshots whose extracted embedding length matches this
    /// value exactly — a mismatch drops the snapshot with a WARN
    /// and skips the `emit_count` bump.
    dim: usize,
    emit_interval_s: u64,
    min_track_age_frames: u32,
    cameras: Vec<ReidCameraStatusRow>,
    /// `Some(desired)` when an operator-persisted `reid_enabled`
    /// override differs from the live boot-time `enabled` value —
    /// i.e. re-ID was toggled via `PUT /v1/admin/reid/config` and
    /// the engine hasn't restarted yet. `None` when the persisted
    /// value matches the live state (or no override exists).
    pending_enabled: Option<bool>,
    /// Every model the engine knows, in table order.
    models: Vec<ReidModelRow>,
    /// The model the next restart will try, when the operator chose one
    /// that is not running.
    pending_model_id: Option<String>,
    /// Why the model that should be running is not, in words for the
    /// operator. Describes the last boot.
    model_error: Option<String>,
    /// True when the switch or the model is pending, so the UI can
    /// render a "pending restart" banner without re-deriving it.
    restart_required: bool,
}

#[derive(Debug, serde::Serialize)]
struct ReidModelRow {
    model_id: &'static str,
    dim: usize,
    /// Whether the model's file is on this core right now.
    available: bool,
}

#[derive(Debug, serde::Serialize)]
struct ReidCameraStatusRow {
    camera_id: i64,
    /// Lifetime count of successful per-track emits since engine
    /// boot. Resets to zero on every process restart.
    emit_count: u64,
    /// UTC of the most recent successful extract for this camera.
    /// `None` ⇔ never emitted since boot.
    last_emit_at: Option<chrono::DateTime<chrono::Utc>>,
    /// First-8-bytes hex of the most recent embedding — 16 chars,
    /// or empty when never emitted.
    last_embedding_hex8: String,
}

async fn get_admin_reid_status(
    State(s): State<ApiState>,
) -> Result<Json<ReidStatusResp>, ApiError> {
    let cfg = s.reid_config.as_ref();
    let cameras = s
        .reid_stats
        .snapshot()
        .into_iter()
        .map(|(camera_id, row)| ReidCameraStatusRow {
            camera_id,
            emit_count: row.emit_count,
            last_emit_at: row.last_emit_at,
            last_embedding_hex8: row.last_embedding_hex8,
        })
        .collect();
    // Pending-restart marker: a persisted `reid_enabled` row that
    // differs from the live (boot-time) snapshot means the operator
    // toggled re-ID via `PUT /v1/admin/reid/config` and an engine
    // restart is needed to apply it. Mirrors the watermark/inference
    // `pending` computation in `admin_runtime`.
    // A failed read is an error, not "nothing pending".
    let unread = |e| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not read the stored re-ID settings: {e}"),
        )
    };
    let pending_enabled = s
        .store
        .read_runtime_setting(crate::admin_runtime::KEY_REID_ENABLED)
        .await
        .map_err(unread)?
        .flatten()
        .and_then(|raw| raw.trim().parse::<bool>().ok())
        .filter(|p| *p != cfg.enabled);
    let pending_model_id = crate::admin_runtime::read_stored_reid_model_id(&s.store)
        .await
        .map_err(unread)?
        .filter(|id| **id != *s.reid_running_model_id);
    let models = s
        .reid_models
        .iter()
        .map(|(m, path)| ReidModelRow {
            model_id: m.id,
            dim: m.dim,
            available: path.is_file(),
        })
        .collect();
    Ok(Json(ReidStatusResp {
        enabled: cfg.enabled,
        model_id: s.reid_running_model_id.to_string(),
        dim: cfg.dim,
        emit_interval_s: cfg.emit_interval_s,
        min_track_age_frames: cfg.min_track_age_frames,
        cameras,
        restart_required: pending_enabled.is_some() || pending_model_id.is_some(),
        pending_enabled,
        models,
        pending_model_id,
        model_error: s.reid_model_error.as_deref().map(str::to_owned),
    }))
}

/// Backend-handle validator shared between `put_storage_backend`'s
/// path-param check and `start_oauth`'s body-field check. Mirrors
/// the regex documented in the admin-storage UI.
fn is_valid_handle(s: &str) -> bool {
    // SPEC-249 — the cloud tunnel owns `cloud` as the engine owns `local`.
    if s == "local" || s == crate::cold_replicator::CLOUD_HANDLE || s.is_empty() {
        return false;
    }
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    for c in chars {
        if !(c.is_ascii_alphanumeric() || c == '_' || c == '-') {
            return false;
        }
        if c.is_ascii_uppercase() {
            return false;
        }
    }
    !s.starts_with(|c: char| c.is_ascii_uppercase())
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::cold_read_cache::CacheJobs;
    use crate::storage_safety::{WatermarkLevel, WatermarkSignal};
    use axum::body::to_bytes;
    use axum::http::StatusCode;
    use nexus_config::StoreConfig;
    use nexus_storage::Registry;
    use nexus_store::Store;
    use std::path::PathBuf;
    use std::sync::Arc;
    /// REPO_BOUNDARY R5b. The audit row records *that* a camera's stream
    /// changed, never the secret it changed to — audit rows leave the
    /// appliance in the diagnostics bundle and through the `/admin/*`
    /// proxy to the cloud console. Both URLs must be scrubbed, and the
    /// host must survive so the row still identifies the camera.
    #[test]
    fn camera_audit_payload_carries_no_rtsp_credential() {
        use nexus_config::{
            CameraBehavior, CameraDetector, CameraIngest, CameraOnvif, CameraTalkDown,
        };
        let cam = nexus_config::CameraConfig {
            id: 1,
            name: "lot-1".into(),
            ingest: CameraIngest {
                url: url::Url::parse("rtsp://admin:hunter2@10.0.0.5:554/Streaming/Channels/101")
                    .unwrap(),
                analysis_url: Some(
                    url::Url::parse("rtsp://admin:hunter2@10.0.0.5:554/Streaming/Channels/102")
                        .unwrap(),
                ),
                enabled: true,
                max_fps: 15,
                codec: Some(nexus_types::CodecKind::H265),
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

        let json = super::camera_audit_json(&cam).expect("camera serialises");
        assert!(
            !json.contains("hunter2"),
            "the camera password reached the audit payload: {json}"
        );
        assert!(
            !json.contains("admin:hunter2"),
            "the camera userinfo reached the audit payload: {json}"
        );
        assert!(
            json.contains("10.0.0.5"),
            "the host must survive the scrub or the audit row no longer says which camera: {json}"
        );
        assert!(
            json.contains("Channels/102"),
            "analysis_url must still be recorded, minus its credential: {json}"
        );
    }

    /// `image`'s `JpegEncoder` asserts that the buffer is exactly `w*h*3`,
    /// and the release profile aborts on a panic, so a wrongly sized frame
    /// in the cache must fail this request rather than end the engine. The
    /// padded case is GStreamer's RGB row stride at 642 px (1926 bytes of
    /// pixels in a 1928-byte row).
    #[test]
    fn a_mis_sized_frame_fails_the_snapshot_instead_of_panicking() {
        use std::sync::Arc;
        let snapshot = |len: usize| {
            let cache = nexus_pipeline::LatestFrameCache::new();
            let epoch = cache.begin_session(7);
            cache.put_frame(
                7,
                epoch,
                Arc::new(nexus_types::Frame {
                    camera_id: 7,
                    frame_id: 1,
                    captured_at: chrono::Utc::now(),
                    captured_mono: std::time::Instant::now(),
                    width: 642,
                    height: 361,
                    format: nexus_types::PixelFormat::Rgb24,
                    data: Arc::new(vec![0u8; len]),
                    trace_id: String::new(),
                }),
            );
            super::latest_frame_jpeg(&cache, 7)
        };
        let jpeg = snapshot(642 * 361 * 3).expect("an exact-size frame encodes");
        assert_eq!(&jpeg[..2], &[0xFF, 0xD8]);
        for len in [642 * 361 * 3 - 1, 1928 * 361] {
            let err = snapshot(len).expect_err("a mis-sized frame");
            assert_eq!(
                err.0,
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "{len} bytes"
            );
        }
    }

    // Gap G1 — `upsert_camera`/`create_camera` had no validation on
    // `analysis_url` at all: a hand-set substream on the wrong scheme, or
    // one identical to `url`, was silently accepted and would shift every
    // detection zone at spawn time. These three cases cover the
    // network-free half of the check (see `validate_analysis_url`'s doc
    // comment for why the aspect-ratio half stays out of reach here).
    #[test]
    fn analysis_url_with_a_non_rtsp_scheme_is_rejected() {
        use nexus_config::CameraIngest;
        let ingest = CameraIngest {
            url: url::Url::parse("rtsp://10.0.0.5:554/Streaming/Channels/101").unwrap(),
            analysis_url: Some(url::Url::parse("http://10.0.0.5/Channels/102").unwrap()),
            enabled: true,
            max_fps: 15,
            codec: None,
        };
        let err = super::validate_analysis_url(&ingest)
            .expect_err("a non-rtsp analysis_url scheme must be rejected");
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn analysis_url_identical_to_url_is_rejected() {
        use nexus_config::CameraIngest;
        let same = url::Url::parse("rtsp://10.0.0.5:554/Streaming/Channels/101").unwrap();
        let ingest = CameraIngest {
            url: same.clone(),
            analysis_url: Some(same),
            enabled: true,
            max_fps: 15,
            codec: None,
        };
        let err = super::validate_analysis_url(&ingest)
            .expect_err("analysis_url identical to url must be rejected");
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn a_distinct_rtsp_analysis_url_is_accepted() {
        use nexus_config::CameraIngest;
        let ingest = CameraIngest {
            url: url::Url::parse("rtsp://10.0.0.5:554/Streaming/Channels/101").unwrap(),
            analysis_url: Some(
                url::Url::parse("rtsps://10.0.0.5:554/Streaming/Channels/102").unwrap(),
            ),
            enabled: true,
            max_fps: 15,
            codec: None,
        };
        super::validate_analysis_url(&ingest).expect("a distinct rtsps substream is valid");
    }

    // M-Admin Phase 5 — POST /api/v1/rules/validate.
    //
    // The handler is intentionally `async fn` over `Json<T>`, so we
    // can drive it directly here without standing up a Router or a
    // Store. Both branches must round-trip 200 OK; the `ok` flag
    // (not the HTTP status) tells the UI whether the CEL parsed.

    #[tokio::test]
    async fn validate_rule_accepts_well_formed_cel() {
        let req = axum::Json(super::ValidateRuleReq {
            when: "object.label == 'person'".into(),
            ..Default::default()
        });
        let (state, ..) = build_test_state(None).await;
        let resp = super::validate_rule(axum::extract::State(state), req).await;
        assert!(
            resp.0.ok,
            "well-formed CEL must validate; got {:?}",
            resp.0.error
        );
        assert!(resp.0.error.is_none());
    }

    #[tokio::test]
    async fn validate_rule_rejects_unclosed_paren_with_inline_error() {
        // Reliably hits the cel-interpreter `Err` path (vs the
        // panic path covered separately below).
        let req = axum::Json(super::ValidateRuleReq {
            when: "(object.label".into(),
            ..Default::default()
        });
        let (state, ..) = build_test_state(None).await;
        let resp = super::validate_rule(axum::extract::State(state), req).await;
        assert!(!resp.0.ok, "unclosed paren must not validate");
        let err = resp.0.error.expect("error message present on !ok");
        assert!(!err.is_empty(), "compile error message must not be empty");
    }

    /// A talk-down step naming audio the core does not hold warns, without
    /// failing validation: the rule still saves and the step is skipped.
    #[tokio::test]
    async fn validate_rule_warns_on_talk_down_audio_missing_from_the_library() {
        // Hold the TempDir: dropping it deletes the SQLite file, and a lookup
        // on a fresh pool connection then errors instead of returning None.
        let (state, _store, _dir, ..) = build_test_state(None).await;
        let missing = "11111111-2222-4333-8444-555555555555";
        let req = axum::Json(super::ValidateRuleReq {
            when: "object.label == 'person'".into(),
            talk_down: Some(
                serde_json::from_value(serde_json::json!({ "steps": [{ "audio_uid": missing }] }))
                    .unwrap(),
            ),
        });
        let resp = super::validate_rule(axum::extract::State(state), req).await;
        assert!(
            resp.0.ok,
            "a missing clip must not block: {:?}",
            resp.0.error
        );
        assert_eq!(resp.0.warnings.len(), 1, "{:?}", resp.0.warnings);
        assert!(
            resp.0.warnings[0].contains(missing),
            "{:?}",
            resp.0.warnings
        );
    }

    /// cel-interpreter's antlr4rust grammar panics on some
    /// malformed-but-balanced inputs (e.g. trailing operators,
    /// stray `@@@`). The validate endpoint must convert those to a
    /// clean `ok: false` so a single bad POST can't kill a worker.
    #[tokio::test]
    async fn validate_rule_catches_parser_panics() {
        for input in &["@@@", "object.label ===", "&&&"] {
            let req = axum::Json(super::ValidateRuleReq {
                when: (*input).to_string(),
                ..Default::default()
            });
            let (state, ..) = build_test_state(None).await;
            let resp = super::validate_rule(axum::extract::State(state), req).await;
            assert!(
                !resp.0.ok,
                "panic-inducing input {input:?} must surface as ok=false",
            );
            assert!(
                resp.0.error.is_some(),
                "panic-inducing input {input:?} must carry an error message",
            );
        }
    }

    // POST /api/v1/rules/preview — exercises the full HTTP round-trip
    // (router + state) because the handler reads from `ApiState`
    // (store + frame cache + cameras). Two slices:
    //   * happy path: insert a couple of motion_events; CEL filters
    //     to the one with label=='person'; matches.len() == 1.
    //   * bad CEL: 200 OK with `error` populated, `matches` empty.
    #[tokio::test]
    async fn preview_rule_matches_historical_motion_events() {
        use axum::body::to_bytes;
        use nexus_config::CameraConfig;
        use nexus_types::BBox;

        const ADMIN_SECRET: &[u8] = b"preview-rule-test-secret";
        let (app, store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;

        // Camera + one open clip so motion_events FK is satisfied.
        store
            .upsert_camera(&CameraConfig {
                id: 1,
                name: "front".into(),
                ingest: nexus_config::CameraIngest {
                    url: url::Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                    analysis_url: None,
                    enabled: true,
                    max_fps: 0,
                    codec: None,
                },
                detector: nexus_config::CameraDetector {
                    prompts: vec![],
                    visual_prompts: vec![],
                    model_override: None,
                },
                behavior: nexus_config::CameraBehavior {
                    parking_lot_mode: false,
                    anchor_ttl_secs: None,
                    ..Default::default()
                },
                onvif: Default::default(),
                talk_down: Default::default(),
                zones: vec![],
            })
            .await
            .unwrap();
        let clip_id = store
            .open_clip(&nexus_store::NewClip {
                camera_id: 1,
                started_at: chrono::Utc::now() - chrono::Duration::minutes(5),
                hot_path: "cam1/test.mp4".into(),
                codec: "h264".into(),
                container: "mp4".into(),
                hot_handle: "local".into(),
                frame_width: 960,
                frame_height: 540,
            })
            .await
            .unwrap();

        // Two events: one matches (person), one doesn't (vehicle).
        let now = chrono::Utc::now();
        for (track, label, when_off) in [(10u64, "person", 30i64), (11, "vehicle", 20)] {
            store
                .insert_motion_event(&nexus_store::NewMotionEvent {
                    camera_id: 1,
                    clip_id,
                    track_id: track,
                    kind: nexus_store::MotionEventKind::Born,
                    captured_at: now - chrono::Duration::seconds(when_off),
                    bbox: BBox {
                        x1: 100.0,
                        y1: 100.0,
                        x2: 200.0,
                        y2: 300.0,
                    },
                    label: label.into(),
                    confidence: 0.9,
                    attributes_json: "{}".into(),
                })
                .await
                .unwrap();
        }

        let body = serde_json::json!({
            "rule": {
                "id": "p",
                "name": "p",
                "when": "object.label == 'person'",
                "severity": "low",
                "enabled": true,
            },
            "limit": 100,
        });
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/rules/preview")
            .header(
                "authorization",
                format!("Bearer {}", sign_admin_jwt(ADMIN_SECRET)),
            )
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let resp: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(
            resp["error"].is_null(),
            "valid CEL must not surface an error: {resp:#}"
        );
        let matches = resp["matches"].as_array().expect("matches array");
        assert_eq!(matches.len(), 1, "exactly one person match: {resp:#}");
        assert_eq!(matches[0]["label"], "person");
        assert_eq!(matches[0]["clip_id"], clip_id);
        assert!(resp["scanned"].as_u64().unwrap() >= 2);
    }

    #[tokio::test]
    async fn preview_rule_surfaces_cel_compile_error_as_ok_with_error_field() {
        use axum::body::to_bytes;

        const ADMIN_SECRET: &[u8] = b"preview-rule-bad-cel-secret";
        let (app, _store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;

        let body = serde_json::json!({
            "rule": {
                "id": "p",
                "name": "p",
                "when": "(object.label",
                "severity": "low",
                "enabled": true,
            }
        });
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/rules/preview")
            .header(
                "authorization",
                format!("Bearer {}", sign_admin_jwt(ADMIN_SECRET)),
            )
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        // 200 OK + error in body — mirrors /rules/validate posture
        // so the form can render the parser message inline.
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let resp: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(
            resp["error"].is_string(),
            "bad CEL must surface error: {resp:#}"
        );
        assert_eq!(resp["matches"].as_array().unwrap().len(), 0);
    }

    // ===============================================================
    // M2.2 closeout — admin-auth gate + refresh-token at-rest sweep
    // ===============================================================
    //
    // These two tests use the full axum `router(state)` (not the
    // inner handler functions used above) because we specifically
    // want to exercise the middleware tower-layer that gates admin
    // writes.

    use crate::admin_auth::AdminAuthState;
    use crate::usb_watch::UsbRegistry;
    use axum::body::Body;
    use axum::extract::ConnectInfo;
    use axum::http::{Method, Request};
    use jsonwebtoken::{encode as jwt_encode, Algorithm, EncodingKey, Header};
    use nexus_bus::BroadcastBus;
    use nexus_pipeline::LatestFrameCache;
    use std::net::{Ipv4Addr, SocketAddr};
    use tower::ServiceExt;

    /// Build a minimal but real [`super::ApiState`] backed by a
    /// fresh in-tempdir SQLite + stub recorder. Returns the
    /// constructed router, the underlying store handle (so tests
    /// can introspect persisted rows), and the tempdir keep-alive
    /// guard.
    /// Full test-router builder that also returns the `Arc<SinkRegistry>`
    /// so tests can `insert_reserved` / register sinks before exercising
    /// the sinks-health endpoint. `build_test_router` wraps this and drops
    /// the handle (most tests never touch the registry).
    ///
    /// The bus is returned last so a test can subscribe before issuing a
    /// request and assert on what a handler published.
    async fn build_test_router_full(
        admin_secret: Option<&[u8]>,
    ) -> (
        axum::Router,
        Arc<Store>,
        tempfile::TempDir,
        Arc<nexus_sinks::SinkRegistry>,
        Arc<dyn nexus_bus::Bus>,
    ) {
        build_test_router_with_model(admin_secret, nexus_config::ModelConfig::default()).await
    }

    /// [`build_test_router_full`] for an engine whose default inference
    /// model is `model`, which is what a camera with no model override is
    /// sized by.
    async fn build_test_router_with_model(
        admin_secret: Option<&[u8]>,
        model: nexus_config::ModelConfig,
    ) -> (
        axum::Router,
        Arc<Store>,
        tempfile::TempDir,
        Arc<nexus_sinks::SinkRegistry>,
        Arc<dyn nexus_bus::Bus>,
    ) {
        let (mut state, store, dir, sink_registry, bus) = build_test_state(admin_secret).await;
        boot_inference(&mut state, model, &[]);
        (super::router(state), store, dir, sink_registry, bus)
    }

    /// The router `main` boots on `model` with the saved `cameras`, building
    /// their overrides' layers.
    fn booted_router(
        model: nexus_config::ModelConfig,
        cameras: &[nexus_config::CameraConfig],
    ) -> Arc<nexus_inference::InferenceRouter> {
        let inference = nexus_config::InferenceConfig {
            backend: nexus_config::InferenceBackendKind::InProcess,
            model,
            ..Default::default()
        };
        Arc::new(nexus_inference::InferenceRouter::build(&inference, cameras).expect("router"))
    }

    /// `state`'s active model and the router booted on it with `cameras`,
    /// as `main` sets both.
    fn boot_inference(
        state: &mut super::ApiState,
        model: nexus_config::ModelConfig,
        cameras: &[nexus_config::CameraConfig],
    ) {
        state.inference_router = booted_router(model.clone(), cameras);
        state.current_inference_model = Arc::new(model);
    }

    /// The state [`build_test_router_full`] routes, for a test that must
    /// hold one of its handles before the router takes it.
    pub(crate) async fn build_test_state(
        admin_secret: Option<&[u8]>,
    ) -> (
        super::ApiState,
        Arc<Store>,
        tempfile::TempDir,
        Arc<nexus_sinks::SinkRegistry>,
        Arc<dyn nexus_bus::Bus>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nexus.db");
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!("sqlite:{}?mode=rwc", db_path.display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
            })
            .await
            .unwrap(),
        );
        let clips_dir = dir.path().join("clips");
        tokio::fs::create_dir_all(&clips_dir).await.unwrap();

        let bus: Arc<dyn nexus_bus::Bus> = Arc::new(BroadcastBus::new(8));
        let cache = Arc::new(LatestFrameCache::new());
        let recorder: Arc<dyn nexus_pipeline::ClipRecorder> = Arc::new(
            nexus_pipeline::StubClipRecorder::new(store.clone(), &clips_dir),
        );
        let registry = Registry::new();
        let watermark = WatermarkSignal::new();
        watermark.set(WatermarkLevel::Ok);
        let cache_jobs = CacheJobs::new(
            store.clone(),
            registry.clone(),
            clips_dir.clone(),
            watermark,
        );
        let usb_registry = UsbRegistry::new();
        let preferred_usb_label = nexus_pipeline::recorder::PreferredUsbLabel::new(None);
        let admin_auth = Arc::new(AdminAuthState::from_secret_bytes(admin_secret, false));
        let rules_cfg = nexus_config::RulesConfig {
            backend: nexus_config::RulesBackendKind::Cel,
            inline: vec![],
        };
        let evaluator = Arc::new(
            nexus_rules::RuleEvaluator::new(&rules_cfg, &[])
                .expect("empty rule set always compiles"),
        );
        let sink_registry = Arc::new(nexus_sinks::SinkRegistry::new());
        let live_view = crate::live_view::LiveViewManager::new(
            Arc::new(nexus_pipeline::LatestFrameCache::new()),
            Arc::new(nexus_cloud_client::TunnelOutbox::new()),
        );
        // Built as a `gstreamer` build builds it, so the recorder issue's
        // raising branch runs on every build.
        let health = Arc::new(crate::cloud_tunnel::EngineHealth::with_real_recorder(
            true,
            recorder.clone(),
            store.clone(),
            live_view.clone(),
            crate::reconciler::HandleMap::default(),
        ));
        let state = super::ApiState {
            store: store.clone(),
            bus: bus.clone(),
            current_bind: "127.0.0.1:0".into(),
            current_ui_bind: None,
            evaluator,
            cache,
            frame_stats: Arc::new(nexus_pipeline::FrameStatsRegistry::new()),
            decode_health: Arc::new(nexus_pipeline::DecodeHealthRegistry::new()),
            analysis_stream: Arc::new(nexus_pipeline::AnalysisStreamRegistry::new()),
            pool: None,
            ui_root: dir.path().join("ui-unused"),
            recorder,
            clips_dir,
            low_watermark_pct: 5,
            panic_watermark_pct: 2,
            registry,
            cache_jobs,
            usb_registry,
            preferred_usb_label,
            admin_auth,
            oauth_sessions: crate::oauth_sessions::OAuthSessions::new(),
            discovery_sessions: crate::discovery::DiscoverySessions::new(),
            // Empty catalog — tests don't exercise
            // `GET /v1/models/prompts`; the engine integration
            // tests cover it end-to-end.
            model_prompts: Arc::new(crate::models_catalog::ModelPromptsCatalog {
                default_kind: "mock".into(),
                default_input_width: 512,
                default_input_height: 288,
                camera_size: None,
                kinds: vec![],
                by_kind: std::collections::BTreeMap::new(),
            }),
            // M7 Step 6 — empty sink registry by default. Tests that
            // exercise the sinks-health endpoint use
            // `build_test_router_full` to grab the returned handle and
            // `insert_reserved` before issuing the request.
            sink_registry: sink_registry.clone(),
            // BUG-048 — fresh counters per test router. Reads as "not
            // live" until a tick completes, which is the correct
            // default: no dispatcher runs in these tests.
            dispatcher_health: Arc::new(nexus_sinks::dispatcher::DispatcherHealth::default()),
            health,
            live_view,
            // M7 cloud-managed sinks — no file sinks in tests.
            file_sinks: Arc::new(Vec::new()),
            // M6 — default LockoutConfig is fine for every test
            // here; tests that exercise the lockout boundary
            // override via a per-test mutation of `state` before
            // building the app.
            lockout: nexus_config::LockoutConfig::default(),
            // M-Admin Phase 0 closeout — the legacy `None` and
            // `DevToken` variants were retired. Tests that need
            // a "no external state" mode now sit on `Local`;
            // tests that exercise OIDC override this on the
            // constructed state before building the app.
            auth_mode: nexus_config::AuthMode::Local,
            // M6 Phase 3 Step 3.3 — no OIDC backend in unit
            // tests; the dedicated oidc_login tests live in
            // their own module against a wiremock IdP.
            oidc_login: None,
            oidc_display_name: None,
            // M3.1 Phase H — tests don't exercise the
            // visual-prompts upload path; default state with no
            // encoder model path means `POST /visual-prompts`
            // would 503 if a test ever hit it.
            visual_prompts: crate::visual_prompts_admin::VisualPromptsAdminState {
                visual_prompts_dir: dir.path().join("visual_prompts"),
                encoder_model_path: None,
                encoder_model_id: "test-encoder".to_string(),
                encoder_embedding_dim: 4,
                encoder_ep_priority: vec![],
                #[cfg(feature = "ort")]
                encoder: std::sync::Arc::new(tokio::sync::OnceCell::new()),
            },
            current_inference_model: std::sync::Arc::new(nexus_config::ModelConfig::default()),
            inference_router: booted_router(nexus_config::ModelConfig::default(), &[]),
            // Static-anchors handler reads `<state_dir>/static_objects/cam-<id>.json`;
            // tests don't write that file so the endpoint returns
            // an empty anchor list, which is the documented behaviour
            // for "no persisted map yet".
            state_dir: dir.path().to_path_buf(),
            plate_keys: Arc::new(crate::plate_key::PlateKeyStore::load(dir.path())),
            plate_lists: Arc::new(crate::plate_list_store::PlateListStore::new(dir.path())),
            // No supervisors running under the unit-test app, so
            // the clear registry is just a satisfied dependency —
            // bumping it is a no-op without a polling consumer.
            static_clear: nexus_pipeline::StaticAnchorClearRegistry::new(),
            // Engine-wide default surfaced by
            // `GET /api/v1/system/static-object-defaults`. Matches
            // `nexus_config::default_static_object_anchor_ttl_secs`.
            default_anchor_ttl_secs: 3600,
            // M-Admin Network — unit tests don't drive the
            // network plan/apply endpoints; an empty registry is
            // the documented "no apply in flight" state.
            network_apply: crate::network::apply::ApplyRegistry::new(),
            // M-Cloud Phase 1.16 — unit tests don't drive the
            // tunnel supervisor; a stand-alone Notify is the
            // satisfied-dependency form (nothing observes it).
            cloud_enrollment_changed: Arc::new(tokio::sync::Notify::new()),
            // Same shape — unit tests never connect a real
            // tunnel, so a fresh outbox just reports
            // `is_connected() == false` forever.
            cloud_outbox: Arc::new(nexus_cloud_client::TunnelOutbox::new()),
            // Phase 5.6 · R7 — unit tests don't drive the re-ID
            // worker; a default-constructed ReidConfig + empty
            // stats registry is the documented "feature off" form
            // and exercises the same code paths as a real
            // operator who left `[reid]` defaulted.
            reid_config: Arc::new(nexus_config::ReidConfig::default()),
            reid_models: Arc::new(crate::admin_runtime::reid_model_files(
                &nexus_config::ReidConfig::default(),
            )),
            reid_running_model_id: nexus_config::REID_MODELS[0].id.into(),
            reid_model_error: None,
            // Phase 7.6.6 — enabled in the test router so the LAN-proxy
            // route tests exercise the real handler; the default-off
            // behaviour is pinned by the nexus-config default test.
            lan_proxy_enabled: true,
            remote_access: Arc::new(crate::remote_shell::RemoteAccess::new(
                nexus_config::RemoteAccessConfig::default(),
                false,
            )),
            reid_stats: Arc::new(crate::cloud_sighting::ReidStatsRegistry::new()),
            talkdown: Default::default(),
            alpr_handle: crate::alpr_worker::AlprWorker::spawn(None, Some("cpu")).1,
        };
        (state, store, dir, sink_registry, bus)
    }

    #[tokio::test]
    async fn live_hailo_probe_requires_admin_and_reports_absent_session() {
        const ADMIN_SECRET: &[u8] = b"hailo-probe-test-secret";
        let (state, _store, _dir, _reg, _bus) = build_test_state(Some(ADMIN_SECRET)).await;
        let app = super::router(state);
        for (token, expected) in [
            (None, StatusCode::UNAUTHORIZED),
            (
                Some(sign_role_jwt(ADMIN_SECRET, "viewer")),
                StatusCode::FORBIDDEN,
            ),
            (
                Some(sign_role_jwt(ADMIN_SECRET, "operator")),
                StatusCode::FORBIDDEN,
            ),
            (
                Some(sign_admin_jwt(ADMIN_SECRET)),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
        ] {
            let mut request = Request::builder()
                .method(Method::GET)
                .uri("/api/v1/admin/hailo/probe");
            if let Some(token) = token {
                request = request.header("authorization", format!("Bearer {token}"));
            }
            let mut request = request.body(Body::empty()).unwrap();
            request
                .extensions_mut()
                .insert(ConnectInfo(loopback_peer()));
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), expected);
        }
    }

    /// `GET /api/v1/admin/remote_access` reports the live switch and the
    /// box owner's opt-out, and there is no local writer: a local PUT is
    /// refused, so only the verified RPC arm can toggle it.
    #[tokio::test]
    async fn remote_access_get_reports_both_fields_and_has_no_local_setter() {
        use axum::body::to_bytes;
        const ADMIN_SECRET: &[u8] = b"remote-access-get-secret-abc";
        let (mut state, _store, _dir, _reg, _bus) = build_test_state(Some(ADMIN_SECRET)).await;
        let access = Arc::new(crate::remote_shell::RemoteAccess::new(
            nexus_config::RemoteAccessConfig {
                cloud_may_enable: false,
                ..Default::default()
            },
            false,
        ));
        state.remote_access = access.clone();
        let app = super::router(state);
        let token = sign_admin_jwt(ADMIN_SECRET);

        let get = |app: axum::Router| {
            let token = token.clone();
            async move {
                let mut req = Request::builder()
                    .method(Method::GET)
                    .uri("/api/v1/admin/remote_access")
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap();
                req.extensions_mut().insert(ConnectInfo(loopback_peer()));
                let res = app.oneshot(req).await.unwrap();
                assert_eq!(res.status(), StatusCode::OK);
                let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
            }
        };
        assert_eq!(
            get(app.clone()).await,
            serde_json::json!({ "enabled": false, "cloud_may_enable": false })
        );
        access.set_enabled(true).await;
        assert_eq!(get(app.clone()).await["enabled"], serde_json::json!(true));

        let mut put = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/remote_access")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(r#"{"enabled":false}"#))
            .unwrap();
        put.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(put).await.unwrap();
        assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert!(access.is_enabled(), "a local PUT must not reach the setter");
    }

    /// Common wrapper over [`build_test_router_full`] that drops the
    /// sink-registry handle — most tests don't touch it.
    async fn build_test_router(
        admin_secret: Option<&[u8]>,
    ) -> (axum::Router, Arc<Store>, tempfile::TempDir) {
        let (app, store, dir, _reg, _bus) = build_test_router_full(admin_secret).await;
        (app, store, dir)
    }

    /// BUG-163 — a rules-only fleet apply must wake the state-hash
    /// publisher. `apply_rules` was the only handler for a category the
    /// edge hashes that published nothing, so the core never
    /// re-reported and the console showed configuration drift forever
    /// even though the rules had applied.
    #[tokio::test]
    async fn fleet_apply_rules_publishes_config_changed() {
        use futures::StreamExt;
        use nexus_bus::BusExt;

        let (app, _store, _dir, _reg, bus) = build_test_router_full(None).await;
        // Subscribe before the request: BroadcastBus drops for late subscribers.
        let mut changed = bus
            .subscribe::<serde_json::Value>(nexus_bus::topic::CONFIG_CHANGED)
            .await
            .expect("subscribe to config.changed");

        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/fleet/rules")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({
                    "mode": "replace",
                    "effective": [{
                        "id": "fleet-rule-1",
                        "name": "person",
                        "when": "object.label == 'person'",
                        "severity": "warning"
                    }]
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let event = tokio::time::timeout(std::time::Duration::from_secs(5), changed.next())
            .await
            .expect("apply_rules must publish config.changed")
            .expect("bus stream closed")
            .expect("bus payload deserialises");
        // Identifies the publisher: every other CONFIG_CHANGED on this path
        // carries a different `kind`, so the assertion cannot pass on a
        // bystander's event if `apply_rules` regresses.
        assert_eq!(event.get("kind").and_then(|k| k.as_str()), Some("rules"));
    }

    /// BUG-165 — a rule edited through the *local* admin API must move the
    /// reported hash too. The three local handlers published nothing, so
    /// `core_runtime_hashes.rules_sha256` stopped tracking the store and the
    /// console reported "In sync" over a diverged edge — a false all-clear,
    /// strictly worse than BUG-163's false alarm.
    ///
    /// The hash assertion pins that the mutation reached the store and landed
    /// in the `rules` category specifically, so the test cannot pass on a route
    /// that publishes but no-ops, nor on one that moves some other category.
    #[tokio::test]
    async fn local_rule_mutations_move_the_reported_hash() {
        use futures::StreamExt;
        use nexus_bus::BusExt;

        let (app, store, _dir, _reg, bus) = build_test_router_full(None).await;
        let mut changed = bus
            .subscribe::<serde_json::Value>(nexus_bus::topic::CONFIG_CHANGED)
            .await
            .expect("subscribe to config.changed");

        async fn rules_hash(store: &Store) -> Option<String> {
            crate::fleet_hash::compute(store)
                .await
                .expect("hash the live store")
                .rules
        }

        /// Await the publish this mutation must have made, and prove the
        /// hash it wakes the reporter for actually differs.
        async fn expect_republish(
            changed: &mut (impl StreamExt<Item = Result<serde_json::Value, nexus_bus::BusError>>
                      + Unpin),
            store: &Store,
            before: &Option<String>,
            op: &str,
        ) -> Option<String> {
            let event = tokio::time::timeout(std::time::Duration::from_secs(5), changed.next())
                .await
                .unwrap_or_else(|_| panic!("local rule {op} must publish config.changed"))
                .expect("bus stream closed")
                .expect("bus payload deserialises");
            assert_eq!(
                event.get("kind").and_then(|k| k.as_str()),
                Some("rules"),
                "{op} published a CONFIG_CHANGED that was not the rules one"
            );
            let after = rules_hash(store).await;
            assert_ne!(*before, after, "rules hash did not move after {op}");
            after
        }

        fn rule_body(name: &str, when: &str) -> Body {
            Body::from(
                serde_json::json!({
                    "id": "",
                    "name": name,
                    "when": when,
                    "severity": "warning"
                })
                .to_string(),
            )
        }

        fn local(method: Method, uri: &str, body: Body) -> Request<Body> {
            let mut req = Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .body(body)
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            req
        }

        let h0 = rules_hash(&store).await;

        let res = app
            .clone()
            .oneshot(local(
                Method::POST,
                "/api/v1/rules",
                rule_body("local", "object.label == 'person'"),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let created: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        let id = created["id"]
            .as_str()
            .expect("created rule has an id")
            .to_string();
        let h1 = expect_republish(&mut changed, &store, &h0, "create").await;

        let res = app
            .clone()
            .oneshot(local(
                Method::PUT,
                &format!("/api/v1/rules/{id}"),
                rule_body("local", "object.label == 'vehicle'"),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let h2 = expect_republish(&mut changed, &store, &h1, "upsert").await;

        let res = app
            .oneshot(local(
                Method::DELETE,
                &format!("/api/v1/rules/{id}"),
                Body::empty(),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        expect_republish(&mut changed, &store, &h2, "delete").await;
    }

    fn sign_admin_jwt(secret: &[u8]) -> String {
        let exp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 60;
        let claims = serde_json::json!({ "exp": exp, "sub": "nexus-admin-test" });
        jwt_encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(secret),
        )
        .unwrap()
    }

    /// `GET /static-anchors` for `id`, after writing `static_objects/cam-<file_id>.json`
    /// (one anchor) when `file_id` is `Some`, with camera 7 seeded.
    async fn static_anchors_body(file_id: Option<i64>, id: i64) -> serde_json::Value {
        let (app, store, dir) = build_test_router(None).await;
        seed_onvif_camera(&store, 7, None).await;
        if let Some(f) = file_id {
            let d = dir.path().join("static_objects");
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(
                d.join(format!("cam-{f}.json")),
                r#"{"version":1,"anchors":[{"label":"car","center_x":1.0,"center_y":2.0}]}"#,
            )
            .unwrap();
        }
        let mut r = Request::builder()
            .uri(format!("/api/v1/cameras/{id}/static-anchors"))
            .body(Body::empty())
            .unwrap();
        r.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(r).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn static_anchors_known_camera_returns_its_file() {
        let v = static_anchors_body(Some(7), 7).await;
        assert_eq!(v["camera_id"], 7);
        assert_eq!(v["anchors"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn static_anchors_known_camera_without_file_is_empty() {
        let v = static_anchors_body(None, 7).await;
        assert_eq!(v["camera_id"], 7);
        assert!(v["anchors"].as_array().unwrap().is_empty());
    }

    /// An id no camera owns never reaches the filesystem, even when a
    /// file for it exists.
    #[tokio::test]
    async fn static_anchors_unknown_camera_ignores_stray_file() {
        let v = static_anchors_body(Some(99), 99).await;
        assert_eq!(v["camera_id"], 99);
        assert!(v["anchors"].as_array().unwrap().is_empty());
    }

    /// The clear works with no parking filter running: the file is gone
    /// right away, not left for a supervisor that never polls.
    #[tokio::test]
    async fn static_anchors_delete_removes_file_without_filter() {
        let (app, store, dir) = build_test_router(None).await;
        seed_onvif_camera(&store, 7, None).await;
        let d = dir.path().join("static_objects");
        std::fs::create_dir_all(&d).unwrap();
        let file = d.join("cam-7.json");
        std::fs::write(&file, r#"{"version":1,"anchors":[]}"#).unwrap();
        for _ in 0..2 {
            let mut r = Request::builder()
                .method(Method::DELETE)
                .uri("/api/v1/cameras/7/static-anchors")
                .body(Body::empty())
                .unwrap();
            r.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(r).await.unwrap();
            assert_eq!(res.status(), StatusCode::NO_CONTENT);
            assert!(!file.exists());
        }
    }

    /// A camera row this build cannot deserialize still gets its anchor
    /// file removed by a clear.
    #[tokio::test]
    async fn static_anchors_delete_removes_file_of_unreadable_camera() {
        let (app, store, dir) = build_test_router(None).await;
        seed_onvif_camera(&store, 7, None).await;
        sqlx::query(
            "UPDATE cameras SET config_json = json_set(config_json, '$.codec', 'av1') WHERE id = ?",
        )
        .bind(7)
        .execute(store.pool())
        .await
        .unwrap();
        let d = dir.path().join("static_objects");
        std::fs::create_dir_all(&d).unwrap();
        let file = d.join("cam-7.json");
        std::fs::write(&file, r#"{"version":1,"anchors":[]}"#).unwrap();
        let mut r = Request::builder()
            .method(Method::DELETE)
            .uri("/api/v1/cameras/7/static-anchors")
            .body(Body::empty())
            .unwrap();
        r.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(r).await.unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        assert!(!file.exists());
    }

    /// SPEC-252: a deleted camera's plate pipeline state is forgotten, whatever
    /// its mode was.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deleting_a_camera_forgets_its_alpr_state() {
        let (mut state, store, _dir, _reg, _bus) = build_test_state(None).await;
        state.alpr_handle = crate::alpr_worker::tests::handle_after_a_marker_pass().await;
        let alpr = state.alpr_handle.clone();
        assert!(alpr.readiness(1).is_some());
        seed_onvif_camera(&store, 1, None).await;
        let mut r = Request::builder()
            .method(Method::DELETE)
            .uri("/api/v1/cameras/1")
            .body(Body::empty())
            .unwrap();
        r.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = super::router(state).oneshot(r).await.unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        assert_eq!(alpr.readiness(1), None);
    }

    fn remote_peer() -> SocketAddr {
        SocketAddr::from((Ipv4Addr::new(10, 0, 0, 5), 51234))
    }

    fn loopback_peer() -> SocketAddr {
        SocketAddr::from((Ipv4Addr::LOCALHOST, 8089))
    }

    /// Sanity check: with an admin secret configured, a write
    /// request that lacks `Authorization: Bearer ...` is rejected
    /// with 401 — even from a loopback peer. (When a secret is
    /// configured the bearer is mandatory; loopback bypass only
    /// applies in the no-secret fallback path.)
    #[tokio::test]
    async fn admin_write_without_bearer_returns_401() {
        let (app, _store, _dir) = build_test_router(Some(b"shared-admin-secret-xyz")).await;
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/storage/backends/foo")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({"kind":"lan","config":{"root":"/tmp/x"}}).to_string(),
            ))
            .unwrap();
        // Even from loopback: secret is configured so JWT is mandatory.
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }

    /// Same as above but from a remote peer, just to confirm the
    /// non-loopback path also rejects (i.e. the gate isn't accidentally
    /// short-circuited by the loopback check).
    #[tokio::test]
    async fn admin_write_from_remote_without_bearer_returns_401() {
        let (app, _store, _dir) = build_test_router(Some(b"shared-admin-secret-xyz")).await;
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/storage/backends/foo")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({"kind":"lan","config":{"root":"/tmp/x"}}).to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(remote_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }

    /// Rules will trigger announcements, so a rule write needs an admin
    /// login: a LAN peer (or a page in a LAN browser) with no bearer gets
    /// 401 whether or not a secret is configured, a non-admin session gets
    /// 403, and reads stay open.
    #[tokio::test]
    async fn rule_writes_require_admin_login() {
        const SECRET: &[u8] = b"rule-write-auth-secret";
        fn req(method: Method, uri: &str, token: Option<&str>) -> Request<Body> {
            let mut b = Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json");
            if let Some(t) = token {
                b = b.header("authorization", format!("Bearer {t}"));
            }
            let body = if uri.ends_with("/delivery") {
                serde_json::json!({ "policy": null })
            } else {
                serde_json::json!({
                    "id": "", "name": "r", "when": "true", "severity": "warning"
                })
            };
            let mut r = b.body(Body::from(body.to_string())).unwrap();
            r.extensions_mut().insert(ConnectInfo(remote_peer()));
            r
        }
        let writes = [
            (Method::POST, "/api/v1/rules"),
            (Method::PUT, "/api/v1/rules/r1"),
            (Method::PUT, "/api/v1/rules/r1/delivery"),
            (Method::DELETE, "/api/v1/rules/r1"),
        ];

        // No secret configured: the loopback-only fallback must still
        // refuse a LAN peer.
        let (app, _store, _dir) = build_test_router(None).await;
        for (m, uri) in &writes {
            let res = app
                .clone()
                .oneshot(req(m.clone(), uri, None))
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "{m} {uri}");
        }

        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let viewer = sign_role_jwt(SECRET, "viewer");
        let admin = sign_admin_jwt(SECRET);
        for (m, uri) in &writes {
            let res = app
                .clone()
                .oneshot(req(m.clone(), uri, None))
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "{m} {uri}");
            let res = app
                .clone()
                .oneshot(req(m.clone(), uri, Some(&viewer)))
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::FORBIDDEN, "viewer {m} {uri}");
        }
        // Admin bearer: the PUT creates r1, the delivery PUT and DELETE
        // then act on it.
        for ((m, uri), want) in writes.iter().zip([
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::NO_CONTENT,
            StatusCode::NO_CONTENT,
        ]) {
            let res = app
                .clone()
                .oneshot(req(m.clone(), uri, Some(&admin)))
                .await
                .unwrap();
            assert_eq!(res.status(), want, "admin {m} {uri}");
        }

        // Reads are unchanged: no bearer, LAN peer.
        for uri in ["/api/v1/rules", "/api/v1/rules/schema"] {
            let mut r = Request::builder().uri(uri).body(Body::empty()).unwrap();
            r.extensions_mut().insert(ConnectInfo(remote_peer()));
            let res = app.clone().oneshot(r).await.unwrap();
            assert_eq!(res.status(), StatusCode::OK, "GET {uri}");
        }
    }

    /// SPEC-255: the editor learns the two plate list keys from the route.
    #[tokio::test]
    async fn rules_schema_lists_the_plate_list_keys() {
        let (app, _store, _dir) = build_test_router(None).await;
        let mut r = Request::builder()
            .uri("/api/v1/rules/schema")
            .body(Body::empty())
            .unwrap();
        r.extensions_mut().insert(ConnectInfo(remote_peer()));
        let res = app.oneshot(r).await.unwrap();
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let keys = v["attribute_keys"].as_array().unwrap();
        for k in ["plate_list", "plate_list_possible"] {
            assert!(keys.iter().any(|x| x == k), "{k}");
        }
    }

    /// BUG-385: `validate` and `preview` start a parser child process and
    /// `preview` reads event history, so a LAN peer with no bearer gets 401
    /// whether or not a secret is configured.
    #[tokio::test]
    async fn rule_expression_checks_require_a_login() {
        let body = serde_json::json!({ "when": "object.label == \"person\"" });
        for secret in [Some(&b"rule-check-auth-secret"[..]), None] {
            let (app, _store, _dir) = build_test_router(secret).await;
            for uri in ["/api/v1/rules/validate", "/api/v1/rules/preview"] {
                let mut r = Request::builder()
                    .method(Method::POST)
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap();
                r.extensions_mut().insert(ConnectInfo(remote_peer()));
                let res = app.clone().oneshot(r).await.unwrap();
                assert_eq!(
                    res.status(),
                    StatusCode::UNAUTHORIZED,
                    "POST {uri} (secret: {})",
                    secret.is_some()
                );
            }
        }
    }

    /// A camera write can blind a zone or stop recording, so like a rule
    /// write it needs an admin login: a LAN peer (or a page in a LAN
    /// browser) with no bearer gets 401 at the local route and at its
    /// `/v1/admin` mirror, whether or not a secret is configured; an admin
    /// bearer writes through the local route; the reads stay open.
    #[tokio::test]
    async fn camera_writes_require_admin_login() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"camera-write-auth-secret";
        fn req(
            method: Method,
            uri: &str,
            token: Option<&str>,
            body: &serde_json::Value,
        ) -> Request<Body> {
            let mut b = Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json");
            if let Some(t) = token {
                b = b.header("authorization", format!("Bearer {t}"));
            }
            let mut r = b.body(Body::from(body.to_string())).unwrap();
            r.extensions_mut().insert(ConnectInfo(remote_peer()));
            r
        }
        let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cfg = nexus_config::Config::load(repo_root.join(crate::DEFAULT_CONFIG))
            .expect("load the engine's default config");
        let camera = serde_json::to_value(&cfg.cameras[0]).unwrap();
        let policy = serde_json::json!({ "recording_policy": { "mode": "shadow" } });
        let empty = serde_json::Value::Null;
        let writes = [
            (Method::POST, "/api/v1/cameras", &camera),
            (Method::POST, "/api/v1/admin/cameras", &camera),
            (Method::PUT, "/api/v1/cameras/31", &camera),
            (Method::PUT, "/api/v1/admin/cameras/31", &camera),
            (Method::PUT, "/api/v1/cameras/31/recording-policy", &policy),
            (
                Method::PUT,
                "/api/v1/admin/cameras/31/recording-policy",
                &policy,
            ),
            (Method::DELETE, "/api/v1/cameras/31/static-anchors", &empty),
            (Method::DELETE, "/api/v1/cameras/31", &empty),
            (Method::DELETE, "/api/v1/admin/cameras/31", &empty),
        ];

        for secret in [Some(SECRET), None] {
            let (app, _store, _dir) = build_test_router(secret).await;
            for (m, uri, body) in &writes {
                let res = app
                    .clone()
                    .oneshot(req(m.clone(), uri, None, body))
                    .await
                    .unwrap();
                assert_eq!(
                    res.status(),
                    StatusCode::UNAUTHORIZED,
                    "{m} {uri} (secret: {})",
                    secret.is_some()
                );
            }
        }

        // Admin bearer through the local routes: create, edit, change the
        // recording policy, clear the anchors, delete.
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let admin = sign_admin_jwt(SECRET);
        let res = app
            .clone()
            .oneshot(req(Method::POST, "/api/v1/cameras", Some(&admin), &camera))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "admin POST /api/v1/cameras");
        let created: serde_json::Value =
            serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap()).unwrap();
        let id = created["id"].as_i64().expect("created camera has an id");
        let policy = serde_json::json!({
            "recording_policy": { "mode": "shadow" },
            "expected_recording_policy_revision": created["recording_policy_revision"],
        });
        for (m, uri, body, want) in [
            (
                Method::PUT,
                format!("/api/v1/cameras/{id}"),
                &created,
                StatusCode::OK,
            ),
            (
                Method::PUT,
                format!("/api/v1/cameras/{id}/recording-policy"),
                &policy,
                StatusCode::OK,
            ),
            (
                Method::DELETE,
                format!("/api/v1/cameras/{id}/static-anchors"),
                &empty,
                StatusCode::NO_CONTENT,
            ),
            (
                Method::DELETE,
                format!("/api/v1/cameras/{id}"),
                &empty,
                StatusCode::NO_CONTENT,
            ),
        ] {
            let res = app
                .clone()
                .oneshot(req(m.clone(), &uri, Some(&admin), body))
                .await
                .unwrap();
            assert_eq!(res.status(), want, "admin {m} {uri}");
        }

        // The other reads are unchanged: no bearer, LAN peer. (The camera
        // list itself needs a login: `camera_configuration_reads_require_login`.)
        for uri in ["/api/v1/cameras/31/static-anchors"] {
            let mut r = Request::builder().uri(uri).body(Body::empty()).unwrap();
            r.extensions_mut().insert(ConnectInfo(remote_peer()));
            let res = app.clone().oneshot(r).await.unwrap();
            assert_eq!(res.status(), StatusCode::OK, "GET {uri}");
        }
    }

    /// Owner decision 2026-12-04 (BUG-355 follow-up): a camera write needs
    /// an operator session. A viewer bearer gets 403 at every local route and
    /// `/v1/admin` mirror, and a bearer with a role the engine does not know
    /// gets 401, with nothing written; operator, admin and a no-role bearer
    /// (the cloud tunnel's passthrough) write through both. The reprobe apply,
    /// which rewrites a camera's analysis URL, is held to the same rule.
    #[tokio::test]
    async fn camera_writes_require_operator_role() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"camera-write-role-secret";
        fn req(method: Method, uri: &str, token: &str, body: &serde_json::Value) -> Request<Body> {
            let mut r = Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(body.to_string()))
                .unwrap();
            r.extensions_mut().insert(ConnectInfo(remote_peer()));
            r
        }
        async fn json_of(res: axum::response::Response) -> serde_json::Value {
            serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap()).unwrap()
        }
        let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cfg = nexus_config::Config::load(repo_root.join(crate::DEFAULT_CONFIG))
            .expect("load the engine's default config");
        let camera = serde_json::to_value(&cfg.cameras[0]).unwrap();
        let empty = serde_json::Value::Null;
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let legacy = sign_admin_jwt(SECRET);

        // A real camera for the refused writes to aim at, so a write that
        // slipped through would succeed rather than 404.
        let res = app
            .clone()
            .oneshot(req(Method::POST, "/api/v1/cameras", &legacy, &camera))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "seed camera");
        let seeded = json_of(res).await;
        let id = seeded["id"].as_i64().expect("seeded camera has an id");
        let policy = serde_json::json!({
            "recording_policy": { "mode": "shadow" },
            "expected_recording_policy_revision": seeded["recording_policy_revision"],
        });
        let reprobe = serde_json::json!({ "camera_ids": [id] });
        let refused = [
            (Method::POST, "/api/v1/cameras".to_string(), &camera),
            (Method::POST, "/api/v1/admin/cameras".to_string(), &camera),
            (Method::PUT, format!("/api/v1/cameras/{id}"), &seeded),
            (Method::PUT, format!("/api/v1/admin/cameras/{id}"), &seeded),
            (
                Method::PUT,
                format!("/api/v1/cameras/{id}/recording-policy"),
                &policy,
            ),
            (
                Method::PUT,
                format!("/api/v1/admin/cameras/{id}/recording-policy"),
                &policy,
            ),
            (
                Method::DELETE,
                format!("/api/v1/cameras/{id}/static-anchors"),
                &empty,
            ),
            (Method::DELETE, format!("/api/v1/cameras/{id}"), &empty),
            (
                Method::DELETE,
                format!("/api/v1/admin/cameras/{id}"),
                &empty,
            ),
            (
                Method::POST,
                "/api/v1/admin/cameras/reprobe/apply".to_string(),
                &reprobe,
            ),
        ];
        let before = serde_json::to_value(store.list_cameras().await.unwrap()).unwrap();
        for (who, want) in [
            ("viewer", StatusCode::FORBIDDEN),
            ("superuser", StatusCode::UNAUTHORIZED),
        ] {
            let token = sign_role_jwt(SECRET, who);
            for (m, uri, body) in &refused {
                let res = app
                    .clone()
                    .oneshot(req(m.clone(), uri, &token, body))
                    .await
                    .unwrap();
                assert_eq!(res.status(), want, "{who} {m} {uri}");
            }
        }
        let after = serde_json::to_value(store.list_cameras().await.unwrap()).unwrap();
        assert_eq!(after, before, "a refused write changed the cameras");

        // Operator, admin and no-role bearers: create, edit, change the
        // recording policy, clear the anchors (local route only), delete.
        for (who, token) in [
            ("operator", sign_role_jwt(SECRET, "operator")),
            ("admin", sign_role_jwt(SECRET, "admin")),
            ("no-role", legacy.clone()),
        ] {
            // The seeded camera has no ONVIF endpoint, so nothing is probed
            // or written; only the role gate is under test here.
            let res = app
                .clone()
                .oneshot(req(
                    Method::POST,
                    "/api/v1/admin/cameras/reprobe/apply",
                    &token,
                    &reprobe,
                ))
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK, "{who} POST reprobe/apply");
            for prefix in ["/api/v1", "/api/v1/admin"] {
                let res = app
                    .clone()
                    .oneshot(req(
                        Method::POST,
                        &format!("{prefix}/cameras"),
                        &token,
                        &camera,
                    ))
                    .await
                    .unwrap();
                assert_eq!(res.status(), StatusCode::OK, "{who} POST {prefix}/cameras");
                let created = json_of(res).await;
                let id = created["id"].as_i64().expect("created camera has an id");
                let policy = serde_json::json!({
                    "recording_policy": { "mode": "shadow" },
                    "expected_recording_policy_revision": created["recording_policy_revision"],
                });
                let mut steps = vec![
                    (
                        Method::PUT,
                        format!("{prefix}/cameras/{id}"),
                        &created,
                        StatusCode::OK,
                    ),
                    (
                        Method::PUT,
                        format!("{prefix}/cameras/{id}/recording-policy"),
                        &policy,
                        StatusCode::OK,
                    ),
                ];
                if prefix == "/api/v1" {
                    steps.push((
                        Method::DELETE,
                        format!("{prefix}/cameras/{id}/static-anchors"),
                        &empty,
                        StatusCode::NO_CONTENT,
                    ));
                }
                steps.push((
                    Method::DELETE,
                    format!("{prefix}/cameras/{id}"),
                    &empty,
                    StatusCode::NO_CONTENT,
                ));
                for (m, uri, body, want) in steps {
                    let res = app
                        .clone()
                        .oneshot(req(m.clone(), &uri, &token, body))
                        .await
                        .unwrap();
                    assert_eq!(res.status(), want, "{who} {m} {uri}");
                }
            }
        }
    }

    /// SPEC-110 (BUG-138, read side): `GET /v1/cameras` returns every
    /// camera's stream URL and ONVIF credentials, so like the writes it needs
    /// a login. With a secret configured, a LAN peer with no, a forged or an
    /// expired bearer gets 401 and not one credential byte, at the local
    /// route and at its `/v1/admin` mirror; a bearer whose role the engine
    /// does not know is refused too. Viewer, operator, admin and the cloud
    /// tunnel's no-role bearer still read the list. With no secret a LAN peer
    /// is refused and loopback (the developer posture) still reads; the
    /// `NEXUS_ADMIN_BEARER_ALLOW_REMOTE` escape hatch is its own case.
    #[tokio::test]
    async fn camera_configuration_reads_require_login() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"camera-read-auth-secret";
        // Synthetic, never a real camera credential.
        const URL_PW: &str = "synth-rtsp-pw-7f3a";
        const ONVIF_PW: &str = "synth-onvif-pw-9c1d";
        const URIS: [&str; 2] = ["/api/v1/cameras", "/api/v1/admin/cameras"];

        fn get(uri: &str, peer: SocketAddr, token: Option<&str>) -> Request<Body> {
            let mut b = Request::builder().uri(uri);
            if let Some(t) = token {
                b = b.header("authorization", format!("Bearer {t}"));
            }
            let mut r = b.body(Body::empty()).unwrap();
            r.extensions_mut().insert(ConnectInfo(peer));
            r
        }
        async fn body_of(res: axum::response::Response) -> String {
            String::from_utf8(
                to_bytes(res.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .to_vec(),
            )
            .unwrap()
        }
        fn seed() -> nexus_config::CameraConfig {
            nexus_config::CameraConfig {
                id: 41,
                name: "cam-41".into(),
                ingest: nexus_config::CameraIngest {
                    url: format!("rtsp://synth-user:{URL_PW}@10.0.0.9/stream")
                        .parse()
                        .unwrap(),
                    analysis_url: None,
                    enabled: true,
                    max_fps: 0,
                    codec: None,
                },
                detector: nexus_config::CameraDetector::default(),
                behavior: nexus_config::CameraBehavior::default(),
                onvif: nexus_config::CameraOnvif {
                    endpoint: None,
                    username: Some("synth-user".into()),
                    password: Some(ONVIF_PW.into()),
                },
                talk_down: Default::default(),
                zones: vec![],
            }
        }
        // A refusal carries no camera configuration.
        async fn assert_refused(res: axum::response::Response, ctx: &str) {
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "{ctx}");
            let body = body_of(res).await;
            assert!(
                !body.contains(URL_PW) && !body.contains(ONVIF_PW),
                "{ctx}: a refused read leaked a credential"
            );
        }
        // A permitted read still returns the whole CameraConfig.
        async fn assert_served(res: axum::response::Response, ctx: &str) {
            assert_eq!(res.status(), StatusCode::OK, "{ctx}");
            let body = body_of(res).await;
            assert!(
                body.contains(URL_PW) && body.contains(ONVIF_PW),
                "{ctx}: the camera list lost its configuration"
            );
        }

        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        store.upsert_camera(&seed()).await.unwrap();
        let expired = {
            let claims = serde_json::json!({
                "exp": std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() - 3600,
                "sub": "role-test",
                "role": "admin",
            });
            jwt_encode(
                &Header::new(Algorithm::HS256),
                &claims,
                &EncodingKey::from_secret(SECRET),
            )
            .unwrap()
        };
        let forged = sign_role_jwt(b"some-other-secret", "admin");
        for uri in URIS {
            for (who, token) in [
                ("no bearer", None),
                ("garbage bearer", Some("not-a-jwt".to_string())),
                ("forged bearer", Some(forged.clone())),
                ("expired bearer", Some(expired.clone())),
                ("unknown role", Some(sign_role_jwt(SECRET, "superuser"))),
            ] {
                let res = app
                    .clone()
                    .oneshot(get(uri, remote_peer(), token.as_deref()))
                    .await
                    .unwrap();
                assert_refused(res, &format!("{who} GET {uri}")).await;
            }
            for (who, token) in [
                ("viewer", sign_role_jwt(SECRET, "viewer")),
                ("operator", sign_role_jwt(SECRET, "operator")),
                ("admin", sign_role_jwt(SECRET, "admin")),
                (
                    "cloud passthrough",
                    crate::admin_auth::mint_internal_passthrough_bearer(
                        std::str::from_utf8(SECRET).unwrap(),
                        Some("cloud-actor"),
                    )
                    .unwrap(),
                ),
            ] {
                let res = app
                    .clone()
                    .oneshot(get(uri, remote_peer(), Some(&token)))
                    .await
                    .unwrap();
                assert_served(res, &format!("{who} GET {uri}")).await;
            }
        }

        // No secret, normal configuration: a LAN peer is refused, with or
        // without a bearer; loopback keeps the developer posture.
        let (app, store, _dir) = build_test_router(None).await;
        store.upsert_camera(&seed()).await.unwrap();
        for uri in URIS {
            for token in [None, Some("not-a-jwt")] {
                let res = app
                    .clone()
                    .oneshot(get(uri, remote_peer(), token))
                    .await
                    .unwrap();
                assert_refused(
                    res,
                    &format!("no secret, LAN peer, bearer {token:?} GET {uri}"),
                )
                .await;
            }
        }
        for uri in URIS {
            let res = app
                .clone()
                .oneshot(get(uri, loopback_peer(), None))
                .await
                .unwrap();
            assert_served(res, &format!("no secret, loopback GET {uri}")).await;
        }

        // The explicit developer bypass: allowed from a LAN peer only because
        // `NEXUS_ADMIN_BEARER_ALLOW_REMOTE=1` was snapshotted at boot.
        let (mut state, store, _dir, _reg, _bus) = build_test_state(None).await;
        state.admin_auth = Arc::new(AdminAuthState::from_secret_bytes(None, true));
        store.upsert_camera(&seed()).await.unwrap();
        let app = super::router(state);
        for uri in URIS {
            let res = app
                .clone()
                .oneshot(get(uri, remote_peer(), None))
                .await
                .unwrap();
            assert_served(res, &format!("allow-remote GET {uri}")).await;
        }
    }

    /// The same owner rule for the other routes that change a camera's
    /// configuration: attaching or detaching a visual prompt needs an
    /// operator, and a fleet apply, whose categories include the admin-only
    /// rules (BUG-333), needs an admin. A viewer gets 403 and an unknown role
    /// 401, with nothing written; the cloud tunnel's no-role bearer and an
    /// admin pass all three.
    #[tokio::test]
    async fn visual_prompt_attach_and_fleet_apply_refuse_a_viewer() {
        const SECRET: &[u8] = b"camera-config-role-secret";
        fn req(method: Method, uri: &str, token: &str, body: &serde_json::Value) -> Request<Body> {
            let mut r = Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(body.to_string()))
                .unwrap();
            r.extensions_mut().insert(ConnectInfo(remote_peer()));
            r
        }
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        store
            .upsert_camera(&fleet_test_camera(1, "front"))
            .await
            .unwrap();
        let embedding = [0.1f32, 0.2, 0.3];
        let mut ids = Vec::new();
        for name in ["attached", "spare"] {
            let id = store
                .create_visual_prompt(&nexus_store::NewVisualPrompt {
                    name,
                    description: None,
                    image_path: "/tmp/vp.jpg",
                    image_sha256: name,
                    embedding: &embedding,
                    encoder_model_id: "test",
                })
                .await
                .unwrap();
            ids.push(id);
        }
        let (attached, spare) = (ids[0], ids[1]);
        store
            .attach_camera_visual_prompt(1, attached)
            .await
            .unwrap();
        let attach = format!("/api/v1/admin/cameras/1/visual-prompts/{spare}");
        let detach = format!("/api/v1/admin/cameras/1/visual-prompts/{attached}");
        let fleet_uri = "/api/v1/admin/fleet/rules";
        // A payload the admin apply below accepts, so a refusal is the gate.
        let fleet = serde_json::json!({ "effective": [{
            "id": "fleet-1",
            "name": "Fleet rule",
            "when": "object.label == 'person'",
            "severity": "low",
            "enabled": true,
        }] });
        let empty = serde_json::Value::Null;

        let refused = [
            (Method::POST, attach.as_str(), &empty),
            (Method::DELETE, detach.as_str(), &empty),
            (Method::POST, fleet_uri, &fleet),
        ];
        for (who, want) in [
            ("viewer", StatusCode::FORBIDDEN),
            ("superuser", StatusCode::UNAUTHORIZED),
        ] {
            let token = sign_role_jwt(SECRET, who);
            for (m, uri, body) in &refused {
                let res = app
                    .clone()
                    .oneshot(req(m.clone(), uri, &token, body))
                    .await
                    .unwrap();
                assert_eq!(res.status(), want, "{who} {m} {uri}");
            }
        }
        let operator = sign_role_jwt(SECRET, "operator");
        let res = app
            .clone()
            .oneshot(req(Method::POST, fleet_uri, &operator, &fleet))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "operator fleet apply");
        assert_eq!(
            store.list_camera_visual_prompt_ids(1).await.unwrap(),
            vec![attached],
            "a refused request changed the camera's visual prompts"
        );
        assert!(
            store.list_rules().await.unwrap().is_empty(),
            "a refused fleet apply wrote rules"
        );

        for (who, token, fleet_too) in [
            ("operator", operator, false),
            ("admin", sign_role_jwt(SECRET, "admin"), true),
            ("no-role", sign_admin_jwt(SECRET), true),
        ] {
            let mut steps = vec![
                (
                    Method::POST,
                    attach.as_str(),
                    &empty,
                    StatusCode::NO_CONTENT,
                ),
                (
                    Method::DELETE,
                    attach.as_str(),
                    &empty,
                    StatusCode::NO_CONTENT,
                ),
            ];
            if fleet_too {
                steps.push((Method::POST, fleet_uri, &fleet, StatusCode::OK));
            }
            for (m, uri, body, want) in steps {
                let res = app
                    .clone()
                    .oneshot(req(m.clone(), uri, &token, body))
                    .await
                    .unwrap();
                assert_eq!(res.status(), want, "{who} {m} {uri}");
            }
        }
    }

    /// The same owner rule for the other writes behind the admin gate (0.1.238
    /// field test): a viewer changes nothing, an operator runs the day-to-day
    /// devices (speakers, talk-down, visual prompts, discovery, reprobe), and
    /// an admin owns system configuration (storage, USB tier, delivery, OAuth,
    /// sshd restart). A viewer gets 403 at every route, with nothing written;
    /// an operator passes the device routes and gets 403 at the rest.
    #[tokio::test]
    async fn device_and_system_writes_refuse_a_viewer() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"device-system-role-secret";
        fn req(method: Method, uri: &str, token: &str, body: &serde_json::Value) -> Request<Body> {
            let mut r = Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(body.to_string()))
                .unwrap();
            r.extensions_mut().insert(ConnectInfo(remote_peer()));
            r
        }
        let (mut state, store, _dir, _reg, _bus) = build_test_state(Some(SECRET)).await;
        boot_inference(&mut state, nexus_config::ModelConfig::default(), &[]);
        // On, so the sshd restart's refusal is the role gate, not "disabled".
        state.remote_access = Arc::new(crate::remote_shell::RemoteAccess::new(
            nexus_config::RemoteAccessConfig::default(),
            true,
        ));
        let app = super::router(state);
        seed_onvif_camera(&store, 1, None).await;
        let res = app
            .clone()
            .oneshot(req(
                Method::POST,
                "/api/v1/admin/speakers",
                &sign_admin_jwt(SECRET),
                &serde_json::json!({ "name": "lobby", "host": "192.0.2.10" }),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "seed speaker");
        let seeded: serde_json::Value =
            serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap()).unwrap();
        let sp = seeded["id"].as_i64().expect("seeded speaker has an id");

        // `none` where an accepted body would dial a device or the network:
        // the handler refuses it, so only the role gate is under test there.
        let none = serde_json::Value::Null;
        let arming = serde_json::json!({ "armed": true });
        let session = uuid::Uuid::now_v7();
        let operator_routes = [
            (
                Method::POST,
                "/api/v1/admin/speakers".to_string(),
                serde_json::json!({ "name": "hall", "host": "192.0.2.11" }),
            ),
            (
                Method::PUT,
                format!("/api/v1/admin/speakers/{sp}"),
                serde_json::json!({ "name": "lobby", "host": "192.0.2.12" }),
            ),
            (
                Method::PUT,
                format!("/api/v1/admin/speakers/{sp}/cameras"),
                serde_json::json!({ "camera_ids": [1] }),
            ),
            (
                Method::PUT,
                format!("/api/v1/admin/speakers/{sp}/output"),
                serde_json::json!({ "volume": 70, "boost": false, "auto_max_per_hour": 6 }),
            ),
            (
                Method::PUT,
                format!("/api/v1/admin/speakers/{sp}/arming"),
                arming.clone(),
            ),
            (
                Method::POST,
                "/api/v1/admin/speakers/999/test".to_string(),
                none.clone(),
            ),
            (
                Method::PUT,
                "/api/v1/admin/cameras/1/talk-down".to_string(),
                serde_json::json!({ "speaker_id": sp }),
            ),
            (
                Method::POST,
                "/api/v1/admin/cameras/999/talk-down".to_string(),
                serde_json::json!({ "mode": "tone" }),
            ),
            (
                Method::POST,
                "/api/v1/admin/cameras/1/talk-down/stop".to_string(),
                none.clone(),
            ),
            (
                Method::POST,
                "/api/v1/admin/cameras/1/talk-down/volume".to_string(),
                serde_json::json!({ "volume": 50 }),
            ),
            (
                Method::PUT,
                "/api/v1/admin/cameras/1/talk-down/arming".to_string(),
                arming.clone(),
            ),
            (
                Method::PUT,
                "/api/v1/admin/talkdown/arming".to_string(),
                arming.clone(),
            ),
            (
                Method::POST,
                "/api/v1/admin/talkdown/tts/preview".to_string(),
                serde_json::json!({ "text": "hello", "voice": "x" }),
            ),
            (
                Method::POST,
                "/api/v1/admin/talkdown/tts/preview-upload".to_string(),
                none.clone(),
            ),
            (
                Method::DELETE,
                format!("/api/v1/admin/speakers/{sp}"),
                none.clone(),
            ),
            (
                Method::POST,
                "/api/v1/admin/visual-prompts".to_string(),
                none.clone(),
            ),
            (
                Method::DELETE,
                "/api/v1/admin/visual-prompts/999".to_string(),
                none.clone(),
            ),
            (
                Method::POST,
                "/api/v1/admin/discovery/onvif".to_string(),
                none.clone(),
            ),
            (
                Method::POST,
                "/api/v1/admin/discovery/scan".to_string(),
                none.clone(),
            ),
            (
                Method::POST,
                format!("/api/v1/admin/discovery/sessions/{session}/probe-rtsp"),
                none.clone(),
            ),
            (
                Method::POST,
                format!("/api/v1/admin/discovery/sessions/{session}/onvif-streams"),
                none.clone(),
            ),
            (
                Method::POST,
                format!("/api/v1/admin/discovery/sessions/{session}/cancel"),
                none.clone(),
            ),
            (
                Method::POST,
                "/api/v1/admin/cameras/reprobe".to_string(),
                serde_json::json!({ "camera_ids": [] }),
            ),
        ];
        let admin_routes = [
            (
                Method::PUT,
                "/api/v1/admin/storage/cold".to_string(),
                serde_json::json!({ "handle": null }),
            ),
            (
                Method::PUT,
                "/api/v1/admin/storage/backends/vault".to_string(),
                none.clone(),
            ),
            (
                Method::DELETE,
                "/api/v1/admin/storage/backends/vault".to_string(),
                none.clone(),
            ),
            (
                Method::PUT,
                "/api/v1/admin/runtime/usb_preferred".to_string(),
                serde_json::json!({ "label": null }),
            ),
            (
                Method::PUT,
                "/api/v1/admin/delivery".to_string(),
                serde_json::json!({ "enabled": false }),
            ),
            (
                Method::POST,
                "/api/v1/admin/oauth/gdrive/start".to_string(),
                none.clone(),
            ),
            (
                Method::POST,
                "/api/v1/admin/remote-access/restart-sshd".to_string(),
                none.clone(),
            ),
        ];

        let viewer = sign_role_jwt(SECRET, "viewer");
        let speakers = store.list_speakers().await.unwrap();
        let mut let_through = Vec::new();
        for (m, uri, body) in operator_routes.iter().chain(&admin_routes) {
            let res = app
                .clone()
                .oneshot(req(m.clone(), uri, &viewer, body))
                .await
                .unwrap();
            if res.status() != StatusCode::FORBIDDEN {
                let_through.push(format!("{m} {uri} -> {}", res.status()));
            }
        }
        assert!(
            let_through.is_empty(),
            "a viewer got through: {let_through:#?}"
        );
        assert_eq!(
            store.list_speakers().await.unwrap(),
            speakers,
            "a refused write changed the speakers"
        );

        let operator = sign_role_jwt(SECRET, "operator");
        for (m, uri, body) in &operator_routes {
            let status = app
                .clone()
                .oneshot(req(m.clone(), uri, &operator, body))
                .await
                .unwrap()
                .status();
            assert!(
                status != StatusCode::FORBIDDEN && status != StatusCode::UNAUTHORIZED,
                "operator {m} {uri} -> {status}"
            );
        }
        for (m, uri, body) in &admin_routes {
            let status = app
                .clone()
                .oneshot(req(m.clone(), uri, &operator, body))
                .await
                .unwrap()
                .status();
            assert_eq!(status, StatusCode::FORBIDDEN, "operator {m} {uri}");
        }
    }

    // ===============================================================
    // Phase 7.6 · Step 7.6.3 — ONVIF device-control admin routes
    // ===============================================================

    /// Sign an HS256 admin bearer that *also* carries a `role`
    /// claim, so the [`crate::auth::require_role::SessionContext`]
    /// extractor resolves a real non-admin role. The admin-auth
    /// middleware itself only validates `exp` + signature (it
    /// ignores `role`), so the token passes the gate and the
    /// fine-grained RBAC carve-out is exercised inside the handler.
    fn sign_role_jwt(secret: &[u8], role: &str) -> String {
        let exp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 60;
        let claims = serde_json::json!({ "exp": exp, "sub": "role-test", "role": role });
        jwt_encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(secret),
        )
        .unwrap()
    }

    /// A camera endpoint that is guaranteed-dead on the loopback
    /// (TCP discard port 9 is closed on the CI hosts), so any SOAP
    /// round-trip fails fast with connection-refused → `502`. Lets
    /// the RBAC + audit tests assert "passed the gate, then the
    /// device call failed" without standing up a fake ONVIF server.
    const DEAD_ONVIF: &str = "http://127.0.0.1:9/onvif/device_service";

    /// Insert a camera row, optionally with an ONVIF endpoint.
    async fn seed_onvif_camera(store: &Store, id: i64, onvif_endpoint: Option<&str>) {
        let cam = nexus_config::CameraConfig {
            id,
            name: format!("cam-{id}"),
            ingest: nexus_config::CameraIngest {
                url: "rtsp://127.0.0.1/stream".parse().unwrap(),
                analysis_url: None,
                enabled: true,
                max_fps: 0,
                codec: None,
            },
            detector: nexus_config::CameraDetector::default(),
            behavior: nexus_config::CameraBehavior::default(),
            onvif: nexus_config::CameraOnvif {
                endpoint: onvif_endpoint.map(|s| s.to_string()),
                username: Some("admin".into()),
                password: Some("secret".into()),
            },
            talk_down: Default::default(),
            zones: vec![],
        };
        store.upsert_camera(&cam).await.unwrap();
    }

    /// An ONVIF Media service with three H.264 profiles at one aspect
    /// ratio, each streaming from `rtsp://127.0.0.1:554/<token>`. The
    /// `stream` profile is the main stream of a camera seeded by
    /// [`seed_onvif_camera`]. Every other request (the OSD read) fails,
    /// which the probes tolerate.
    async fn serve_onvif_media_stub() -> SocketAddr {
        use axum::response::IntoResponse;
        const PROFILES: [(&str, u32, u32); 3] = [
            ("stream", 1920, 1080),
            ("sub", 640, 360),
            ("third", 1280, 720),
        ];
        async fn stub(body: String) -> axum::response::Response {
            if body.contains("GetProfiles") {
                let profiles: String = PROFILES
                    .iter()
                    .map(|(token, w, h)| {
                        format!(
                            r#"<trt:Profiles token="{token}"><tt:Name>{token}</tt:Name><tt:VideoEncoderConfiguration token="enc-{token}"><tt:Encoding>H264</tt:Encoding><tt:Resolution><tt:Width>{w}</tt:Width><tt:Height>{h}</tt:Height></tt:Resolution></tt:VideoEncoderConfiguration></trt:Profiles>"#
                        )
                    })
                    .collect();
                let soap = format!(
                    r#"<?xml version="1.0"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:trt="http://www.onvif.org/ver10/media/wsdl" xmlns:tt="http://www.onvif.org/ver10/schema"><s:Body><trt:GetProfilesResponse>{profiles}</trt:GetProfilesResponse></s:Body></s:Envelope>"#
                );
                return (StatusCode::OK, soap).into_response();
            }
            if let Some((token, _, _)) = PROFILES
                .iter()
                .find(|(t, _, _)| body.contains(&format!("ProfileToken>{t}</")))
            {
                let soap = format!(
                    r#"<?xml version="1.0"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:trt="http://www.onvif.org/ver10/media/wsdl" xmlns:tt="http://www.onvif.org/ver10/schema"><s:Body><trt:GetStreamUriResponse><trt:MediaUri><tt:Uri>rtsp://127.0.0.1:554/{token}</tt:Uri></trt:MediaUri></trt:GetStreamUriResponse></s:Body></s:Envelope>"#
                );
                return (StatusCode::OK, soap).into_response();
            }
            (StatusCode::INTERNAL_SERVER_ERROR, "unsupported").into_response()
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = axum::Router::new().fallback(stub);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        addr
    }

    /// An engine whose default detector is 1024 px wide: a camera with no
    /// model override analyses a 1024x576 frame, which the 640x360 profile
    /// does not cover and the 1280x720 one does.
    fn wide_default_model() -> nexus_config::ModelConfig {
        nexus_config::ModelConfig {
            input_width: 1024,
            input_height: 576,
            ..Default::default()
        }
    }

    /// Discovery ranks a probed camera's substreams against the frame the
    /// camera will analyse at once created, which is the engine's default
    /// detector width, not a fixed 512 px.
    #[tokio::test]
    async fn discovery_ranks_substreams_against_the_engines_default_detector_width() {
        use axum::body::to_bytes;
        let onvif = serve_onvif_media_stub().await;
        let (app, _store, _dir, _reg, _bus) =
            build_test_router_with_model(None, wide_default_model()).await;
        let mut req = Request::builder()
            .method(Method::POST)
            .uri(format!(
                "/api/v1/admin/discovery/sessions/{}/onvif-streams",
                uuid::Uuid::now_v7()
            ))
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({
                    "xaddr": format!("http://{onvif}/onvif/device_service"),
                    "username": "admin",
                    "password": "secret",
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let v: serde_json::Value =
            serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(v["recommended_main_token"], "stream", "{v}");
        assert_eq!(
            v["recommended_analysis_token"], "third",
            "the smallest profile covering a 1024x576 frame: {v}"
        );
        assert_eq!(v.get("analysis_below_detector_input"), None, "{v}");
    }

    /// The reprobe ranks an existing camera's substreams the same way: a
    /// camera with no model override against the engine's default width.
    #[tokio::test]
    async fn reprobe_ranks_substreams_against_the_engines_default_detector_width() {
        use axum::body::to_bytes;
        let onvif = serve_onvif_media_stub().await;
        let (app, store, _dir, _reg, _bus) =
            build_test_router_with_model(None, wide_default_model()).await;
        seed_onvif_camera(
            &store,
            1,
            Some(&format!("http://{onvif}/onvif/device_service")),
        )
        .await;
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/cameras/reprobe")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let v: serde_json::Value =
            serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap()).unwrap();
        let proposed = v[0]["proposed"].as_str().unwrap_or_default();
        assert!(
            proposed.ends_with("/third"),
            "the smallest profile covering a 1024x576 frame: {v}"
        );
        assert_eq!(v[0].get("below_detector_input"), None, "{v}");
    }

    /// SPEC-093 — the reprobe resolves a camera's long-distance mode with the
    /// engine's active model kind: under an `ensemble` default a stored-on
    /// mode is not in effect, so the camera still ranks against its 1024 px
    /// detector frame rather than the mode's 1536 px one.
    #[tokio::test]
    async fn reprobe_resolves_long_distance_mode_with_the_active_model_kind() {
        use axum::body::to_bytes;
        let onvif = serve_onvif_media_stub().await;
        let model = nexus_config::ModelConfig {
            kind: "ensemble".into(),
            ..wide_default_model()
        };
        let (app, store, _dir, _reg, _bus) = build_test_router_with_model(None, model).await;
        seed_onvif_camera(
            &store,
            1,
            Some(&format!("http://{onvif}/onvif/device_service")),
        )
        .await;
        let mut cam = store.list_cameras().await.unwrap().remove(0);
        cam.behavior.long_distance_mode = true;
        store.upsert_camera(&cam).await.unwrap();
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/cameras/reprobe")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let v: serde_json::Value =
            serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap()).unwrap();
        let proposed = v[0]["proposed"].as_str().unwrap_or_default();
        assert!(
            proposed.ends_with("/third"),
            "the smallest profile covering a 1024x576 frame: {v}"
        );
    }

    /// An operator may not touch the imaging surface — that's
    /// admin-only. RBAC rejects *before* any camera load or network
    /// call, so this returns `403` instantly with no ONVIF endpoint
    /// even configured.
    #[tokio::test]
    async fn device_control_operator_rejected_from_imaging() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"devctl-op-imaging-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_role_jwt(SECRET, "operator");
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/cameras/1/imaging")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({ "video_source_token": "vsc0", "settings": {} }).to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        let _ = to_bytes(res.into_body(), usize::MAX).await;
    }

    /// An admin clears RBAC on the imaging surface; with a dead
    /// ONVIF endpoint the SOAP write then fails, surfacing as `502`
    /// (definitively *not* `403`).
    #[tokio::test]
    async fn device_control_admin_allowed_on_imaging() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"devctl-admin-imaging-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_onvif_camera(&store, 7, Some(DEAD_ONVIF)).await;
        let token = sign_admin_jwt(SECRET); // legacy admin (no role) → Admin
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/cameras/7/imaging")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({ "video_source_token": "vsc0", "settings": {} }).to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
        let _ = to_bytes(res.into_body(), usize::MAX).await;
    }

    /// SPEC-090 — a Media1 camera with a 2592x1520/4096 kbps main encoder
    /// (`VE_main`, profile `Profile_1`) and a 1280x720/2048 kbps sub encoder
    /// (`VE_sub`) shared by `Profile_2` and `Profile_3`. Options differ per
    /// configuration token (no token: a generic 8192 kbps cap). Records
    /// every SOAP body; `reject_set` faults `SetVideoEncoderConfiguration`.
    async fn serve_encoder_stub(
        reject_set: bool,
    ) -> (SocketAddr, Arc<std::sync::Mutex<Vec<String>>>) {
        use axum::response::IntoResponse;
        fn soap(inner: &str) -> String {
            format!(
                r#"<?xml version="1.0"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:trt="http://www.onvif.org/ver10/media/wsdl" xmlns:tt="http://www.onvif.org/ver10/schema"><s:Body>{inner}</s:Body></s:Envelope>"#
            )
        }
        fn options(res: &[(u32, u32)], bitrate_max: u32) -> String {
            let res: String = res
                .iter()
                .map(|(w, h)| format!("<tt:ResolutionsAvailable><tt:Width>{w}</tt:Width><tt:Height>{h}</tt:Height></tt:ResolutionsAvailable>"))
                .collect();
            soap(&format!(
                "<trt:GetVideoEncoderConfigurationOptionsResponse><trt:Options><tt:H264>{res}<tt:GovLengthRange><tt:Min>1</tt:Min><tt:Max>200</tt:Max></tt:GovLengthRange><tt:FrameRateRange><tt:Min>1</tt:Min><tt:Max>25</tt:Max></tt:FrameRateRange></tt:H264><tt:Extension><tt:H264><tt:BitrateRange><tt:Min>32</tt:Min><tt:Max>{bitrate_max}</tt:Max></tt:BitrateRange></tt:H264></tt:Extension></trt:Options></trt:GetVideoEncoderConfigurationOptionsResponse>"
            ))
        }
        fn config(token: &str, w: u32, h: u32, fps: u32, kbps: u32, gov: u32) -> String {
            format!(
                "<trt:Configurations token=\"{token}\"><tt:Name>{token}</tt:Name><tt:UseCount>1</tt:UseCount><tt:Encoding>H264</tt:Encoding><tt:Resolution><tt:Width>{w}</tt:Width><tt:Height>{h}</tt:Height></tt:Resolution><tt:Quality>5</tt:Quality><tt:RateControl><tt:FrameRateLimit>{fps}</tt:FrameRateLimit><tt:EncodingInterval>1</tt:EncodingInterval><tt:BitrateLimit>{kbps}</tt:BitrateLimit></tt:RateControl><tt:H264><tt:GovLength>{gov}</tt:GovLength><tt:H264Profile>Main</tt:H264Profile></tt:H264></trt:Configurations>"
            )
        }
        const PROFILES: [(&str, &str, u32); 3] = [
            ("Profile_1", "VE_main", 101),
            ("Profile_2", "VE_sub", 102),
            ("Profile_3", "VE_sub", 103),
        ];
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = seen.clone();
        let stub = move |body: String| {
            log.lock().unwrap().push(body.clone());
            async move {
                if body.contains("GetVideoEncoderConfigurationOptions") {
                    let xml = if body.contains("ConfigurationToken>VE_sub<") {
                        options(&[(1280, 720), (640, 360)], 4096)
                    } else if body.contains("ConfigurationToken>VE_main<") {
                        options(&[(2592, 1520), (1920, 1080)], 16384)
                    } else {
                        options(&[(2592, 1520), (1280, 720)], 8192)
                    };
                    return (StatusCode::OK, xml).into_response();
                }
                if body.contains("GetVideoEncoderConfigurations") {
                    let xml = soap(&format!(
                        "<trt:GetVideoEncoderConfigurationsResponse>{}{}</trt:GetVideoEncoderConfigurationsResponse>",
                        config("VE_main", 2592, 1520, 20, 4096, 40),
                        config("VE_sub", 1280, 720, 15, 2048, 30),
                    ));
                    return (StatusCode::OK, xml).into_response();
                }
                if body.contains("GetProfiles") {
                    let profiles: String = PROFILES
                        .iter()
                        .map(|(p, ve, _)| format!("<trt:Profiles token=\"{p}\"><tt:Name>{p}</tt:Name><tt:VideoEncoderConfiguration token=\"{ve}\"><tt:Encoding>H264</tt:Encoding></tt:VideoEncoderConfiguration></trt:Profiles>"))
                        .collect();
                    let xml = soap(&format!(
                        "<trt:GetProfilesResponse>{profiles}</trt:GetProfilesResponse>"
                    ));
                    return (StatusCode::OK, xml).into_response();
                }
                if let Some((_, _, ch)) = PROFILES
                    .iter()
                    .find(|(p, _, _)| body.contains(&format!("ProfileToken>{p}<")))
                {
                    let xml = soap(&format!(
                        "<trt:GetStreamUriResponse><trt:MediaUri><tt:Uri>rtsp://192.168.1.64:554/Streaming/Channels/{ch}</tt:Uri></trt:MediaUri></trt:GetStreamUriResponse>"
                    ));
                    return (StatusCode::OK, xml).into_response();
                }
                if body.contains("SetVideoEncoderConfiguration") && !reject_set {
                    let xml = soap("<trt:SetVideoEncoderConfigurationResponse/>");
                    return (StatusCode::OK, xml).into_response();
                }
                (StatusCode::INTERNAL_SERVER_ERROR, "rejected").into_response()
            }
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = axum::Router::new().fallback(stub);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service()).await;
        });
        (addr, seen)
    }

    /// A camera whose stored recording URL (credentials, implicit port)
    /// is `VE_sub`'s `Profile_2` stream on the [`serve_encoder_stub`].
    async fn seed_encoder_camera(store: &Store, id: i64, onvif: SocketAddr) {
        let cam = nexus_config::CameraConfig {
            id,
            name: format!("cam-{id}"),
            ingest: nexus_config::CameraIngest {
                url: "rtsp://admin:secret@192.168.1.64/Streaming/Channels/102"
                    .parse()
                    .unwrap(),
                analysis_url: Some(
                    "rtsp://admin:secret@192.168.1.64/Streaming/Channels/103"
                        .parse()
                        .unwrap(),
                ),
                enabled: true,
                max_fps: 0,
                codec: None,
            },
            detector: nexus_config::CameraDetector::default(),
            behavior: nexus_config::CameraBehavior::default(),
            onvif: nexus_config::CameraOnvif {
                endpoint: Some(format!("http://{onvif}/onvif/device_service")),
                username: Some("admin".into()),
                password: Some("secret".into()),
            },
            talk_down: Default::default(),
            zones: vec![],
        };
        store.upsert_camera(&cam).await.unwrap();
    }

    async fn encoder_call(
        app: &axum::Router,
        token: &str,
        method: Method,
        uri: &str,
        body: Option<serde_json::Value>,
    ) -> (StatusCode, String) {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("authorization", format!("Bearer {token}"));
        let mut req = match body {
            Some(b) => {
                builder = builder.header("content-type", "application/json");
                builder.body(Body::from(b.to_string())).unwrap()
            }
            None => builder.body(Body::empty()).unwrap(),
        };
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    /// SPEC-090 D-6 — the encoder GET says which configuration feeds the
    /// recording stream (not the analysis substream), lists every profile
    /// sharing it, and carries no stream URI or credential.
    #[tokio::test]
    async fn encoder_get_reports_which_configuration_feeds_recording() {
        const SECRET: &[u8] = b"encoder-bindings-secret";
        let (onvif, _seen) = serve_encoder_stub(false).await;
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_encoder_camera(&store, 31, onvif).await;
        let token = sign_admin_jwt(SECRET);
        let (status, body) = encoder_call(
            &app,
            &token,
            Method::GET,
            "/api/v1/admin/cameras/31/encoder",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            v["bindings"],
            serde_json::json!([
                { "configuration_token": "VE_main", "profile_tokens": ["Profile_1"], "used_for_recording": false },
                { "configuration_token": "VE_sub", "profile_tokens": ["Profile_2", "Profile_3"], "used_for_recording": true },
            ]),
            "{v}"
        );
        assert_eq!(v["bindings_reason"], serde_json::Value::Null, "{v}");
        assert_eq!(v["configs"].as_array().map(Vec::len), Some(2), "{v}");
        // Default (no token) options stay today's generic read.
        assert_eq!(v["options"]["bitrate_range"]["max"], 8192, "{v}");
        assert!(
            !body.contains("rtsp"),
            "no stream URI leaves the edge: {body}"
        );
        assert!(
            !body.contains("secret"),
            "no credential leaves the edge: {body}"
        );
    }

    /// `?configuration_token=` selects whose options come back; a token
    /// the camera does not list is a `400`, not a silent fallback.
    #[tokio::test]
    async fn encoder_get_returns_options_for_the_selected_configuration() {
        const SECRET: &[u8] = b"encoder-options-secret";
        let (onvif, _seen) = serve_encoder_stub(false).await;
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_encoder_camera(&store, 32, onvif).await;
        let token = sign_admin_jwt(SECRET);
        let (status, body) = encoder_call(
            &app,
            &token,
            Method::GET,
            "/api/v1/admin/cameras/32/encoder?configuration_token=VE_sub",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["options"]["bitrate_range"]["max"], 4096, "{v}");
        assert_eq!(
            v["options"]["resolutions"],
            serde_json::json!([[1280, 720], [640, 360]]),
            "{v}"
        );
        let (status, body) = encoder_call(
            &app,
            &token,
            Method::GET,
            "/api/v1/admin/cameras/32/encoder?configuration_token=VE_nope",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }

    fn sub_config_json(bitrate: u32) -> serde_json::Value {
        serde_json::json!({
            "token": "VE_sub", "name": "VE_sub", "use_count": 1, "encoding": "H264",
            "width": 1280, "height": 720, "quality": 5.0, "frame_rate_limit": 15,
            "encoding_interval": 1, "bitrate_limit": bitrate, "gov_length": 30,
            "profile": "Main"
        })
    }

    fn set_bodies(seen: &std::sync::Mutex<Vec<String>>) -> Vec<String> {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|b| b.contains("SetVideoEncoderConfiguration"))
            .cloned()
            .collect()
    }

    /// The PUT validates against the *selected* configuration before any
    /// write: an unknown token, or a bitrate `VE_main`'s (and the generic)
    /// options allow but `VE_sub`'s do not, is a `400` with no SOAP write.
    #[tokio::test]
    async fn encoder_put_rejects_unknown_token_and_out_of_range_values_without_writing() {
        const SECRET: &[u8] = b"encoder-put-validate-secret";
        let (onvif, seen) = serve_encoder_stub(false).await;
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_encoder_camera(&store, 33, onvif).await;
        let token = sign_admin_jwt(SECRET);
        let mut unknown = sub_config_json(1536);
        unknown["token"] = "VE_nope".into();
        for config in [unknown, sub_config_json(8000)] {
            let (status, body) = encoder_call(
                &app,
                &token,
                Method::PUT,
                "/api/v1/admin/cameras/33/encoder",
                Some(serde_json::json!({ "config": config, "force_persistence": true })),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{config}: {body}");
        }
        assert!(
            set_bodies(&seen).is_empty(),
            "no write may reach the camera"
        );
    }

    /// A valid PUT writes only the selected token, keeps the untouched
    /// fields, forwards `force_persistence` as sent, and audits success.
    #[tokio::test]
    async fn encoder_put_writes_only_the_selected_configuration_with_explicit_persistence() {
        const SECRET: &[u8] = b"encoder-put-write-secret";
        let (onvif, seen) = serve_encoder_stub(false).await;
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_encoder_camera(&store, 34, onvif).await;
        let token = sign_admin_jwt(SECRET);
        let (status, body) = encoder_call(
            &app,
            &token,
            Method::PUT,
            "/api/v1/admin/cameras/34/encoder",
            Some(serde_json::json!({ "config": sub_config_json(1536), "force_persistence": true })),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        let sets = set_bodies(&seen);
        assert_eq!(sets.len(), 1, "{sets:?}");
        let set = &sets[0];
        assert!(set.contains("token=\"VE_sub\""), "{set}");
        assert!(!set.contains("VE_main"), "{set}");
        assert!(
            set.contains("<tt:BitrateLimit>1536</tt:BitrateLimit>"),
            "{set}"
        );
        assert!(
            set.contains("<tt:Width>1280</tt:Width><tt:Height>720</tt:Height>"),
            "{set}"
        );
        assert!(
            set.contains("<tt:FrameRateLimit>15</tt:FrameRateLimit>"),
            "{set}"
        );
        assert!(set.contains("<tt:GovLength>30</tt:GovLength>"), "{set}");
        assert!(set.contains("<tt:Encoding>H264</tt:Encoding>"), "{set}");
        assert!(
            set.contains("<trt:ForcePersistence>true</trt:ForcePersistence>"),
            "{set}"
        );
        let rows = store
            .list_audit_for_resource("camera", "34", 10)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|e| e.action == "camera.onvif.encoder.set")
            .expect("expected a camera.onvif.encoder.set audit row");
        assert!(matches!(
            row.outcome,
            nexus_store::audit::AuditOutcome::Success
        ));
    }

    /// A camera that rejects the write surfaces as `502` and a Failure
    /// audit row — never a false success.
    #[tokio::test]
    async fn encoder_put_reports_camera_rejection() {
        const SECRET: &[u8] = b"encoder-put-reject-secret";
        let (onvif, seen) = serve_encoder_stub(true).await;
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_encoder_camera(&store, 35, onvif).await;
        let token = sign_admin_jwt(SECRET);
        let (status, body) = encoder_call(
            &app,
            &token,
            Method::PUT,
            "/api/v1/admin/cameras/35/encoder",
            Some(
                serde_json::json!({ "config": sub_config_json(1536), "force_persistence": false }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
        assert_eq!(set_bodies(&seen).len(), 1);
        let rows = store
            .list_audit_for_resource("camera", "35", 10)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|e| e.action == "camera.onvif.encoder.set")
            .expect("expected a camera.onvif.encoder.set audit row");
        assert!(matches!(
            row.outcome,
            nexus_store::audit::AuditOutcome::Failure
        ));
    }

    /// The encoder surface stays admin-only: an operator's GET and PUT
    /// are `403` before any camera call.
    #[tokio::test]
    async fn encoder_operator_rejected_before_any_camera_call() {
        const SECRET: &[u8] = b"encoder-operator-secret";
        let (onvif, seen) = serve_encoder_stub(false).await;
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_encoder_camera(&store, 36, onvif).await;
        let token = sign_role_jwt(SECRET, "operator");
        let (status, _) = encoder_call(
            &app,
            &token,
            Method::GET,
            "/api/v1/admin/cameras/36/encoder?configuration_token=VE_sub",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, _) = encoder_call(
            &app,
            &token,
            Method::PUT,
            "/api/v1/admin/cameras/36/encoder",
            Some(serde_json::json!({ "config": sub_config_json(1536), "force_persistence": true })),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(seen.lock().unwrap().is_empty(), "no SOAP call before RBAC");
    }

    /// `/speakers` is operator-readable (talk-down is an operator
    /// action, like PTZ) and returns the stored talk-down capability.
    /// With no ONVIF endpoint the live `GetAudioOutputs` probe is
    /// skipped, so the response comes back instantly with
    /// `audio_outputs: null` and the default (empty) `talk_down` block.
    #[tokio::test]
    async fn device_control_speakers_returns_capability() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"devctl-speakers-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_onvif_camera(&store, 8, None).await;
        let token = sign_role_jwt(SECRET, "operator");
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/cameras/8/speakers")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(v.get("talk_down").is_some(), "response has talk_down: {v}");
        assert!(
            v["audio_outputs"].is_null(),
            "no endpoint → null audio_outputs: {v}"
        );
    }

    /// An operator *can* jog PTZ — the carve-out's whole point. The
    /// command passes RBAC and reaches the (dead) device, so the
    /// result is `502`, never `403`.
    #[tokio::test]
    async fn device_control_operator_can_jog_ptz() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"devctl-op-ptz-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_onvif_camera(&store, 3, Some(DEAD_ONVIF)).await;
        let token = sign_role_jwt(SECRET, "operator");
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/cameras/3/ptz")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({
                    "action": "move",
                    "profile_token": "Profile_1",
                    "velocity": { "pan": 0.5, "tilt": 0.0, "zoom": 0.0 }
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_ne!(res.status(), StatusCode::FORBIDDEN);
        assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
        let _ = to_bytes(res.into_body(), usize::MAX).await;
    }

    /// A camera with no ONVIF endpoint configured is a `400` (the
    /// operator hasn't filled in the device-control fields), not a
    /// `502` or a panic. RBAC (admin satisfies the operator-level
    /// `ptz/nodes` read) clears first, then the lookup fails.
    #[tokio::test]
    async fn device_control_missing_endpoint_returns_400() {
        const SECRET: &[u8] = b"devctl-noendpoint-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_onvif_camera(&store, 5, None).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/cameras/5/ptz/nodes")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    /// Every *mutating* device-control action lands an edge-side
    /// `audit_log` row. A failed PTZ jog records the attempt with
    /// outcome `Failure` so the operator still sees who poked the
    /// camera even when the SOAP call didn't land.
    #[tokio::test]
    async fn device_control_ptz_move_audits() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"devctl-audit-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_onvif_camera(&store, 9, Some(DEAD_ONVIF)).await;
        let token = sign_role_jwt(SECRET, "operator");
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/cameras/9/ptz")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({
                    "action": "move",
                    "profile_token": "Profile_1",
                    "velocity": { "pan": -0.3, "tilt": 0.2, "zoom": 0.0 }
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
        let _ = to_bytes(res.into_body(), usize::MAX).await;

        // `audit_admin_action` awaits the insert inline, so the row
        // is durable by the time the response returns.
        let rows = store
            .list_audit_for_resource("camera", "9", 10)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|e| e.action == "camera.onvif.ptz.move")
            .expect("expected a camera.onvif.ptz.move audit row");
        assert!(matches!(
            row.outcome,
            nexus_store::audit::AuditOutcome::Failure
        ));
    }

    /// Phase 7.6.6 — a syntactically-valid LAN target that the edge has
    /// never discovered (no configured camera, no recent scan) is
    /// rejected with `403` by the SSRF/allowlist guard, and the refusal
    /// lands an audit row with outcome `Denied`. The proxy never opens a
    /// socket to the target.
    #[tokio::test]
    async fn lan_proxy_rejects_non_allowlisted_target() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"lan-proxy-allowlist-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/proxy")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({
                    "target": "http://192.168.77.77/cgi-bin/snapshot",
                    "method": "GET"
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        let _ = to_bytes(res.into_body(), usize::MAX).await;

        let rows = store
            .list_audit_for_resource("lan_device", "192.168.77.77:80", 10)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|e| e.action == "lan_proxy.request")
            .expect("expected a lan_proxy.request audit row");
        assert!(matches!(
            row.outcome,
            nexus_store::audit::AuditOutcome::Denied
        ));
    }

    /// Phase 7.6.6 / REPO_BOUNDARY R5c §1 — a device credential the
    /// operator supplies for the LAN target (in the proxied headers or
    /// body) MUST NOT land in any audit row. The audit detail records
    /// the method only. Assert the secret appears in neither the
    /// `before_json` nor the `after_json` of any `lan_device` row.
    #[tokio::test]
    async fn lan_proxy_does_not_log_target_credentials() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"lan-proxy-noleak-secret";
        const DEVICE_CRED: &str = "SUPERSECRET-device-cred-1337";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/proxy")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({
                    "target": "http://192.168.66.66/api/login",
                    "method": "POST",
                    "headers": { "authorization": format!("Basic {DEVICE_CRED}") },
                    "body": format!("password={DEVICE_CRED}")
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        // Non-allowlisted → denied before any socket opens.
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        let _ = to_bytes(res.into_body(), usize::MAX).await;

        let rows = store
            .list_audit_for_resource("lan_device", "192.168.66.66:80", 10)
            .await
            .unwrap();
        assert!(
            !rows.is_empty(),
            "expected at least one lan_device audit row"
        );
        for row in &rows {
            let before = row.before_json.as_deref().unwrap_or("");
            let after = row.after_json.as_deref().unwrap_or("");
            assert!(
                !before.contains(DEVICE_CRED) && !after.contains(DEVICE_CRED),
                "device credential leaked into audit row: before={before:?} after={after:?}"
            );
        }
    }

    /// Phase 7.6.8 — the firmware upgrade is owner-only at the cloud;
    /// the edge enforces its top tier (`Admin`). An operator bearer is
    /// rejected with `403` *before* any camera load or network call,
    /// so no ONVIF endpoint even needs to be configured.
    #[tokio::test]
    async fn firmware_upgrade_rejects_operator() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"firmware-operator-gate-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_role_jwt(SECRET, "operator");
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/cameras/1/firmware:upgrade")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({
                    "sas_get_url": "http://127.0.0.1:9/fw",
                    "sha256": "00",
                    "expected_make": "Acme",
                    "expected_model": "X"
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        let _ = to_bytes(res.into_body(), usize::MAX).await;
    }

    /// Phase 7.6.8 — a failed firmware download lands an audit row,
    /// but the cloud-minted Read SAS (a bearer credential) MUST NOT
    /// appear in it. The blob is pulled from a closed port → the
    /// download errors with the URL stripped, so neither the audit
    /// detail nor any other column echoes the SAS signature.
    #[tokio::test]
    async fn firmware_upgrade_does_not_leak_sas_credential() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"firmware-noleak-secret";
        const SAS_SIG: &str = "SUPERSECRET-sas-signature-9f3";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        seed_onvif_camera(&store, 12, Some(DEAD_ONVIF)).await;
        let token = sign_admin_jwt(SECRET);
        // Port 9 is closed → the download fails at connect, the path
        // where reqwest would otherwise embed the URL in its error.
        let sas = format!("http://127.0.0.1:9/firmware.bin?sv=2024-08-04&sig={SAS_SIG}");
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/cameras/12/firmware:upgrade")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({
                    "sas_get_url": sas,
                    "sha256": "00",
                    "expected_make": "Acme",
                    "expected_model": "X"
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
        let _ = to_bytes(res.into_body(), usize::MAX).await;

        let rows = store
            .list_audit_for_resource("camera", "12", 10)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|e| e.action == "camera.onvif.firmware.upgrade")
            .expect("expected a camera.onvif.firmware.upgrade audit row");
        assert!(matches!(
            row.outcome,
            nexus_store::audit::AuditOutcome::Failure
        ));
        for row in &rows {
            let before = row.before_json.as_deref().unwrap_or("");
            let after = row.after_json.as_deref().unwrap_or("");
            assert!(
                !before.contains(SAS_SIG) && !after.contains(SAS_SIG),
                "SAS credential leaked into audit row: before={before:?} after={after:?}"
            );
        }
    }

    /// Phase 7.6.9 — the dangerous network write is owner-only at the
    /// cloud; the edge enforces its top tier (`Admin`). An operator
    /// bearer is rejected with `403` before any camera load or network
    /// call, so no ONVIF endpoint even needs to be configured.
    #[tokio::test]
    async fn network_interface_put_rejects_operator() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"network-operator-gate-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_role_jwt(SECRET, "operator");
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/cameras/1/network/interface")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({
                    "interface": { "token": "eth0", "dhcp": false, "address": "10.9.9.9", "prefix_length": 24 },
                    "new_endpoint_host": "10.9.9.9"
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        let _ = to_bytes(res.into_body(), usize::MAX).await;
    }

    /// Phase 7.6.9 — a dangerous IP change applies to the camera,
    /// rewrites the stored `ingest.url` + `onvif_endpoint` to the new
    /// address in lockstep, then re-probes. When the camera does not
    /// answer at its new address the handler **fails loud** (`502` +
    /// a `Failure` audit row) rather than reporting a false success —
    /// there is no transactional ONVIF revert. The lockstep rewrite
    /// still lands (the edge must keep pointing at wherever the camera
    /// now is). A stub ONVIF endpoint answers `SetNetworkInterfaces`
    /// with `200` + `RebootNeeded` but `500`s the `GetSystemDateAndTime`
    /// re-probe so the camera looks unreachable at its new address.
    #[tokio::test]
    async fn network_dangerous_write_rewrites_endpoint_and_fails_loud_when_unreachable() {
        use axum::body::to_bytes;
        use axum::response::IntoResponse;

        async fn onvif_stub(body: String) -> axum::response::Response {
            if body.contains("GetSystemDateAndTime") {
                return (StatusCode::INTERNAL_SERVER_ERROR, "down").into_response();
            }
            if body.contains("SetNetworkInterfaces") {
                let soap = r#"<?xml version="1.0"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:tds="http://www.onvif.org/ver10/device/wsdl"><s:Body><tds:SetNetworkInterfacesResponse><tds:RebootNeeded>false</tds:RebootNeeded></tds:SetNetworkInterfacesResponse></s:Body></s:Envelope>"#;
                return (StatusCode::OK, soap).into_response();
            }
            (StatusCode::OK, "<ok/>").into_response()
        }

        let stub = axum::Router::new().fallback(onvif_stub);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, stub.into_make_service()).await;
        });

        const SECRET: &[u8] = b"network-failloud-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        // Camera ingest starts at a DIFFERENT host (so the rewrite to
        // the new host is observable); the ONVIF endpoint is the stub.
        let cam = nexus_config::CameraConfig {
            id: 21,
            name: "cam-21".into(),
            ingest: nexus_config::CameraIngest {
                url: "rtsp://192.168.50.50:554/stream".parse().unwrap(),
                analysis_url: None,
                enabled: true,
                max_fps: 0,
                codec: None,
            },
            detector: nexus_config::CameraDetector::default(),
            behavior: nexus_config::CameraBehavior::default(),
            onvif: nexus_config::CameraOnvif {
                endpoint: Some(format!("http://{addr}/onvif/device_service")),
                username: Some("admin".into()),
                password: Some("secret".into()),
            },
            talk_down: Default::default(),
            zones: vec![],
        };
        store.upsert_camera(&cam).await.unwrap();

        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/cameras/21/network/interface")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({
                    "interface": { "token": "eth0", "dhcp": false, "address": "192.168.50.77", "prefix_length": 24 },
                    "new_endpoint_host": "127.0.0.1"
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
        let _ = to_bytes(res.into_body(), usize::MAX).await;

        // Lockstep rewrite landed: ingest host moved to the new address.
        let after = store
            .list_cameras()
            .await
            .unwrap()
            .into_iter()
            .find(|c| c.id == 21)
            .unwrap();
        assert_eq!(after.ingest.url.host_str(), Some("127.0.0.1"));
        assert!(after
            .onvif
            .endpoint
            .as_deref()
            .unwrap()
            .contains("127.0.0.1"));

        // The loud failure is recorded as a Failure audit row.
        let rows = store
            .list_audit_for_resource("camera", "21", 10)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|e| e.action == "camera.onvif.network.interface")
            .expect("expected a camera.onvif.network.interface audit row");
        assert!(matches!(
            row.outcome,
            nexus_store::audit::AuditOutcome::Failure
        ));
    }

    /// SPEC-088 — a camera edit (new ONVIF credentials and endpoint path)
    /// that lands after the dangerous write first loads the camera but
    /// before its lockstep persist is kept, host-rewritten, by that
    /// persist; the re-probe must then use the persisted camera, not the
    /// stale first load. The stub makes that edit while answering
    /// `SetNetworkInterfaces`, and answers the `GetSystemDateAndTime`
    /// re-probe only at the new path with a WS-Security digest of the new
    /// credentials — a probe built from the first load gets `401`s, `502`.
    #[tokio::test]
    async fn network_dangerous_write_reprobes_with_the_persisted_camera() {
        use axum::extract::State;
        use axum::response::IntoResponse;
        use base64::Engine as _;

        fn between<'a>(s: &'a str, open: &str, close: &str) -> &'a str {
            s.split_once(open)
                .and_then(|(_, rest)| rest.split_once(close))
                .map_or("", |(v, _)| v)
        }

        async fn onvif_stub(
            State((store, edited)): State<(Arc<Store>, nexus_config::CameraConfig)>,
            uri: axum::http::Uri,
            body: String,
        ) -> axum::response::Response {
            if body.contains("SetNetworkInterfaces") {
                store.upsert_camera(&edited).await.unwrap();
                let soap = r#"<?xml version="1.0"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:tds="http://www.onvif.org/ver10/device/wsdl"><s:Body><tds:SetNetworkInterfacesResponse><tds:RebootNeeded>false</tds:RebootNeeded></tds:SetNetworkInterfacesResponse></s:Body></s:Envelope>"#;
                return (StatusCode::OK, soap).into_response();
            }
            if body.contains("GetSystemDateAndTime") {
                let nonce = base64::engine::general_purpose::STANDARD
                    .decode(between(&body, "Base64Binary\">", "</wsse:Nonce>"))
                    .unwrap_or_default();
                let created = between(&body, "<wsu:Created>", "</wsu:Created>");
                let digest = crate::discovery::onvif_soap::compute_password_digest(
                    &nonce,
                    created,
                    edited.onvif.password.as_deref().unwrap(),
                );
                let accepted = uri.path() == "/onvif/v2/device_service"
                    && between(&body, "<wsse:Username>", "</wsse:Username>") == "admin2"
                    && between(&body, "PasswordDigest\">", "</wsse:Password>") == digest;
                if !accepted {
                    return (StatusCode::UNAUTHORIZED, "stale path or credentials").into_response();
                }
            }
            (StatusCode::OK, "<ok/>").into_response()
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        const SECRET: &[u8] = b"network-reprobe-persisted-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let cam = nexus_config::CameraConfig {
            id: 22,
            name: "cam-22".into(),
            ingest: nexus_config::CameraIngest {
                url: "rtsp://192.168.50.50:554/stream".parse().unwrap(),
                analysis_url: None,
                enabled: true,
                max_fps: 0,
                codec: None,
            },
            detector: nexus_config::CameraDetector::default(),
            behavior: nexus_config::CameraBehavior::default(),
            onvif: nexus_config::CameraOnvif {
                endpoint: Some(format!("http://{addr}/onvif/device_service")),
                username: Some("admin".into()),
                password: Some(uuid::Uuid::now_v7().to_string()),
            },
            talk_down: Default::default(),
            zones: vec![],
        };
        store.upsert_camera(&cam).await.unwrap();
        let mut edited = cam.clone();
        edited.onvif = nexus_config::CameraOnvif {
            endpoint: Some(format!("http://{addr}/onvif/v2/device_service")),
            username: Some("admin2".into()),
            password: Some(uuid::Uuid::now_v7().to_string()),
        };
        let stub = axum::Router::new()
            .fallback(onvif_stub)
            .with_state((store.clone(), edited));
        tokio::spawn(async move {
            let _ = axum::serve(listener, stub.into_make_service()).await;
        });

        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/cameras/22/network/interface")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({
                    "interface": { "token": "eth0", "dhcp": false, "address": "192.168.50.77", "prefix_length": 24 },
                    "new_endpoint_host": "127.0.0.1"
                })
                .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        let status = res.status();
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert_eq!(status, StatusCode::OK, "body: {body:?}");
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["reachable"], true);

        // The persist kept the concurrent edit and still rewrote the host.
        let after = store
            .list_cameras()
            .await
            .unwrap()
            .into_iter()
            .find(|c| c.id == 22)
            .unwrap();
        assert_eq!(after.ingest.url.host_str(), Some("127.0.0.1"));
        assert_eq!(
            after.onvif.endpoint.as_deref(),
            Some(format!("http://{addr}/onvif/v2/device_service").as_str())
        );
        assert_eq!(after.onvif.username.as_deref(), Some("admin2"));

        let rows = store
            .list_audit_for_resource("camera", "22", 10)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|e| e.action == "camera.onvif.network.interface")
            .expect("expected a camera.onvif.network.interface audit row");
        assert!(matches!(
            row.outcome,
            nexus_store::audit::AuditOutcome::Success
        ));
    }

    /// Every registered route+method pair resolves to a handler —
    /// no `405 Method Not Allowed` (wrong method on a real path) and
    /// no `404` (path never registered). Runs in dev-mode (no admin
    /// secret) from loopback so the gate + RBAC pass synthetically;
    /// the seeded camera has no ONVIF endpoint so each handler
    /// short-circuits at the `400` lookup with zero network I/O.
    #[tokio::test]
    async fn device_control_routes_do_not_405() {
        let (app, store, _dir) = build_test_router(None).await;
        seed_onvif_camera(&store, 1, None).await;
        let cases: Vec<(Method, &str, Option<serde_json::Value>)> = vec![
            (
                Method::POST,
                "/api/v1/admin/cameras/1/ptz",
                Some(serde_json::json!({ "action": "stop", "profile_token": "p" })),
            ),
            (
                Method::GET,
                "/api/v1/admin/cameras/1/ptz/presets?profile_token=p",
                None,
            ),
            (Method::GET, "/api/v1/admin/cameras/1/ptz/nodes", None),
            (
                Method::GET,
                "/api/v1/admin/cameras/1/ptz/status?profile_token=p",
                None,
            ),
            (
                Method::GET,
                "/api/v1/admin/cameras/1/ptz/config-options?config_token=c",
                None,
            ),
            (
                Method::GET,
                "/api/v1/admin/cameras/1/imaging?video_source_token=v",
                None,
            ),
            (
                Method::PUT,
                "/api/v1/admin/cameras/1/imaging",
                Some(serde_json::json!({ "video_source_token": "v", "settings": {} })),
            ),
            (
                Method::POST,
                "/api/v1/admin/cameras/1/imaging/focus",
                Some(serde_json::json!({ "action": "stop", "video_source_token": "v" })),
            ),
            (Method::GET, "/api/v1/admin/cameras/1/device", None),
            (
                Method::POST,
                "/api/v1/admin/cameras/1/device",
                Some(serde_json::json!({ "action": "reboot" })),
            ),
            (Method::GET, "/api/v1/admin/cameras/1/device/log", None),
            (Method::GET, "/api/v1/admin/cameras/1/deviceio/relays", None),
            (
                Method::PUT,
                "/api/v1/admin/cameras/1/deviceio/relays",
                Some(serde_json::json!({ "relay_token": "r", "active": true })),
            ),
            (Method::GET, "/api/v1/admin/cameras/1/deviceio/inputs", None),
            (
                Method::GET,
                "/api/v1/admin/cameras/1/deviceio/audio-sources",
                None,
            ),
            (Method::GET, "/api/v1/admin/cameras/1/deviceio/osds", None),
            (
                Method::POST,
                "/api/v1/admin/cameras/1/deviceio/osd",
                Some(serde_json::json!({ "action": "delete", "osd_token": "o" })),
            ),
            (Method::GET, "/api/v1/admin/cameras/1/encoder", None),
            (
                Method::PUT,
                "/api/v1/admin/cameras/1/encoder",
                Some(serde_json::json!({ "config": { "token": "c" } })),
            ),
            (
                Method::GET,
                "/api/v1/admin/cameras/1/snapshot?profile_token=p",
                None,
            ),
            (
                Method::POST,
                "/api/v1/admin/cameras/1/onvif/raw",
                Some(serde_json::json!({ "service": "ptz", "operation": "GetNodes", "body": "" })),
            ),
            (
                Method::POST,
                "/api/v1/admin/cameras/1/firmware:upgrade",
                Some(serde_json::json!({
                    "sas_get_url": "http://127.0.0.1:9/fw",
                    "sha256": "00",
                    "expected_make": "Acme",
                    "expected_model": "X"
                })),
            ),
            (Method::GET, "/api/v1/admin/cameras/1/network", None),
            (
                Method::PUT,
                "/api/v1/admin/cameras/1/network/safe",
                Some(serde_json::json!({ "action": "set_hostname", "name": "cam-front" })),
            ),
            (
                Method::PUT,
                "/api/v1/admin/cameras/1/network/interface",
                Some(serde_json::json!({
                    "interface": { "token": "eth0", "dhcp": true },
                    "new_endpoint_host": "10.0.0.5"
                })),
            ),
        ];
        for (method, uri, body) in cases {
            let label = format!("{method} {uri}");
            let mut builder = Request::builder().method(method).uri(uri);
            let mut req = match body {
                Some(b) => {
                    builder = builder.header("content-type", "application/json");
                    builder.body(Body::from(b.to_string())).unwrap()
                }
                None => builder.body(Body::empty()).unwrap(),
            };
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert_ne!(
                res.status(),
                StatusCode::METHOD_NOT_ALLOWED,
                "{label} returned 405 — route/method not wired"
            );
            assert_ne!(
                res.status(),
                StatusCode::NOT_FOUND,
                "{label} returned 404 — route not registered"
            );
        }
    }

    /// Wedge Phase 5.6 — `PUT /v1/admin/reid/config` persists the
    /// requested master-switch flag to `engine_runtime_settings`,
    /// returns `{ restart_required: true }`, and the status endpoint
    /// then reports the pending toggle until the engine restarts.
    /// The boot-time `reid_config` snapshot stays `enabled = false`
    /// (the harness uses a defaulted `ReidConfig`), so this exercises
    /// the exact "operator flipped it on, restart pending" state the
    /// cloud UI renders — plus the boot resolver that folds the
    /// persisted row over `nexus.toml` in both directions.
    #[tokio::test]
    async fn reid_config_put_persists_and_reports_pending() {
        use axum::body::to_bytes;
        const ADMIN_SECRET: &[u8] = b"reid-config-put-secret-abc";
        let (app, store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        let token = sign_admin_jwt(ADMIN_SECRET);

        // Enable re-ID.
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/reid/config")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({ "enabled": true }).to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let resp: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(resp["current_enabled"], serde_json::json!(false));
        assert_eq!(resp["pending_enabled"], serde_json::json!(true));
        assert_eq!(resp["restart_required"], serde_json::json!(true));

        // Persisted to engine_runtime_settings as the literal "true".
        let persisted = store
            .read_runtime_setting(crate::admin_runtime::KEY_REID_ENABLED)
            .await
            .unwrap();
        assert_eq!(persisted, Some(Some("true".to_string())));

        // The boot resolver folds the persisted row over the TOML
        // value: a defaulted (false) TOML flag now resolves to true.
        let resolved = crate::admin_runtime::resolve_persisted_reid_enabled(&store, false).await;
        assert!(resolved);

        // Status endpoint reflects the pending toggle: the live
        // snapshot is still false (no restart yet) but the override
        // is surfaced so the UI can show a restart banner.
        let mut sreq = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/reid/status")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        sreq.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let sres = app.clone().oneshot(sreq).await.unwrap();
        assert_eq!(sres.status(), StatusCode::OK);
        let sbytes = to_bytes(sres.into_body(), usize::MAX).await.unwrap();
        let sresp: serde_json::Value = serde_json::from_slice(&sbytes).unwrap();
        assert_eq!(sresp["enabled"], serde_json::json!(false));
        assert_eq!(sresp["pending_enabled"], serde_json::json!(true));
        assert_eq!(sresp["restart_required"], serde_json::json!(true));

        // Flip back off: persisted "false" now overrides even a
        // TOML-enabled deployment.
        let mut req2 = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/reid/config")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({ "enabled": false }).to_string(),
            ))
            .unwrap();
        req2.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res2 = app.clone().oneshot(req2).await.unwrap();
        assert_eq!(res2.status(), StatusCode::OK);
        let persisted2 = store
            .read_runtime_setting(crate::admin_runtime::KEY_REID_ENABLED)
            .await
            .unwrap();
        assert_eq!(persisted2, Some(Some("false".to_string())));
        // TOML says enabled=true, but the persisted "false" wins.
        let resolved_off = crate::admin_runtime::resolve_persisted_reid_enabled(&store, true).await;
        assert!(!resolved_off);
    }

    /// SPEC-243 — choosing the re-ID model. Both refusals write nothing, a
    /// choice reads back as pending, a request without `model_id` leaves it
    /// alone, and the status checks each model file when asked.
    #[tokio::test]
    async fn reid_model_choice_persists_and_reports_pending() {
        use axum::body::to_bytes;
        use serde_json::json;
        const ADMIN_SECRET: &[u8] = b"reid-model-choice-secret-abc";
        const DINO: &str = "dinov2-s-v1";
        const OSNET: &str = "osnet-ain-x1.0-v1";
        let (mut state, store, dir, _reg, _bus) = build_test_state(Some(ADMIN_SECRET)).await;
        let osnet_file = dir.path().join("osnet_ain_x1_0_256x128.onnx");
        state.reid_models = Arc::new(
            nexus_config::REID_MODELS
                .map(|m| (m, dir.path().join(m.file)))
                .to_vec(),
        );
        let app = super::router(state);
        let token = sign_admin_jwt(ADMIN_SECRET);
        let call = |method: Method, path: &str, body: String| {
            let mut req = Request::builder()
                .method(method)
                .uri(format!("/api/v1/admin/reid/{path}"))
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(body))
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let app = app.clone();
            async move {
                let res = app.oneshot(req).await.unwrap();
                let status = res.status();
                let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
                (status, String::from_utf8(bytes.to_vec()).unwrap())
            }
        };
        let put = |body: serde_json::Value| call(Method::PUT, "config", body.to_string());
        let status = || async {
            let (code, body) = call(Method::GET, "status", String::new()).await;
            assert_eq!(code, StatusCode::OK);
            serde_json::from_str::<serde_json::Value>(&body).unwrap()
        };
        let stored = |key: &'static str| {
            let store = store.clone();
            async move { store.read_runtime_setting(key).await.unwrap().flatten() }
        };
        let audits = || async {
            store
                .list_audit_filtered(&nexus_store::AuditFilter::default(), 200, 0)
                .await
                .unwrap()
                .into_iter()
                .filter(|r| r.action == "reid.config.put")
                .map(|r| {
                    let json = |s: Option<String>| {
                        serde_json::from_str::<serde_json::Value>(&s.unwrap()).unwrap()
                    };
                    (json(r.before_json), json(r.after_json))
                })
                .collect::<Vec<_>>()
        };

        // Neither file is there yet.
        let s = status().await;
        assert_eq!(
            s["models"],
            json!([
                { "model_id": DINO, "dim": 384, "available": false },
                { "model_id": OSNET, "dim": 512, "available": false },
            ])
        );
        assert_eq!(s["pending_model_id"], json!(null));
        assert_eq!(s["model_error"], json!(null));
        assert_eq!(s["restart_required"], json!(false));

        // Both refusals say what is wrong and write nothing.
        let (code, body) = put(json!({ "enabled": true, "model_id": "osnet-x1.0-v1" })).await;
        assert_eq!(code, StatusCode::BAD_REQUEST);
        assert!(body.contains("osnet-x1.0-v1"), "{body}");
        let (code, body) = put(json!({ "enabled": true, "model_id": OSNET })).await;
        assert_eq!(code, StatusCode::BAD_REQUEST);
        assert!(body.contains("osnet_ain_x1_0_256x128.onnx"), "{body}");
        assert!(
            !body.contains(dir.path().to_str().unwrap()),
            "the full path leaked: {body}"
        );
        assert_eq!(stored(crate::admin_runtime::KEY_REID_ENABLED).await, None);
        assert_eq!(stored(crate::admin_runtime::KEY_REID_MODEL_ID).await, None);
        assert_eq!(audits().await.len(), 0);

        // The file arrives: available on the next request, and choosable.
        std::fs::write(&osnet_file, b"x").unwrap();
        assert_eq!(status().await["models"][1]["available"], json!(true));
        let (code, body) = put(json!({ "enabled": false, "model_id": OSNET })).await;
        assert_eq!(code, StatusCode::OK, "{body}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body).unwrap(),
            json!({
                "current_enabled": false,
                "pending_enabled": false,
                "current_model_id": DINO,
                "pending_model_id": OSNET,
                "restart_required": true,
            })
        );
        assert_eq!(
            audits().await,
            [(
                json!({ "enabled": false, "model_id": DINO }),
                json!({ "enabled": false, "model_id": OSNET }),
            )]
        );
        // The switch matches the running state, so only the model is pending.
        let s = status().await;
        assert_eq!(s["model_id"], json!(DINO));
        assert_eq!(s["pending_enabled"], json!(null));
        assert_eq!(s["pending_model_id"], json!(OSNET));
        assert_eq!(s["restart_required"], json!(true));

        // Taking the choice back is on record as a change, not as DINO to DINO.
        for id in [DINO, OSNET] {
            std::fs::write(dir.path().join("dinov2_s_224.onnx"), b"x").unwrap();
            let (code, _) = put(json!({ "enabled": false, "model_id": id })).await;
            assert_eq!(code, StatusCode::OK);
        }
        assert!(audits().await.contains(&(
            json!({ "enabled": false, "model_id": OSNET }),
            json!({ "enabled": false, "model_id": DINO }),
        )));

        // No `model_id`: the stored model stays, and the audit omits it.
        let (code, body) = put(json!({ "enabled": true })).await;
        assert_eq!(code, StatusCode::OK);
        let out: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(out["pending_model_id"], json!(OSNET));
        assert_eq!(
            stored(crate::admin_runtime::KEY_REID_MODEL_ID).await,
            Some(OSNET.to_string())
        );
        assert!(audits()
            .await
            .contains(&(json!({ "enabled": false }), json!({ "enabled": true }))));
    }

    /// When the chosen model did not open at boot the status names what runs
    /// in its place, why, and that a restart will try the choice again, also
    /// when `nexus.toml` names the same model (DINOv2-S here).
    #[tokio::test]
    async fn reid_status_names_what_runs_when_the_choice_did_not_open() {
        const ADMIN_SECRET: &[u8] = b"reid-model-error-secret-abc";
        for chosen in ["osnet-ain-x1.0-v1", "dinov2-s-v1"] {
            let (mut state, store, _dir, _reg, _bus) = build_test_state(Some(ADMIN_SECRET)).await;
            state.reid_running_model_id = "mock_dinov2-s-v1".into();
            state.reid_model_error = Some("It could not be opened.".into());
            store
                .write_runtime_setting(crate::admin_runtime::KEY_REID_MODEL_ID, Some(chosen))
                .await
                .unwrap();
            let mut req = Request::builder()
                .uri("/api/v1/admin/reid/status")
                .header(
                    "authorization",
                    format!("Bearer {}", sign_admin_jwt(ADMIN_SECRET)),
                )
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = super::router(state).oneshot(req).await.unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap();
            let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(v["model_id"], "mock_dinov2-s-v1");
            assert_eq!(v["model_error"], "It could not be opened.");
            assert_eq!(v["pending_model_id"], chosen);
            assert_eq!(v["restart_required"], true);
        }
    }

    /// The critical at-rest test: PUT a cloud backend with a
    /// sentinel cleartext refresh token, then SELECT the persisted
    /// `config_json` and confirm the sentinel does not appear. This
    /// catches the regression where a future refactor accidentally
    /// stores the cleartext token in the DB.
    #[tokio::test]
    async fn cloud_backend_put_encrypts_refresh_token_at_rest() {
        const ADMIN_SECRET: &[u8] = b"refresh-token-at-rest-sweep-secret";
        const SENTINEL: &str = "SENTINEL_PLAINTEXT_REFRESH_TOKEN_xyz123";
        let (app, store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        let token = sign_admin_jwt(ADMIN_SECRET);
        let body = serde_json::json!({
            "kind": "gdrive",
            "config": {
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": SENTINEL,
                "account_email": "ops@example.com",
                "extra": { "root_folder_id": null }
            }
        });
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/storage/backends/gdrive-vault")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(body.to_string()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(
            res.status(),
            StatusCode::OK,
            "PUT should succeed (build_any_backend probe constructs a backend; no network IO at probe time)"
        );

        let rows = store.list_storage_backends().await.unwrap();
        let row = rows
            .iter()
            .find(|r| r.handle == "gdrive-vault")
            .expect("gdrive-vault row must exist after PUT");
        assert!(
            !row.config_json.contains(SENTINEL),
            "persisted config_json contains the sentinel cleartext refresh token!\n\
             config_json was: {}",
            row.config_json
        );
        // Belt-and-braces: confirm the persisted config has an
        // encrypted-shape `refresh_token` (object with alg + nonce +
        // ct fields per nexus_storage::token_crypto::EncryptedToken),
        // not a string.
        let cfg: serde_json::Value = serde_json::from_str(&row.config_json).unwrap();
        let rt = cfg
            .get("refresh_token")
            .expect("config has refresh_token field");
        assert!(
            rt.is_object(),
            "refresh_token should be a serialized EncryptedToken object, not a string"
        );
        assert_eq!(
            rt.get("alg").and_then(|v| v.as_str()),
            Some("AES-256-GCM"),
            "EncryptedToken.alg should mark AES-256-GCM v1"
        );
        assert!(
            rt.get("nonce").and_then(|v| v.as_str()).is_some(),
            "EncryptedToken should have a base64 nonce field"
        );
        assert!(
            rt.get("ct").and_then(|v| v.as_str()).is_some(),
            "EncryptedToken should have a base64 ct (ciphertext) field"
        );
    }

    // ===============================================================
    // M-Admin Phase 1B regression — discovery route layout
    // ===============================================================
    //
    // Pre-fix the four discovery routes lived in a single path
    // slot under `/v1/admin/discovery/`: two literals (`onvif`,
    // `scan`) plus a same-depth `{session_id}` GET. axum's matchit
    // routed `POST /v1/admin/discovery/onvif` to the param entry
    // (which only had GET) and returned 405, silently breaking the
    // Discover dialog. Moving the param routes under a `sessions/`
    // prefix eliminates the overlap; these tests pin that down.

    #[tokio::test]
    async fn discovery_onvif_post_does_not_405() {
        const ADMIN_SECRET: &[u8] = b"discovery-route-regression-secret";
        let (app, _store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        let token = sign_admin_jwt(ADMIN_SECRET);
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/discovery/onvif")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from("{}"))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        // We don't care whether the probe actually starts (it spawns
        // a multicast socket which may or may not work in the test
        // sandbox); we ONLY care that the router doesn't 405 us.
        assert_ne!(
            res.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "POST /v1/admin/discovery/onvif must not 405 — \
             the literal `onvif` was being shadowed by a sibling \
             {{session_id}} param route. See api::router() docs."
        );
    }

    #[tokio::test]
    async fn discovery_scan_post_does_not_405() {
        const ADMIN_SECRET: &[u8] = b"discovery-route-regression-secret-2";
        let (app, _store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        let token = sign_admin_jwt(ADMIN_SECRET);
        let body = serde_json::json!({ "cidr": "192.168.99.0/30" }).to_string();
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/discovery/scan")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(body))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_ne!(
            res.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "POST /v1/admin/discovery/scan must not 405"
        );
    }

    #[tokio::test]
    async fn discovery_session_get_is_under_sessions_prefix() {
        // Just confirm the GET path that the client polls is
        // reachable. With no such session we expect 404 (not 405).
        const ADMIN_SECRET: &[u8] = b"discovery-route-regression-secret-3";
        let (app, _store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        let token = sign_admin_jwt(ADMIN_SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/discovery/sessions/00000000-0000-0000-0000-000000000000")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(
            res.status(),
            StatusCode::NOT_FOUND,
            "unknown session id should be NOT_FOUND, not 405/405"
        );
    }

    // ===============================================================
    // Cloud-tunnel camera CRUD aliases regression
    // ===============================================================
    //
    // The cloud's api-gateway proxies camera writes as `rpc_call`
    // envelopes with path `/admin/cameras` (and `/admin/cameras/{id}`);
    // the engine_rpc dispatcher prepends `/api/v1`, so the URL the
    // edge router sees is `/api/v1/admin/cameras*`. Pre-fix those
    // paths did not exist (the bare `/cameras` routes live in the
    // un-gated `api` sub-router for the local UI), but the sibling
    // `/v1/admin/cameras/{camera_id}/visual-prompts` route caused
    // axum's matchit to return 405 instead of 404 on the cloud's
    // POSTs — same shape as the discovery 405 above.

    #[tokio::test]
    async fn cloud_tunnel_camera_routes_do_not_405() {
        const ADMIN_SECRET: &[u8] = b"cloud-tunnel-cameras-route-regression-secret";
        let (app, _store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        let token = sign_admin_jwt(ADMIN_SECRET);

        // POST: route is wired and reaches the create_camera
        // handler. Body is intentionally minimal so we don't
        // depend on the CameraConfig schema staying stable — a
        // body parse error here is fine (would be 400/422), but
        // 405/404 would mean the route is missing again.
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/cameras")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from("{}"))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_ne!(
            res.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "POST /api/v1/admin/cameras must not 405 (cloud-tunnel alias must exist)"
        );
        assert_ne!(
            res.status(),
            StatusCode::NOT_FOUND,
            "POST /api/v1/admin/cameras must not 404"
        );

        // GET: the list needs a session (SPEC-110: `list_cameras`
        // takes `SessionContext`, and the admin gate requires the
        // bearer); an empty store returns 200 with `[]`.
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/cameras")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(
            res.status(),
            StatusCode::OK,
            "GET /api/v1/admin/cameras on an empty store should return 200"
        );

        // DELETE: route resolves even when the id is unknown.
        // Engine returns 404 for missing ids; what we care about
        // is that the alias exists at all.
        let mut req = Request::builder()
            .method(Method::DELETE)
            .uri("/api/v1/admin/cameras/9999")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_ne!(
            res.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "DELETE /api/v1/admin/cameras/{{id}} must not 405"
        );

        // PUT: same regression check for the upsert alias.
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/cameras/9999")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from("{}"))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_ne!(
            res.status(),
            StatusCode::METHOD_NOT_ALLOWED,
            "PUT /api/v1/admin/cameras/{{id}} must not 405"
        );
    }

    #[tokio::test]
    async fn cloud_tunnel_camera_routes_require_admin_bearer() {
        const ADMIN_SECRET: &[u8] = b"cloud-tunnel-cameras-auth-secret";
        let (app, _store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        // No Authorization header — admin gate must reject with 401.
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/cameras")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(remote_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(
            res.status(),
            StatusCode::UNAUTHORIZED,
            "POST /api/v1/admin/cameras without bearer must 401, not bypass the admin gate"
        );
    }

    /// `GET /api/v1/admin/cameras/{id}/config-snapshot`: status and body.
    async fn get_config_snapshot(
        app: &axum::Router,
        id: &str,
        bearer: Option<&str>,
        peer: SocketAddr,
    ) -> (StatusCode, String) {
        let mut req = Request::builder()
            .method(Method::GET)
            .uri(format!("/api/v1/admin/cameras/{id}/config-snapshot"));
        if let Some(token) = bearer {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        let mut req = req.body(Body::empty()).unwrap();
        req.extensions_mut().insert(ConnectInfo(peer));
        let res = app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    /// An admitted snapshot read, parsed.
    async fn read_config_snapshot(app: &axum::Router, id: &str, token: &str) -> serde_json::Value {
        let (status, body) = get_config_snapshot(app, id, Some(token), loopback_peer()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        serde_json::from_str(&body).unwrap()
    }

    /// The snapshot's zones, decoded as the console would read them.
    fn snapshot_zones(snap: &serde_json::Value) -> Vec<nexus_config::ZoneConfig> {
        serde_json::from_value(snap["settings"]["zones"].clone()).unwrap()
    }

    /// SPEC-077 — what the snapshot's `settings.parking` must hold for
    /// `camera`: its mode and its whole policy, `null` when it has none.
    fn snapshot_parking(camera: &nexus_config::CameraConfig) -> serde_json::Value {
        serde_json::json!({
            "parking_lot_mode": camera.behavior.parking_lot_mode,
            "parking_policy_v2": camera.behavior.parking_policy_v2,
        })
    }

    /// SPEC-077 — `camera` with parking-lot mode, a v2 policy and a parking
    /// zone added to its zones.
    fn snapshot_parked(mut camera: nexus_config::CameraConfig) -> nexus_config::CameraConfig {
        camera.behavior.parking_lot_mode = true;
        camera.behavior.parking_policy_v2 = Some(nexus_config::ParkingPolicyV2 {
            dwell_secs: 10.0,
            max_speed_box_diagonals_per_sec: 0.05,
            max_displacement_box_diagonals: 0.10,
            max_observation_gap_secs: 3.0,
        });
        camera.zones.push(nexus_config::ZoneConfig {
            kind: nexus_config::ZoneKind::Parking,
            min_bbox_area_px_override: None,
            ..snapshot_zone("stalls", 0.3)
        });
        camera
    }

    fn snapshot_zone(id: &str, x: f32) -> nexus_config::ZoneConfig {
        nexus_config::ZoneConfig {
            id: id.into(),
            name: format!("zone {id}"),
            polygon: vec![(x, 0.1), (0.9, 0.1), (0.5, 0.9)],
            kind: nexus_config::ZoneKind::Exclusion,
            min_bbox_area_px_override: Some(64),
        }
    }

    /// Every value any span or event records while installed, at every level.
    struct CapturedLogs(Arc<std::sync::Mutex<String>>);

    impl CapturedLogs {
        fn push(&self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            let mut logs = self.0.lock().unwrap();
            logs.push_str(&format!("{}={value:?}\n", field.name()));
        }
    }

    impl tracing::Subscriber for CapturedLogs {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, attrs: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            attrs.record(&mut |f: &tracing::field::Field, v: &dyn std::fmt::Debug| self.push(f, v));
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, values: &tracing::span::Record<'_>) {
            values
                .record(&mut |f: &tracing::field::Field, v: &dyn std::fmt::Debug| self.push(f, v));
        }
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            event.record(&mut |f: &tracing::field::Field, v: &dyn std::fmt::Debug| self.push(f, v));
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// SPEC-088 — the config snapshot is the camera's zones and their
    /// revision, and nothing else the stored camera holds: no stream URL, no
    /// ONVIF or talk-down field, no name, no credential, in the body or in
    /// what the request logs. The legacy list still returns them all
    /// (BUG-311 stays open); this view does not claim to fix it. SPEC-077 —
    /// with the parking mode and v2 policy and their revision beside them,
    /// and still nothing else.
    #[tokio::test]
    async fn camera_config_snapshot_is_the_zones_and_never_a_credential() {
        use nexus_pipeline::zone_application::{parking_revision, zone_revision};
        const ADMIN_SECRET: &[u8] = b"camera-config-snapshot-sentinel-secret";
        const SENTINELS: [&str; 14] = [
            "name-sentinel-n0",
            "main-user-s1",
            "main-pass-s2",
            "main-host-s3",
            "ana-user-s4",
            "ana-pass-s5",
            "ana-host-s6",
            "onvif-host-s7",
            "onvif-user-s8",
            "onvif-pass-s9",
            "talk-codec-s10",
            "talk-user-s11",
            "talk-pass-s12",
            "talk-host-s13",
        ];
        let (app, store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        store_default_camera(&store, true).await;
        let mut camera = store.list_cameras().await.unwrap()[0].clone();
        camera.name = "name-sentinel-n0".into();
        camera.ingest.url = "rtsp://main-user-s1:main-pass-s2@main-host-s3.test/main"
            .parse()
            .unwrap();
        camera.ingest.analysis_url = Some(
            "rtsp://ana-user-s4:ana-pass-s5@ana-host-s6.test/sub"
                .parse()
                .unwrap(),
        );
        camera.onvif.endpoint = Some("http://onvif-host-s7.test/onvif/device_service".into());
        camera.onvif.username = Some("onvif-user-s8".into());
        camera.onvif.password = Some("onvif-pass-s9".into());
        camera.talk_down.speaker_present = true;
        camera.talk_down.backchannel_codec = Some("talk-codec-s10".into());
        camera.talk_down.backchannel_url =
            Some("rtsp://talk-user-s11:talk-pass-s12@talk-host-s13.test/back".into());
        camera.zones = vec![snapshot_zone("door", 0.1), snapshot_zone("drive", 0.2)];
        let camera = snapshot_parked(camera);
        store.upsert_camera(&camera).await.unwrap();
        let token = sign_admin_jwt(ADMIN_SECRET);
        let (status, legacy) = {
            let mut req = Request::builder()
                .method(Method::GET)
                .uri("/api/v1/admin/cameras")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            let status = res.status();
            let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
            (status, String::from_utf8_lossy(&bytes).into_owned())
        };
        assert_eq!(status, StatusCode::OK, "{legacy}");
        for sentinel in SENTINELS {
            assert!(
                legacy.contains(sentinel),
                "fixture: the legacy list returns the stored {sentinel} (BUG-311)"
            );
        }

        let logs = Arc::new(std::sync::Mutex::new(String::new()));
        let guard = tracing::subscriber::set_default(CapturedLogs(logs.clone()));
        let (status, body) =
            get_config_snapshot(&app, &camera.id.to_string(), Some(&token), loopback_peer()).await;
        drop(guard);
        assert_eq!(status, StatusCode::OK, "{body}");
        let logs = logs.lock().unwrap().clone();
        assert!(
            logs.contains("config-snapshot"),
            "fixture: the capture saw the request: {logs}"
        );
        for sentinel in SENTINELS {
            assert!(
                !body.contains(sentinel),
                "{sentinel} in the snapshot: {body}"
            );
            assert!(!logs.contains(sentinel), "{sentinel} in the logs: {logs}");
        }

        let snap: serde_json::Value = serde_json::from_str(&body).unwrap();
        let keys = |v: &serde_json::Value| {
            let mut keys: Vec<String> = v.as_object().unwrap().keys().cloned().collect();
            keys.sort();
            keys
        };
        assert_eq!(
            keys(&snap),
            [
                "camera_id",
                "parking_revision",
                "schema_version",
                "settings",
                "zones_revision"
            ]
        );
        assert_eq!(keys(&snap["settings"]), ["parking", "zones"]);
        assert_eq!(
            keys(&snap["settings"]["parking"]),
            ["parking_lot_mode", "parking_policy_v2"]
        );
        assert_eq!(snap["schema_version"], 1);
        assert_eq!(snap["camera_id"], camera.id);
        assert_eq!(snapshot_zones(&snap), camera.zones);
        assert_eq!(snap["zones_revision"], zone_revision(&camera.zones));
        assert_eq!(snap["settings"]["parking"], snapshot_parking(&camera));
        assert_eq!(snap["parking_revision"], parking_revision(&camera));
    }

    /// SPEC-088 — one snapshot's zones and revision come from one stored
    /// object: after each of A → B → A the read answers that write, and
    /// reads racing a writer flipping A and B never pair one write's zones
    /// with the other's revision. SPEC-077 — nor its parking projection and
    /// revision: A has no v2, which reads as explicit absence, and B has one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn camera_config_snapshot_pairs_zones_with_their_revision_under_writes() {
        use nexus_pipeline::zone_application::{parking_revision, zone_revision};
        const ADMIN_SECRET: &[u8] = b"camera-config-snapshot-pairing-secret";
        let (app, store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        store_default_camera(&store, true).await;
        let mut a = store.list_cameras().await.unwrap()[0].clone();
        a.zones = vec![snapshot_zone("a", 0.1)];
        a.behavior.parking_lot_mode = false;
        a.behavior.parking_policy_v2 = None;
        let mut b = a.clone();
        b.zones = vec![snapshot_zone("b", 0.3), snapshot_zone("c", 0.4)];
        let b = snapshot_parked(b);
        let (rev_a, rev_b) = (zone_revision(&a.zones), zone_revision(&b.zones));
        assert_ne!(rev_a, rev_b);
        assert_ne!(parking_revision(&a), parking_revision(&b));
        let token = sign_admin_jwt(ADMIN_SECRET);
        let id = a.id.to_string();

        for (camera, rev) in [(&a, &rev_a), (&b, &rev_b), (&a, &rev_a)] {
            store.upsert_camera(camera).await.unwrap();
            let snap = read_config_snapshot(&app, &id, &token).await;
            assert_eq!(snapshot_zones(&snap), camera.zones);
            assert_eq!(snap["zones_revision"], **rev);
            assert_eq!(snap["settings"]["parking"], snapshot_parking(camera));
            assert_eq!(snap["parking_revision"], parking_revision(camera));
        }
        assert_eq!(
            read_config_snapshot(&app, &id, &token).await["settings"]["parking"],
            serde_json::json!({ "parking_lot_mode": false, "parking_policy_v2": null }),
            "a camera with no v2 reports its absence explicitly"
        );

        let [a_tuple, b_tuple] =
            [&a, &b].map(|c| (snapshot_parking(c), serde_json::json!(parking_revision(c))));
        let writer = {
            let store = store.clone();
            tokio::spawn(async move {
                for i in 0..40 {
                    store
                        .upsert_camera(if i % 2 == 0 { &b } else { &a })
                        .await
                        .unwrap();
                }
            })
        };
        for _ in 0..40 {
            let snap = read_config_snapshot(&app, &id, &token).await;
            let rev = snap["zones_revision"].as_str().unwrap();
            assert_eq!(rev, zone_revision(&snapshot_zones(&snap)), "{snap}");
            assert!(rev == rev_a || rev == rev_b, "{snap}");
            let written = if rev == rev_a { &a_tuple } else { &b_tuple };
            assert_eq!(
                (&snap["settings"]["parking"], &snap["parking_revision"]),
                (&written.0, &written.1),
                "{snap}"
            );
        }
        writer.await.unwrap();
    }

    /// SPEC-088 — the snapshot sits behind the admin gate the camera list
    /// does, answers only for the camera it names, and a refusal carries no
    /// camera config in place of the snapshot.
    #[tokio::test]
    async fn camera_config_snapshot_keeps_the_admin_gate_and_its_camera() {
        const ADMIN_SECRET: &[u8] = b"camera-config-snapshot-gate-secret";
        let (app, store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        store_default_camera(&store, true).await;
        let mut camera = store.list_cameras().await.unwrap()[0].clone();
        camera.zones = vec![snapshot_zone("gate", 0.1)];
        store.upsert_camera(&camera).await.unwrap();
        let id = camera.id.to_string();
        let stranger = sign_admin_jwt(b"some-other-box-secret");
        for (bearer, peer) in [
            (None, remote_peer()),
            (None, loopback_peer()),
            (Some(stranger.as_str()), loopback_peer()),
        ] {
            let (status, body) = get_config_snapshot(&app, &id, bearer, peer).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
            assert!(!body.contains("gate") && !body.contains("rtsp"), "{body}");
        }

        let token = sign_admin_jwt(ADMIN_SECRET);
        let other = (camera.id + 1000).to_string();
        let (status, body) = get_config_snapshot(&app, &other, Some(&token), loopback_peer()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(!body.contains("gate") && !body.contains("rtsp"), "{body}");
        assert_eq!(
            read_config_snapshot(&app, &id, &token).await["camera_id"],
            camera.id
        );
    }

    /// SPEC-088 — a row this build cannot decode answers its own read with a
    /// generic error, not as missing and not with the decode error, which can
    /// quote the row; every other camera's snapshot still answers.
    #[tokio::test]
    async fn camera_config_snapshot_of_an_unreadable_row_is_an_error_not_missing() {
        const ADMIN_SECRET: &[u8] = b"camera-config-snapshot-unreadable-secret";
        let (app, store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        store_default_camera(&store, true).await;
        let camera = store.list_cameras().await.unwrap()[0].clone();
        let mut other = camera.clone();
        other.id += 1;
        store.upsert_camera(&other).await.unwrap();
        sqlx::query(
            "UPDATE cameras SET config_json = json_set(config_json, '$.codec', 'av1') WHERE id = ?",
        )
        .bind(other.id)
        .execute(store.pool())
        .await
        .unwrap();
        let token = sign_admin_jwt(ADMIN_SECRET);
        let (status, body) =
            get_config_snapshot(&app, &other.id.to_string(), Some(&token), loopback_peer()).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert_eq!(body, r#"{"error":"camera config unreadable"}"#);
        assert_eq!(
            read_config_snapshot(&app, &camera.id.to_string(), &token).await["camera_id"],
            camera.id
        );
    }

    /// SPEC-089 — `recording_activity_v1` is on the heartbeat, and a camera
    /// write carrying a policy and its expected revision keeps the cloud's
    /// camera `settings.write` mapping: a reader cannot make it.
    #[test]
    fn recording_activity_capability_keeps_the_camera_write_permission() {
        use nexus_cloud_client::actor_token::{EnvelopeContext, VerifiedActor};
        assert!(crate::cloud_tunnel::heartbeat_caps(None, false, false)
            .iter()
            .any(|c| c == "recording_activity_v1"));
        let body = serde_json::json!({
            "id": 7,
            "name": "c",
            "url": "virtual://local",
            "recording_policy": { "mode": "observed" },
            "expected_recording_policy_revision": "r",
        })
        .to_string();
        let envelope = EnvelopeContext {
            method: "PUT",
            path: "/admin/cameras/7",
        };
        let allows = |perm: &str| {
            VerifiedActor {
                sub: "human".into(),
                role: "viewer".into(),
                perm: Some(perm.into()),
                jti: "jti".into(),
                org_id: "org".into(),
                actor_org_id: None,
            }
            .allows_rpc(envelope, Some(body.as_bytes()), false)
        };
        assert!(allows("settings.write"));
        assert!(!allows("settings.read"));
    }

    /// SPEC-088 — `camera_config_snapshot_v1` is on the heartbeat, and both
    /// things it promises exist: the gated route and the cloud's camera
    /// `settings.read` mapping for it.
    #[tokio::test]
    async fn camera_config_snapshot_capability_has_its_route_and_permission() {
        use nexus_cloud_client::actor_token::{EnvelopeContext, VerifiedActor};
        assert!(crate::cloud_tunnel::heartbeat_caps(None, false, false)
            .iter()
            .any(|c| c == "camera_config_snapshot_v1"));
        let reader = VerifiedActor {
            sub: "human".into(),
            role: "viewer".into(),
            perm: Some("settings.read".into()),
            jti: "jti".into(),
            org_id: "org".into(),
            actor_org_id: None,
        };
        assert!(reader.allows_rpc(
            EnvelopeContext {
                method: "GET",
                path: "/admin/cameras/7/config-snapshot",
            },
            None,
            false
        ));
        const ADMIN_SECRET: &[u8] = b"camera-config-snapshot-cap-secret";
        let (app, store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        store_default_camera(&store, true).await;
        let id = store.list_cameras().await.unwrap()[0].id.to_string();
        let snap = read_config_snapshot(&app, &id, &sign_admin_jwt(ADMIN_SECRET)).await;
        assert_eq!(snap["schema_version"], 1);
    }

    /// SPEC-077 — `parking_policy_v2` is on the heartbeat now that both things
    /// it promises exist: a policy change restarts the camera (the
    /// reconciler's tests) and its `parking_runtime` receipt is reported. The
    /// receipt and the snapshot's parking tuple keep the camera
    /// `settings.read` mapping, and a policy save keeps `settings.write`.
    #[tokio::test]
    async fn parking_policy_v2_capability_has_its_receipt_snapshot_and_permissions() {
        use nexus_cloud_client::actor_token::{EnvelopeContext, VerifiedActor};
        assert!(crate::cloud_tunnel::heartbeat_caps(None, false, false)
            .iter()
            .any(|c| c == "parking_policy_v2"));
        let actor = |perm: &str| VerifiedActor {
            sub: "human".into(),
            role: "viewer".into(),
            perm: Some(perm.into()),
            jti: "jti".into(),
            org_id: "org".into(),
            actor_org_id: None,
        };
        for path in ["/admin/cameras/7/config-snapshot", "/admin/cameras/7/stats"] {
            let envelope = EnvelopeContext {
                method: "GET",
                path,
            };
            assert!(
                actor("settings.read").allows_rpc(envelope, None, false),
                "{path}"
            );
        }
        let policy_save = serde_json::json!({
            "id": 7,
            "name": "c",
            "url": "virtual://local",
            "parking_lot_mode": true,
            "parking_policy_v2": {
                "dwell_secs": 10.0,
                "max_speed_box_diagonals_per_sec": 0.05,
                "max_displacement_box_diagonals": 0.1,
                "max_observation_gap_secs": 3.0
            },
        })
        .to_string();
        let put = EnvelopeContext {
            method: "PUT",
            path: "/admin/cameras/7",
        };
        assert!(actor("settings.write").allows_rpc(put, Some(policy_save.as_bytes()), false));
        assert!(!actor("settings.read").allows_rpc(put, Some(policy_save.as_bytes()), false));

        const ADMIN_SECRET: &[u8] = b"parking-policy-v2-cap-secret";
        let (app, store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        store_default_camera(&store, true).await;
        let id = store.list_cameras().await.unwrap()[0].id.to_string();
        let token = sign_admin_jwt(ADMIN_SECRET);
        let snap = read_config_snapshot(&app, &id, &token).await;
        assert!(
            snap["settings"]["parking"].is_object() && snap["parking_revision"].is_string(),
            "{snap}"
        );
        let mut req = Request::builder()
            .method(Method::GET)
            .uri(format!("/api/v1/admin/cameras/{id}/stats"))
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let stats: serde_json::Value =
            serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(stats["parking_runtime"]["schema_version"], 1, "{stats}");
    }

    /// SPEC-069 Phase 1 — the decode/analysis telemetry is only useful
    /// if the cloud console can actually fetch it, and the console
    /// reaches a core ONLY via `admin_proxy`'s `/admin/{tail}` rewrite.
    /// These two routes were originally mounted in the un-gated `api`
    /// sub-router, where the console could never reach them: the Decode
    /// column and Analysis card would have rendered an em dash forever.
    ///
    /// Asserts both halves of the fix: the admin-gated paths EXIST (not
    /// 404/405), and they sit INSIDE the gate (401 without a bearer)
    /// rather than beside it. A route that answered without the gate
    /// would be worse than a missing one — see BUG-138, where un-gated
    /// camera routes let any LAN host read RTSP credentials.
    #[tokio::test]
    async fn admin_camera_stats_routes_exist_and_are_gated() {
        const ADMIN_SECRET: &[u8] = b"admin-camera-stats-gate-secret";
        let (app, _store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;

        for uri in [
            "/api/v1/admin/cameras/stats",
            "/api/v1/admin/cameras/1/stats",
        ] {
            // No Authorization header, non-loopback peer — the gate
            // must answer before the handler does.
            let mut req = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(remote_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert_eq!(
                res.status(),
                StatusCode::UNAUTHORIZED,
                "GET {uri} must 401 at the admin gate, not bypass it"
            );

            // With a valid bearer the route must resolve to a handler.
            // 404 here would mean "no such route" (the original defect);
            // the batch route returns 200 and the per-camera one returns
            // 404 only because camera 1 has no stats in a fresh store,
            // so assert on "not 405/501" plus a non-404 for the batch.
            let token = sign_admin_jwt(ADMIN_SECRET);
            let mut req = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert_ne!(
                res.status(),
                StatusCode::METHOD_NOT_ALLOWED,
                "GET {uri} must be routed, not 405"
            );
            assert_ne!(
                res.status(),
                StatusCode::UNAUTHORIZED,
                "GET {uri} must accept a valid admin bearer"
            );
        }

        // The batch route in particular must return a real body, since
        // the roster-wide Decode column depends on exactly this call.
        let token = sign_admin_jwt(ADMIN_SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/cameras/stats")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(
            res.status(),
            StatusCode::OK,
            "GET /api/v1/admin/cameras/stats must serve the batch roster"
        );
    }

    /// SPEC-263 — the camera stats report the tracks the never-moved filter
    /// marks on the latest frame and how many it has marked in total, on the
    /// single and the batch read.
    #[tokio::test]
    async fn camera_stats_report_unmoved_object_marks() {
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let id = store.list_cameras().await.unwrap()[0].id;
        let frame_stats = state.frame_stats.clone();
        let epoch = frame_stats.begin_session(id);
        frame_stats.observe_frame(id, epoch, chrono::Utc::now(), 512, 288);
        frame_stats.observe_unmoved(id, 2, 2);
        frame_stats.observe_unmoved(id, 1, 0);
        let app = super::router(state);
        for uri in [
            format!("/api/v1/cameras/{id}/stats"),
            "/api/v1/cameras/stats".into(),
        ] {
            let mut req = Request::builder()
                .method(Method::GET)
                .uri(&uri)
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            let body: serde_json::Value =
                serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap())
                    .unwrap();
            let row = match body.as_array() {
                Some(rows) => rows.iter().find(|r| r["camera_id"] == id).cloned().unwrap(),
                None => body,
            };
            assert_eq!(row["unmoved_marked"], 1, "{uri}: {row}");
            assert_eq!(row["unmoved_marked_total"], 2, "{uri}: {row}");
        }
    }

    /// SPEC-089 — `recording_activity` on the camera-stats read: absent while
    /// no supervisor runs the camera, so absence never reads as legacy; a
    /// legacy supervisor's mode, generation and applied revision with no
    /// shadow diagnostics; every key present (explicit `null`s) while a
    /// shadow supervisor runs, the open legacy clip's bytes read from the
    /// recorder, the single and the batch read agreeing, and absent again
    /// once that supervisor ends.
    #[tokio::test]
    async fn camera_stats_report_shadow_recording_activity_in_the_agreed_shape() {
        use nexus_pipeline::recording_activity::AnalysisOutcome;
        use nexus_pipeline::recording_diagnostics::{EvidenceCounts, ShadowRecording};
        use serde_json::json;

        async fn activity(
            app: &axum::Router,
            id: nexus_types::CameraId,
        ) -> Option<serde_json::Value> {
            let mut reads = Vec::new();
            for uri in [
                format!("/api/v1/cameras/{id}/stats"),
                "/api/v1/cameras/stats".into(),
            ] {
                let mut req = Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap();
                req.extensions_mut().insert(ConnectInfo(loopback_peer()));
                let res = app.clone().oneshot(req).await.unwrap();
                assert_eq!(res.status(), StatusCode::OK);
                let body: serde_json::Value =
                    serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap())
                        .unwrap();
                let row = match body.as_array() {
                    Some(rows) => rows.iter().find(|r| r["camera_id"] == id).cloned().unwrap(),
                    None => body,
                };
                reads.push(row.get("recording_activity").cloned());
            }
            let batch = reads.pop().unwrap();
            let mut single = reads.pop().unwrap();
            // Each read ages the same frame from its own `now`, so the later
            // batch read's times may only have grown, and by a moment.
            let mut timed: Vec<String> = [
                "last_success_age_ms",
                "last_qualifying_age_ms",
                "last_failure_age_ms",
                "legacy_recorded_ms",
                "shadow_recorded_ms",
            ]
            .map(|key| format!("/{key}"))
            .into();
            for side in ["legacy_open", "legacy_closed"] {
                for reason in ["activity", "post_roll", "degraded_coverage", "quiet"] {
                    timed.push(format!("/elapsed/{side}/{reason}"));
                }
            }
            if let (Some(s), Some(b)) = (single.as_mut(), batch.as_ref()) {
                for path in &timed {
                    let x = s.pointer(path).and_then(serde_json::Value::as_u64);
                    let y = b.pointer(path).and_then(serde_json::Value::as_u64);
                    if let (Some(x), Some(y)) = (x, y) {
                        assert!(
                            (x..=x + 1_000).contains(&y),
                            "{path}: batch read {y} ms is not a moment after single read {x} ms"
                        );
                        *s.pointer_mut(path).unwrap() = y.into();
                    }
                }
            }
            assert_eq!(single, batch, "the batch and the single read disagree");
            batch
        }

        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let id = store.list_cameras().await.unwrap()[0].id;
        let frame_stats = state.frame_stats.clone();
        let recorder = state.recorder.clone();
        let app = super::router(state);
        assert_eq!(activity(&app, id).await, None, "nothing runs the camera");

        use nexus_pipeline::recording_controller::{RecordingCommand, COMMAND_TIMEOUT};
        let (_stop, stop_rx) = tokio::sync::watch::channel(false);
        let (control, _guard) = nexus_pipeline::recording_controller::spawn(
            nexus_pipeline::recording_controller::ControllerConfig {
                camera_id: id,
                generation: 6,
                policy: None,
                policy_revision: "rev-6".into(),
                tracker: "bytetrack".into(),
                post_roll_secs: 2,
                pre_roll_secs: 5,
                max_clip_bytes: 0,
                record_motion_clip_on_alert: false,
                frame_width: 512,
                frame_height: 288,
            },
            recorder.clone(),
            store.clone(),
            frame_stats.clone(),
            stop_rx,
        );
        assert_eq!(
            activity(&app, id).await,
            Some(json!({
                "schema_version": 1,
                "mode": "legacy",
                "generation": 6,
                "policy_revision": "rev-6",
                "active_clip_id": null,
                "active_clip_bytes": null,
                "recorder_error": null,
            })),
            "a supervisor running legacy says so"
        );
        control
            .request(RecordingCommand::Stop, COMMAND_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(activity(&app, id).await, None, "its supervisor stopped");

        let policy = nexus_config::RecordingPolicyConfig {
            mode: nexus_config::RecordingPolicyMode::Shadow,
            analysis_stale_after_ms: 10_000,
        };
        let mut shadow = ShadowRecording::start(
            frame_stats.recording_activity(),
            id,
            7,
            Some(policy),
            "rev-7",
            "bytetrack",
            2,
            5,
        )
        .expect("bytetrack has an observed/predicted contract");
        let clip = recorder
            .open(nexus_pipeline::OpenClip {
                camera_id: id,
                started_at: chrono::Utc::now(),
                frame_width: 512,
                frame_height: 288,
            })
            .await
            .unwrap();
        let counts = EvidenceCounts {
            observed: 1,
            predicted: 2,
            stationary: 3,
            excluded: 4,
        };
        let writes = shadow.frame(
            std::time::Instant::now(),
            chrono::Utc::now(),
            AnalysisOutcome::Success,
            counts,
            false,
            Some(clip.clip_id),
        );
        assert!(writes.minutes.is_empty() && writes.episode.is_none());

        let mut got = activity(&app, id).await.expect("a shadow camera reports");
        // Ages and elapsed time count from the frame to the read.
        for age in ["last_success_age_ms", "last_qualifying_age_ms"] {
            assert!(got[age].is_u64(), "{age}: {got}");
            got[age] = json!(0);
        }
        let open_ms = got["elapsed"]["legacy_open"]["degraded_coverage"].take();
        assert!(open_ms.is_u64(), "{got}");
        for recorded in ["legacy_recorded_ms", "shadow_recorded_ms"] {
            // Five seconds of pre-roll before the frame, plus the elapsed time.
            assert_eq!(
                got[recorded].take(),
                json!(5_000 + open_ms.as_u64().unwrap())
            );
        }
        let none = json!({"activity": 0, "post_roll": 0, "degraded_coverage": 0, "quiet": 0});
        assert_eq!(
            got,
            json!({
                "schema_version": 1,
                "mode": "shadow",
                "generation": 7,
                "policy_revision": "rev-7",
                "active_clip_id": clip.clip_id,
                "legacy_open": true,
                "shadow_open": true,
                "reason": "degraded_coverage",
                "last_success_age_ms": 0,
                "last_qualifying_age_ms": 0,
                "last_failure_age_ms": null,
                "counts": {"observed": 1, "predicted": 2, "static": 3, "excluded": 4},
                "transitions": 1,
                "trace_incomplete": false,
                "collector_error": null,
                "elapsed": {
                    "legacy_open": {"activity": 0, "post_roll": 0, "degraded_coverage": null, "quiet": 0},
                    "legacy_closed": none,
                },
                "legacy_recorded_ms": null,
                "shadow_recorded_ms": null,
                "active_clip_bytes": 0,
                "recorder_error": null,
            })
        );

        drop(shadow);
        assert_eq!(
            activity(&app, id).await,
            None,
            "an ended supervisor reports nothing"
        );
    }

    /// SPEC-089 — the explicit diagnostics bundle carries a shadow camera's
    /// retained transitions on the policy clock, each with the wall clock
    /// read at its capture, so each shadow interval inside one minute can be
    /// placed on capture time against labeled events; and it says when the
    /// ring dropped some.
    #[tokio::test]
    async fn diagnostics_bundle_exports_each_shadow_interval_of_the_trace() {
        use nexus_pipeline::recording_activity::AnalysisOutcome;
        use nexus_pipeline::recording_diagnostics::{
            EvidenceCounts, ShadowRecording, TRANSITION_RING,
        };
        use serde_json::json;
        use std::io::Read as _;
        use std::time::{Duration, Instant};

        const ADMIN_SECRET: &[u8] = b"diagnostics-bundle-shadow-trace-secret";

        /// The camera's `recording_activity_trace` in the bundle's camera-stats.json.
        async fn trace(app: &axum::Router, id: nexus_types::CameraId) -> serde_json::Value {
            let mut req = Request::builder()
                .method(Method::GET)
                .uri("/api/v1/admin/diagnostics/export?log_lines=0")
                .header(
                    "authorization",
                    format!("Bearer {}", sign_admin_jwt(ADMIN_SECRET)),
                )
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            let gz = to_bytes(res.into_body(), usize::MAX).await.unwrap();
            let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(&gz[..]));
            for entry in archive.entries().unwrap() {
                let mut entry = entry.unwrap();
                if entry.path().unwrap().to_str() == Some("camera-stats.json") {
                    let mut body = String::new();
                    entry.read_to_string(&mut body).unwrap();
                    let rows: Vec<serde_json::Value> = serde_json::from_str(&body).unwrap();
                    let row = rows.iter().find(|r| r["camera_id"] == id).unwrap();
                    // SPEC-263 — the never-moved filter's counters are exported.
                    assert!(
                        row.get("unmoved_marked").is_some()
                            && row.get("unmoved_marked_total").is_some(),
                        "no unmoved-object counters: {row}"
                    );
                    return row
                        .get("recording_activity_trace")
                        .cloned()
                        .unwrap_or_else(|| panic!("no trace key: {row}"));
                }
            }
            panic!("camera-stats.json missing from the bundle");
        }

        let (state, store, _dir, _reg, _bus) = build_test_state(Some(ADMIN_SECRET)).await;
        store_default_camera(&store, true).await;
        let id = store.list_cameras().await.unwrap()[0].id;
        let frame_stats = state.frame_stats.clone();
        let epoch = frame_stats.begin_session(id);
        frame_stats.observe_frame(id, epoch, chrono::Utc::now(), 512, 288);
        let app = super::router(state);
        assert_eq!(trace(&app, id).await, json!(null), "nothing runs a policy");

        let policy = nexus_config::RecordingPolicyConfig {
            mode: nexus_config::RecordingPolicyMode::Shadow,
            analysis_stale_after_ms: 10_000,
        };
        let mut shadow = ShadowRecording::start(
            frame_stats.recording_activity(),
            id,
            7,
            Some(policy),
            "rev-7",
            "bytetrack",
            2,
            5,
        )
        .unwrap();
        let before = trace(&app, id).await;
        assert_eq!(
            before["clock"],
            json!(null),
            "no frame has started the clock"
        );
        assert_eq!(before["transitions"], json!([]));

        // One minute of frames captured up to now; a person at 10, 20 and 30 s.
        let t0 = Instant::now().checked_sub(Duration::from_secs(60)).unwrap();
        let w0 = chrono::Utc::now() - chrono::Duration::seconds(60);
        let mut frame = |ms: u64, observed: u32, legacy_clip: Option<nexus_store::ClipId>| {
            shadow.frame(
                t0 + Duration::from_millis(ms),
                w0 + chrono::Duration::milliseconds(ms as i64),
                AnalysisOutcome::Success,
                EvidenceCounts {
                    observed,
                    ..EvidenceCounts::default()
                },
                false,
                legacy_clip,
            );
        };
        for ms in [0, 1_000, 2_000, 3_000, 4_000] {
            frame(ms, 0, None);
        }
        for start in [10_000, 20_000, 30_000] {
            frame(start, 1, None);
            frame(start + 1_000, 0, None);
            frame(start + 2_000, 0, None);
        }

        let got = trace(&app, id).await;
        assert_eq!(
            (
                &got["mode"],
                &got["generation"],
                &got["policy_revision"],
                &got["trace_incomplete"],
                &got["dropped_transitions"],
            ),
            (
                &json!("shadow"),
                &json!(7),
                &json!("rev-7"),
                &json!(false),
                &json!(0)
            )
        );
        // Each transition carries the wall clock of its frame's capture.
        let t = |at_ms: u64, shadow_open: bool, reason: &str| {
            json!({
                "at_ms": at_ms,
                "wall_at": w0 + chrono::Duration::milliseconds(at_ms as i64),
                "legacy_open": false,
                "shadow_open": shadow_open,
                "reason": reason,
            })
        };
        assert_eq!(
            got["transitions"],
            json!([
                // Degraded until three passes over two seconds recover it.
                t(0, true, "degraded_coverage"),
                t(2_000, true, "activity"),
                t(3_000, true, "post_roll"),
                t(4_000, false, "quiet"),
                t(10_000, true, "activity"),
                t(11_000, true, "post_roll"),
                t(12_000, false, "quiet"),
                t(20_000, true, "activity"),
                t(21_000, true, "post_roll"),
                t(22_000, false, "quiet"),
                t(30_000, true, "activity"),
                t(31_000, true, "post_roll"),
                t(32_000, false, "quiet"),
            ]),
            "{got}"
        );
        // With no wall-clock correction, the export's clock pair agrees.
        let policy_ms = got["clock"]["policy_ms"].as_u64().unwrap();
        let wall_at: chrono::DateTime<chrono::Utc> =
            serde_json::from_value(got["clock"]["wall_at"].clone()).unwrap();
        assert!(policy_ms >= 60_000, "{got}");
        for tr in got["transitions"].as_array().unwrap() {
            let at_ms = tr["at_ms"].as_u64().unwrap();
            let placed = wall_at - chrono::Duration::milliseconds((policy_ms - at_ms) as i64);
            let captured = w0 + chrono::Duration::milliseconds(at_ms as i64);
            assert!(
                (placed - captured).num_milliseconds().abs() < 1_000,
                "{at_ms} placed at {placed}, captured at {captured}"
            );
        }

        // Legacy opening and closing every frame overruns the ring.
        for k in 0..300u64 {
            frame(33_000 + k * 10, 0, (k % 2 == 0).then_some(1));
        }
        let got = trace(&app, id).await;
        assert_eq!(got["trace_incomplete"], json!(true), "{got}");
        assert_eq!(
            got["dropped_transitions"],
            json!(13 + 300 - TRANSITION_RING)
        );
        assert_eq!(
            got["transitions"].as_array().map(Vec::len),
            Some(TRANSITION_RING)
        );
        // The 13 shadow transitions and the first 44 toggles were dropped.
        assert_eq!(got["transitions"][0]["at_ms"], json!(33_000 + 44 * 10));
    }

    /// SPEC-088 — `zones_runtime` on the camera-stats read, in the shape the
    /// cloud console is built against: all eight keys with explicit `null`s,
    /// the desired revision and enabled flag read from the store now, and the
    /// batch and the single read agreeing. Every saved camera answers, an
    /// enabled one with no generation yet included, so a pending or failed
    /// application is not hidden; a disabled one is inactive. Each save is a
    /// new request, so A→B→A saved with no read between still needs a new
    /// acknowledgement. A deleted camera is forgotten.
    #[tokio::test]
    async fn camera_stats_report_zone_application_in_the_agreed_shape() {
        use nexus_pipeline::zone_application::{zone_revision, ZoneApplicationError};
        use serde_json::json;

        async fn get(app: &axum::Router, uri: &str) -> (StatusCode, serde_json::Value) {
            let mut req = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            let status = res.status();
            let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
            let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
            (status, body)
        }
        /// The single read's `zones_runtime`, once the batch row agrees.
        async fn zones_runtime(
            app: &axum::Router,
            id: nexus_types::CameraId,
        ) -> Option<serde_json::Value> {
            let (status, one) = get(app, &format!("/api/v1/cameras/{id}/stats")).await;
            assert_eq!(status, StatusCode::OK, "{one}");
            let (status, all) = get(app, "/api/v1/cameras/stats").await;
            assert_eq!(status, StatusCode::OK, "{all}");
            let row = all
                .as_array()
                .and_then(|rows| rows.iter().find(|r| r["camera_id"] == id))
                .cloned()
                .unwrap_or_else(|| panic!("camera {id} has a batch row: {all}"));
            assert_eq!(
                row.get("zones_runtime"),
                one.get("zones_runtime"),
                "the batch and the single read disagree"
            );
            one.get("zones_runtime").cloned()
        }
        /// Save `camera` through the API, as an operator does.
        async fn put(app: &axum::Router, camera: &nexus_config::CameraConfig) {
            let mut req = Request::builder()
                .method(Method::PUT)
                .uri(format!("/api/v1/cameras/{}", camera.id))
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_string(camera).unwrap()))
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert!(res.status().is_success(), "save: {}", res.status());
        }

        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let mut camera = store.list_cameras().await.expect("list cameras")[0].clone();
        let id = camera.id;
        let frame_stats = state.frame_stats.clone();
        let registry = || frame_stats.zone_application();
        let app = super::router(state);
        let applied_at =
            chrono::TimeZone::with_ymd_and_hms(&chrono::Utc, 2026, 11, 24, 16, 30, 0).unwrap();

        assert_eq!(
            get(&app, &format!("/api/v1/cameras/{}/stats", id + 1))
                .await
                .0,
            StatusCode::NOT_FOUND,
            "a camera that is not saved and has no frame has nothing to report"
        );

        let a = zone_revision(&camera.zones);
        let unstarted = zones_runtime(&app, id)
            .await
            .expect("an enabled camera with no generation is reported");
        let g0 = unstarted["generation"].as_u64().expect("a generation");
        assert_eq!(
            unstarted,
            json!({
                "schema_version": 1,
                "desired_revision": a,
                "applied_revision": null,
                "generation": g0,
                "applied_generation": null,
                "state": "applying",
                "applied_at": null,
                "error_code": null,
            })
        );

        let g1 = registry().start(id, &a);
        assert!(g1 > g0, "a start is a newer generation");
        assert_eq!(
            zones_runtime(&app, id).await,
            Some(json!({
                "schema_version": 1,
                "desired_revision": a,
                "applied_revision": null,
                "generation": g1,
                "applied_generation": null,
                "state": "applying",
                "applied_at": null,
                "error_code": null,
            }))
        );

        let first = registry()
            .current_request(id, g1)
            .expect("g1 runs the saved zones");
        registry().acknowledge(id, g1, first, &a, applied_at);
        let applied_a = json!({
            "schema_version": 1,
            "desired_revision": a,
            "applied_revision": a,
            "generation": g1,
            "applied_generation": g1,
            "state": "applied",
            "applied_at": "2026-11-24T16:30:00Z",
            "error_code": null,
        });
        assert_eq!(zones_runtime(&app, id).await, Some(applied_a.clone()));

        // A→B→A through the API's save, with no read or reconcile between.
        let a_camera = camera.clone();
        camera.zones = vec![nexus_config::ZoneConfig {
            id: "z1".into(),
            name: "Driveway".into(),
            polygon: vec![(0.1, 0.1), (0.9, 0.1), (0.5, 0.9)],
            kind: nexus_config::ZoneKind::Exclusion,
            min_bbox_area_px_override: None,
        }];
        let b = zone_revision(&camera.zones);
        assert!(b.starts_with("sha256:") && b.len() == 7 + 64 && b != a);
        put(&app, &camera).await;
        put(&app, &a_camera).await;
        let again = registry().current_request(id, g1).expect("g1 runs A");
        assert_ne!(again, first, "the API's saves of B and A were no requests");
        let reapplying = json!({
            "schema_version": 1,
            "desired_revision": a,
            "applied_revision": a,
            "generation": g1,
            "applied_generation": g1,
            "state": "applying",
            "applied_at": "2026-11-24T16:30:00Z",
            "error_code": null,
        });
        assert_eq!(
            zones_runtime(&app, id).await,
            Some(reapplying.clone()),
            "the A acknowledged before B was credited to the A saved after it"
        );
        registry().acknowledge(id, g1, first, &a, applied_at);
        assert_eq!(
            zones_runtime(&app, id).await,
            Some(reapplying),
            "a stale token counted"
        );
        registry().acknowledge(id, g1, again, &a, applied_at);
        assert_eq!(zones_runtime(&app, id).await, Some(applied_a));

        put(&app, &camera).await;
        assert_eq!(
            zones_runtime(&app, id).await,
            Some(json!({
                "schema_version": 1,
                "desired_revision": b,
                "applied_revision": a,
                "generation": g1,
                "applied_generation": g1,
                "state": "applying",
                "applied_at": "2026-11-24T16:30:00Z",
                "error_code": null,
            })),
            "a read straight after a save reports the saved zones, not the old verdict"
        );

        let g2 = registry().start(id, &b);
        let request = registry().current_request(id, g2).expect("g2 runs B");
        registry().fail(id, g2, request, ZoneApplicationError::SupervisorExited);
        assert_eq!(
            zones_runtime(&app, id).await,
            Some(json!({
                "schema_version": 1,
                "desired_revision": b,
                "applied_revision": a,
                "generation": g2,
                "applied_generation": g1,
                "state": "failed",
                "applied_at": "2026-11-24T16:30:00Z",
                "error_code": "supervisor_exited",
            }))
        );

        camera.ingest.enabled = false;
        put(&app, &camera).await;
        assert_eq!(
            zones_runtime(&app, id).await,
            Some(json!({
                "schema_version": 1,
                "desired_revision": b,
                "applied_revision": a,
                "generation": g2,
                "applied_generation": g1,
                "state": "inactive",
                "applied_at": "2026-11-24T16:30:00Z",
                "error_code": null,
            })),
            "a disabled camera is inactive, neither applied nor failed"
        );

        let mut req = Request::builder()
            .method(Method::DELETE)
            .uri(format!("/api/v1/cameras/{id}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert!(res.status().is_success(), "delete: {}", res.status());
        let epoch = frame_stats.begin_session(id);
        frame_stats.observe_frame(id, epoch, chrono::Utc::now(), 512, 288);
        assert_eq!(
            zones_runtime(&app, id).await,
            None,
            "a camera that is not saved omits the object"
        );
        assert_eq!(
            registry()
                .snapshot(id, &b, true, std::time::Instant::now())
                .applied_revision,
            None,
            "the delete kept the camera's history"
        );
    }

    /// SPEC-077 — `parking_runtime` on the camera-stats read, beside and in
    /// the shape of `zones_runtime`: all eight keys with explicit `null`s, its
    /// desired revision the parking tuple saved now, the batch and the single
    /// read agreeing. A policy-only save through the API changes no zone, so
    /// the zone receipt stays applied while parking reads applying: zone
    /// success never certifies parking. Policy A→B→A saved with no read
    /// between is a new request, which a matching historical digest and an
    /// earlier token cannot satisfy. Disabled reads inactive; a deleted
    /// camera omits it.
    #[tokio::test]
    async fn camera_stats_report_parking_application_in_the_agreed_shape() {
        use nexus_pipeline::zone_application::{parking_revision, zone_revision};
        use serde_json::json;

        async fn get(app: &axum::Router, uri: &str) -> (StatusCode, serde_json::Value) {
            let mut req = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            let status = res.status();
            let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
            let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
            (status, body)
        }
        /// The single read's (`zones_runtime`, `parking_runtime`), once the
        /// batch row agrees.
        async fn runtimes(
            app: &axum::Router,
            id: nexus_types::CameraId,
        ) -> (Option<serde_json::Value>, Option<serde_json::Value>) {
            let (status, one) = get(app, &format!("/api/v1/cameras/{id}/stats")).await;
            assert_eq!(status, StatusCode::OK, "{one}");
            let (status, all) = get(app, "/api/v1/cameras/stats").await;
            assert_eq!(status, StatusCode::OK, "{all}");
            let row = all
                .as_array()
                .and_then(|rows| rows.iter().find(|r| r["camera_id"] == id))
                .cloned()
                .unwrap_or_else(|| panic!("camera {id} has a batch row: {all}"));
            for key in ["zones_runtime", "parking_runtime"] {
                assert_eq!(
                    row.get(key),
                    one.get(key),
                    "{key}: the batch and the single read disagree"
                );
            }
            (
                one.get("zones_runtime").cloned(),
                one.get("parking_runtime").cloned(),
            )
        }
        async fn put(app: &axum::Router, camera: &nexus_config::CameraConfig) {
            let mut req = Request::builder()
                .method(Method::PUT)
                .uri(format!("/api/v1/cameras/{}", camera.id))
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_string(camera).unwrap()))
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert!(res.status().is_success(), "save: {}", res.status());
        }
        let receipt = |desired: &str,
                       applied: Option<&str>,
                       generation: u64,
                       applied_generation: Option<u64>,
                       state: &str| {
            json!({
                "schema_version": 1,
                "desired_revision": desired,
                "applied_revision": applied,
                "generation": generation,
                "applied_generation": applied_generation,
                "state": state,
                "applied_at": applied.map(|_| "2026-11-24T16:30:00Z"),
                "error_code": null,
            })
        };

        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let mut a_cam = store.list_cameras().await.expect("list cameras")[0].clone();
        a_cam.behavior.parking_lot_mode = true;
        a_cam.behavior.parking_policy_v2 = Some(nexus_config::ParkingPolicyV2 {
            dwell_secs: 10.0,
            max_speed_box_diagonals_per_sec: 0.05,
            max_displacement_box_diagonals: 0.10,
            max_observation_gap_secs: 3.0,
        });
        a_cam.zones = vec![nexus_config::ZoneConfig {
            kind: nexus_config::ZoneKind::Parking,
            min_bbox_area_px_override: None,
            ..snapshot_zone("stalls", 0.1)
        }];
        let mut b_cam = a_cam.clone();
        if let Some(policy) = b_cam.behavior.parking_policy_v2.as_mut() {
            policy.dwell_secs = 20.0;
        }
        let id = a_cam.id;
        let (a, b, z) = (
            parking_revision(&a_cam),
            parking_revision(&b_cam),
            zone_revision(&a_cam.zones),
        );
        let frame_stats = state.frame_stats.clone();
        let (zones, parking) = (
            || frame_stats.zone_application(),
            || frame_stats.parking_application(),
        );
        let app = super::router(state);
        let applied_at =
            chrono::TimeZone::with_ymd_and_hms(&chrono::Utc, 2026, 11, 24, 16, 30, 0).unwrap();
        put(&app, &a_cam).await;

        let (_, unstarted) = runtimes(&app, id).await;
        let unstarted = unstarted.expect("an enabled camera with no generation is reported");
        let p0 = unstarted["generation"].as_u64().expect("a generation");
        assert_eq!(unstarted, receipt(&a, None, p0, None, "applying"));

        let (g1, p1) = (zones().start(id, &z), parking().start(id, &a));
        assert!(p1 > p0, "a start is a newer generation");
        let zone_token = zones().current_request(id, g1).expect("g1 runs Z");
        zones().acknowledge(id, g1, zone_token, &z, applied_at);
        let first = parking().current_request(id, p1).expect("p1 runs A");
        parking().acknowledge(id, p1, first, &a, applied_at);
        let zones_applied = receipt(&z, Some(&z), g1, Some(g1), "applied");
        let applied_a = receipt(&a, Some(&a), p1, Some(p1), "applied");
        assert_eq!(
            runtimes(&app, id).await,
            (Some(zones_applied.clone()), Some(applied_a.clone()))
        );

        put(&app, &b_cam).await;
        assert_eq!(
            runtimes(&app, id).await,
            (
                Some(zones_applied.clone()),
                Some(receipt(&b, Some(&a), p1, Some(p1), "applying"))
            ),
            "a policy-only save kept the parking verdict, or moved the zones"
        );

        // Policy A→B→A through the API's save, with no read between.
        put(&app, &a_cam).await;
        put(&app, &b_cam).await;
        put(&app, &a_cam).await;
        let again = parking().current_request(id, p1).expect("p1 runs A");
        assert_ne!(again, first, "the API's saves of B and A were no requests");
        let reapplying = receipt(&a, Some(&a), p1, Some(p1), "applying");
        assert_eq!(
            runtimes(&app, id).await,
            (Some(zones_applied.clone()), Some(reapplying.clone())),
            "the A acknowledged before B was credited to the A saved after it"
        );
        parking().acknowledge(id, p1, first, &a, applied_at);
        assert_eq!(
            runtimes(&app, id).await.1,
            Some(reapplying),
            "a stale token counted"
        );
        parking().acknowledge(id, p1, again, &a, applied_at);
        assert_eq!(runtimes(&app, id).await.1, Some(applied_a));

        let mut disabled = b_cam.clone();
        disabled.ingest.enabled = false;
        put(&app, &disabled).await;
        assert_eq!(
            runtimes(&app, id).await.1,
            Some(receipt(&b, Some(&a), p1, Some(p1), "inactive")),
            "a disabled camera is inactive, neither applied nor failed"
        );

        let mut req = Request::builder()
            .method(Method::DELETE)
            .uri(format!("/api/v1/cameras/{id}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert!(res.status().is_success(), "delete: {}", res.status());
        let epoch = frame_stats.begin_session(id);
        frame_stats.observe_frame(id, epoch, chrono::Utc::now(), 512, 288);
        assert_eq!(
            runtimes(&app, id).await,
            (None, None),
            "a camera that is not saved omits both objects"
        );
        assert_eq!(
            parking()
                .snapshot(id, &b, true, std::time::Instant::now())
                .applied_revision,
            None,
            "the delete kept the camera's parking history"
        );
    }

    /// SPEC-088 — the registry sees saves in commit order. With A applied
    /// by g1, B is committed by a save that has not told the registry yet,
    /// and A is saved through the API meanwhile: A cannot commit before B's
    /// save has told the registry, so A is a new request, and g1's
    /// acknowledgement from before B cannot certify it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_save_behind_a_paused_save_is_a_new_request() {
        use nexus_pipeline::zone_application::zone_revision;

        async fn put(app: axum::Router, camera: nexus_config::CameraConfig) -> StatusCode {
            let mut req = Request::builder()
                .method(Method::PUT)
                .uri(format!("/api/v1/cameras/{}", camera.id))
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_string(&camera).unwrap()))
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            app.oneshot(req).await.unwrap().status()
        }
        async fn state_of(app: &axum::Router, id: nexus_types::CameraId) -> serde_json::Value {
            let mut req = Request::builder()
                .method(Method::GET)
                .uri(format!("/api/v1/cameras/{id}/stats"))
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["zones_runtime"]["state"]
                .clone()
        }

        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let a_camera = store.list_cameras().await.expect("list cameras")[0].clone();
        let id = a_camera.id;
        let mut b_camera = a_camera.clone();
        b_camera.zones = vec![snapshot_zone("b", 0.3)];
        let (a, b) = (
            zone_revision(&a_camera.zones),
            zone_revision(&b_camera.zones),
        );
        let frame_stats = state.frame_stats.clone();
        let registry = frame_stats.zone_application();
        let app = super::router(state);
        registry.request(id, &a, true);
        let g1 = registry.start(id, &a);
        let first = registry.current_request(id, g1).expect("g1 runs A");
        registry.acknowledge(id, g1, first, &a, chrono::Utc::now());
        assert_eq!(state_of(&app, id).await, "applied");

        // B's save: committed, and paused before it tells the registry,
        // holding the lock. Held for reading, so a save of A has to queue for
        // it, and once it has (a queued writer takes every free permit, so
        // `try_read` fails) it must not have committed.
        let paused = registry.saves().read().await;
        store.upsert_camera(&b_camera).await.expect("commit B");
        let save_a = tokio::spawn(put(app.clone(), a_camera.clone()));
        while registry.saves().try_read().is_ok() && !save_a.is_finished() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let a_committed_while_b_paused = save_a.is_finished();
        let b_still_saved = store.list_cameras().await.expect("list cameras")[0]
            .zones
            .clone();
        registry.request(id, &b, true);
        drop(paused);
        assert_eq!(save_a.await.expect("save A"), StatusCode::OK);

        assert!(
            !a_committed_while_b_paused && b_still_saved == b_camera.zones,
            "A committed while B's save had not told the registry"
        );
        let again = registry.current_request(id, g1);
        assert!(
            again.is_some() && again != Some(first),
            "the save of A is not the latest request, or is the one g1 acknowledged before B"
        );
        assert_eq!(
            state_of(&app, id).await,
            "applying",
            "g1's acknowledgement from before B certified the A saved after it"
        );
    }

    /// `PUT /api/v1/cameras/{id}` of `camera`, naming the zones revision it
    /// expects saved when given: status and body.
    async fn put_camera_expecting(
        app: axum::Router,
        camera: nexus_config::CameraConfig,
        expected: Option<String>,
    ) -> (StatusCode, serde_json::Value) {
        put_camera_expecting_revisions(app, camera, expected, None).await
    }

    /// `PUT /api/v1/cameras/{id}` of `camera`, naming the zones and the
    /// parking revisions it expects saved, each when given: status and body.
    async fn put_camera_expecting_revisions(
        app: axum::Router,
        camera: nexus_config::CameraConfig,
        zones: Option<String>,
        parking: Option<String>,
    ) -> (StatusCode, serde_json::Value) {
        let params: Vec<String> = [
            ("expected_zones_revision", zones),
            ("expected_parking_revision", parking),
        ]
        .into_iter()
        .filter_map(|(key, rev)| rev.map(|rev| format!("{key}={rev}")))
        .collect();
        let query = if params.is_empty() {
            String::new()
        } else {
            format!("?{}", params.join("&"))
        };
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri(format!("/api/v1/cameras/{}{query}", camera.id))
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_string(&camera).unwrap()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, body)
    }

    /// SPEC-252 — a camera whose ALPR mode is not off reads its main stream
    /// on purpose, and its analysis stream status says why: reason `alpr`,
    /// on both stats reads. Off, the status is the registry's as before.
    #[tokio::test]
    async fn an_alpr_camera_reports_its_main_stream_reason() {
        async fn analysis(app: &axum::Router, id: nexus_types::CameraId) -> Vec<serde_json::Value> {
            let mut out = Vec::new();
            for uri in [
                format!("/api/v1/cameras/{id}/stats"),
                "/api/v1/cameras/stats".into(),
            ] {
                let mut req = Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap();
                req.extensions_mut().insert(ConnectInfo(loopback_peer()));
                let res = app.clone().oneshot(req).await.unwrap();
                assert_eq!(res.status(), StatusCode::OK);
                let body: serde_json::Value =
                    serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap())
                        .unwrap();
                let row = match body.as_array() {
                    Some(rows) => rows.iter().find(|r| r["camera_id"] == id).cloned().unwrap(),
                    None => body,
                };
                out.push(row["analysis_stream"].clone());
            }
            out
        }
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let mut cam = store.list_cameras().await.unwrap()[0].clone();
        let registry = state.analysis_stream.clone();
        registry.observe_mainstream_by_design(cam.id);
        state.frame_stats.observe_analysed(cam.id);
        let app = super::router(state);
        for read in analysis(&app, cam.id).await {
            assert_eq!(read["mode"], "mainstream", "{read}");
            assert!(read.get("reason").is_none(), "{read}");
        }

        cam.behavior.alpr_mode = nexus_config::AlprMode::Shadow;
        store.upsert_camera(&cam).await.unwrap();
        for read in analysis(&app, cam.id).await {
            assert_eq!(read["mode"], "mainstream", "{read}");
            assert_eq!(read["state"], "active", "{read}");
            assert_eq!(read["reason"], "alpr", "{read}");
        }
    }

    /// SPEC-252 — both stats reads carry the camera's ALPR mode and why the
    /// worker does not run. With no decode geometry recorded the projection
    /// is unknown: absent, and not over the ceiling.
    #[tokio::test]
    async fn camera_stats_report_the_alpr_mode_and_availability() {
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let mut cam = store.list_cameras().await.unwrap()[0].clone();
        cam.behavior.alpr_mode = nexus_config::AlprMode::Shadow;
        store.upsert_camera(&cam).await.unwrap();
        let app = super::router(state);
        for uri in [
            format!("/api/v1/cameras/{}/stats", cam.id),
            "/api/v1/cameras/stats".into(),
        ] {
            let mut req = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            let body: serde_json::Value =
                serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap())
                    .unwrap();
            let row = match body.as_array() {
                Some(rows) => rows
                    .iter()
                    .find(|r| r["camera_id"] == cam.id)
                    .cloned()
                    .unwrap(),
                None => body,
            };
            assert_eq!(
                row["alpr"],
                serde_json::json!({
                    "mode": "shadow",
                    "available": false,
                    "unavailable_reason": "models_missing",
                    "over_ceiling": false,
                }),
                "{row}"
            );
        }
    }

    /// SPEC-252 — `over_ceiling` is true from `OVERSUBSCRIBED_PCT` up, and
    /// false below it or when the projection is unknown.
    #[test]
    fn alpr_stats_are_over_the_ceiling_at_the_oversubscribed_percent() {
        use crate::system_metrics::OVERSUBSCRIBED_PCT;
        use nexus_config::AlprMode;
        let over = |pct| super::alpr_stats_view(Some(AlprMode::Shadow), Ok(()), pct).over_ceiling;
        assert!(over(Some(OVERSUBSCRIBED_PCT)));
        assert!(over(Some(OVERSUBSCRIBED_PCT + 5.0)));
        assert!(!over(Some(OVERSUBSCRIBED_PCT - 0.1)));
        assert!(!over(None));
        let view = super::alpr_stats_view(Some(AlprMode::Live), Ok(()), Some(42.0));
        assert_eq!(
            serde_json::to_value(&view).unwrap(),
            serde_json::json!({
                "mode": "live",
                "available": true,
                "projected_binding_pct": 42.0,
                "over_ceiling": false,
            })
        );
    }

    /// SPEC-252 — the local admin API has no route that changes a camera's
    /// ALPR mode: an authenticated admin's attempts are not routed, and the
    /// stored mode stays.
    #[tokio::test]
    async fn the_local_admin_api_cannot_change_the_alpr_mode() {
        const ADMIN_SECRET: &[u8] = b"alpr-mode-no-local-route-secret";
        let (state, store, _dir, _reg, _bus) = build_test_state(Some(ADMIN_SECRET)).await;
        store_default_camera(&store, true).await;
        let mut cam = store.list_cameras().await.unwrap()[0].clone();
        cam.behavior.alpr_mode = nexus_config::AlprMode::Shadow;
        store.upsert_camera(&cam).await.unwrap();
        let app = super::router(state);
        let token = sign_admin_jwt(ADMIN_SECRET);
        for (uri, body) in [
            (
                format!("/api/v1/admin/cameras/{}/alpr-mode", cam.id),
                serde_json::json!({ "mode": "off" }),
            ),
            (
                "/api/v1/admin/alpr/modes".into(),
                serde_json::json!({ "modes": [{ "edge_camera_id": cam.id, "mode": "off" }] }),
            ),
        ] {
            let mut req = Request::builder()
                .method(Method::POST)
                .uri(&uri)
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(body.to_string()))
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let status = app.clone().oneshot(req).await.unwrap().status();
            assert!(
                status == StatusCode::NOT_FOUND || status == StatusCode::METHOD_NOT_ALLOWED,
                "{uri} answered {status}"
            );
        }
        assert_eq!(
            store.list_cameras().await.unwrap()[0].behavior.alpr_mode,
            nexus_config::AlprMode::Shadow
        );
    }

    /// SPEC-252 — only the cloud sets a camera's ALPR mode: a local save
    /// never changes the stored one, whatever its body says, and a local
    /// create stores it off.
    #[tokio::test]
    async fn a_local_camera_write_never_changes_the_alpr_mode() {
        use nexus_config::AlprMode;
        async fn stored(store: &Store) -> AlprMode {
            store.list_cameras().await.unwrap()[0].behavior.alpr_mode
        }
        let (app, store, _dir) = build_test_router(None).await;
        store_default_camera(&store, true).await;
        let saved = store.list_cameras().await.unwrap()[0].clone();

        let mut edit = saved.clone();
        edit.behavior.alpr_mode = AlprMode::Shadow;
        let (status, body) = put_camera_expecting(app.clone(), edit, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(stored(&store).await, AlprMode::Off, "a local save set it");

        let mut shadow = saved.clone();
        shadow.behavior.alpr_mode = AlprMode::Shadow;
        store.upsert_camera(&shadow).await.unwrap();
        let mut edit = saved.clone();
        edit.name = "renamed".into();
        let (status, body) = put_camera_expecting(app.clone(), edit, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let after = store.list_cameras().await.unwrap()[0].clone();
        assert_eq!(after.name, "renamed");
        assert_eq!(
            after.behavior.alpr_mode,
            AlprMode::Shadow,
            "a save without the key cleared it"
        );

        store.delete_camera(saved.id).await.unwrap();
        let mut create = saved.clone();
        create.behavior.alpr_mode = AlprMode::Live;
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/cameras")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_string(&create).unwrap()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(stored(&store).await, AlprMode::Off, "a local create set it");
    }

    /// SPEC-088 — a camera save naming the zones revision it expects saves
    /// only while the stored zones still have it. A stale one answers 409
    /// `zones_revision_conflict` with the current revision and writes
    /// nothing; the current one saves; a save naming none saves as before.
    #[tokio::test]
    async fn a_camera_save_expecting_a_stale_zones_revision_conflicts_and_writes_nothing() {
        use nexus_pipeline::zone_application::zone_revision;
        async fn stored(store: &Store) -> (String, Vec<nexus_config::ZoneConfig>) {
            let cam = store.list_cameras().await.unwrap()[0].clone();
            (cam.name, cam.zones)
        }
        let (app, store, _dir) = build_test_router(None).await;
        store_default_camera(&store, true).await;
        let mut saved = store.list_cameras().await.unwrap()[0].clone();
        saved.zones = vec![snapshot_zone("a", 0.1)];
        store.upsert_camera(&saved).await.unwrap();
        let current = zone_revision(&saved.zones);

        let mut edit = saved.clone();
        edit.name = "renamed".into();
        edit.zones = vec![snapshot_zone("b", 0.2)];
        let stale = Some(zone_revision(&[]));
        let (status, body) = put_camera_expecting(app.clone(), edit.clone(), stale).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body,
            serde_json::json!({ "error": "zones_revision_conflict", "zones_revision": current })
        );
        assert_eq!(
            stored(&store).await,
            (saved.name.clone(), saved.zones.clone()),
            "a refused save wrote"
        );

        let (status, body) = put_camera_expecting(app.clone(), edit.clone(), Some(current)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            stored(&store).await,
            (edit.name.clone(), edit.zones.clone())
        );

        edit.zones.clear();
        let (status, body) = put_camera_expecting(app, edit.clone(), None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(stored(&store).await, (edit.name, edit.zones));
    }

    /// SPEC-088 — the expectation is checked inside the camera save lock: a
    /// save another writer commits while this one waits for the lock is seen,
    /// so the waiting save conflicts instead of overwriting it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_zones_revision_expectation_is_checked_inside_the_save_lock() {
        use nexus_pipeline::zone_application::zone_revision;
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let mine = store.list_cameras().await.unwrap()[0].clone();
        let mut theirs = mine.clone();
        theirs.zones = vec![snapshot_zone("b", 0.3)];
        let frame_stats = state.frame_stats.clone();
        let registry = frame_stats.zone_application();
        let app = super::router(state);

        // Another writer is mid-save, holding the lock (for reading, so the
        // save queued behind it shows: a queued writer makes `try_read` fail).
        let other = registry.saves().read().await;
        let expected = Some(zone_revision(&mine.zones));
        let save = tokio::spawn(put_camera_expecting(app.clone(), mine.clone(), expected));
        while registry.saves().try_read().is_ok() && !save.is_finished() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        store.upsert_camera(&theirs).await.unwrap();
        drop(other);

        let (status, body) = save.await.unwrap();
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["zones_revision"], zone_revision(&theirs.zones));
        assert_eq!(
            store.list_cameras().await.unwrap()[0].zones,
            theirs.zones,
            "the queued save overwrote the zones saved ahead of it"
        );
    }

    /// `camera` with its v2 dwell set to `dwell_secs`: a policy-only edit.
    fn with_dwell(
        mut camera: nexus_config::CameraConfig,
        dwell_secs: f64,
    ) -> nexus_config::CameraConfig {
        if let Some(policy) = camera.behavior.parking_policy_v2.as_mut() {
            policy.dwell_secs = dwell_secs;
        }
        camera
    }

    /// SPEC-077 — a camera save naming the parking revision it expects saves
    /// only while the stored parking tuple still has it, checked after the
    /// zones revision. A policy-only save moves no zones revision, so only
    /// this sees it: a stale one answers 409 `parking_revision_conflict` with
    /// the current revision and writes nothing; the current one saves; a save
    /// naming none saves as before; a camera not stored never matches.
    #[tokio::test]
    async fn a_camera_save_expecting_a_stale_parking_revision_conflicts_and_writes_nothing() {
        use nexus_pipeline::zone_application::{parking_revision, zone_revision};
        async fn stored(store: &Store) -> (String, Option<nexus_config::ParkingPolicyV2>) {
            let cams = store.list_cameras().await.unwrap();
            assert_eq!(cams.len(), 1, "a refused save created a camera");
            (cams[0].name.clone(), cams[0].behavior.parking_policy_v2)
        }
        let (app, store, _dir) = build_test_router(None).await;
        store_default_camera(&store, true).await;
        let saved = snapshot_parked(store.list_cameras().await.unwrap()[0].clone());
        store.upsert_camera(&saved).await.unwrap();
        let (zones, current) = (zone_revision(&saved.zones), parking_revision(&saved));
        let before = (saved.name.clone(), saved.behavior.parking_policy_v2);

        let mut edit = with_dwell(saved.clone(), 20.0);
        edit.name = "renamed".into();
        let stale = Some(parking_revision(&with_dwell(saved.clone(), 5.0)));
        let put = |camera, zones, parking| {
            put_camera_expecting_revisions(app.clone(), camera, zones, parking)
        };
        let (status, body) = put(edit.clone(), Some(zones.clone()), stale.clone()).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body,
            serde_json::json!({ "error": "parking_revision_conflict", "parking_revision": current })
        );
        assert_eq!(stored(&store).await, before, "a refused save wrote");

        // The zones are checked first.
        let (status, body) = put(edit.clone(), Some(zone_revision(&[])), stale).await;
        assert_eq!(body["error"], "zones_revision_conflict", "{body}");
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(stored(&store).await, before, "a refused save wrote");

        let (status, body) = put(edit.clone(), Some(zones), Some(current)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            stored(&store).await,
            (edit.name.clone(), edit.behavior.parking_policy_v2)
        );

        let edit = with_dwell(edit, 30.0);
        let (status, body) = put(edit.clone(), None, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let after = (edit.name.clone(), edit.behavior.parking_policy_v2);
        assert_eq!(stored(&store).await, after);

        let mut missing = edit.clone();
        missing.id += 1;
        let (status, body) = put(missing, None, Some(parking_revision(&edit))).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body,
            serde_json::json!({ "error": "parking_revision_conflict", "parking_revision": null })
        );
        assert_eq!(stored(&store).await, after, "a refused save wrote");
    }

    /// SPEC-077 — the parking expectation is checked inside the same save
    /// lock: a policy-only save another writer commits while this one waits
    /// for the lock is seen, so the waiting save conflicts instead of
    /// overwriting it, though the zones revision it expects still holds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_parking_revision_expectation_is_checked_inside_the_save_lock() {
        use nexus_pipeline::zone_application::{parking_revision, zone_revision};
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let mine = snapshot_parked(store.list_cameras().await.unwrap()[0].clone());
        store.upsert_camera(&mine).await.unwrap();
        let theirs = with_dwell(mine.clone(), 20.0);
        let frame_stats = state.frame_stats.clone();
        let registry = frame_stats.zone_application();
        let app = super::router(state);

        // Another writer is mid-save, holding the lock (for reading, so the
        // save queued behind it shows: a queued writer makes `try_read` fail).
        let other = registry.saves().read().await;
        let save = tokio::spawn(put_camera_expecting_revisions(
            app.clone(),
            mine.clone(),
            Some(zone_revision(&mine.zones)),
            Some(parking_revision(&mine)),
        ));
        while registry.saves().try_read().is_ok() && !save.is_finished() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        store.upsert_camera(&theirs).await.unwrap();
        drop(other);

        let (status, body) = save.await.unwrap();
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body,
            serde_json::json!({
                "error": "parking_revision_conflict",
                "parking_revision": parking_revision(&theirs),
            })
        );
        assert_eq!(
            store.list_cameras().await.unwrap()[0]
                .behavior
                .parking_policy_v2,
            theirs.behavior.parking_policy_v2,
            "the queued save overwrote the parking settings saved ahead of it"
        );
    }

    /// SPEC-088 review 11 — a failed read of the saved zones is no answer.
    /// While the store cannot list the cameras, every camera's stats, one with
    /// frames and one without, carry a `read_error` receipt, never an omitted
    /// one, which a reader takes for an engine that does not report zone
    /// application and stops asking. Once the store reads again the receipt is
    /// back, and a row this build cannot read still reads `read_error`.
    #[tokio::test]
    async fn camera_stats_report_a_failed_zone_read_as_a_read_error_until_it_recovers() {
        use serde_json::json;

        async fn get(app: &axum::Router, uri: &str) -> (StatusCode, serde_json::Value) {
            let mut req = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            let status = res.status();
            let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
            (status, serde_json::from_slice(&bytes).unwrap_or_default())
        }
        /// The single read's `key` receipt, and the batch row's.
        async fn receipts(
            app: &axum::Router,
            id: nexus_types::CameraId,
            key: &str,
        ) -> (serde_json::Value, serde_json::Value) {
            let (status, one) = get(app, &format!("/api/v1/cameras/{id}/stats")).await;
            assert_eq!(status, StatusCode::OK, "camera {id}: {one}");
            let (status, all) = get(app, "/api/v1/cameras/stats").await;
            assert_eq!(status, StatusCode::OK, "{all}");
            let row = all
                .as_array()
                .and_then(|rows| rows.iter().find(|r| r["camera_id"] == id))
                .map_or(serde_json::Value::Null, |r| r[key].clone());
            (one[key].clone(), row)
        }
        // SPEC-077 — the parking receipt fails its read the same way.
        const KEYS: [&str; 2] = ["zones_runtime", "parking_runtime"];

        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let camera = store.list_cameras().await.expect("list cameras")[0].clone();
        let (id, frameless) = (camera.id, camera.id + 1);
        let epoch = state.frame_stats.begin_session(id);
        state
            .frame_stats
            .observe_frame(id, epoch, chrono::Utc::now(), 512, 288);
        let app = super::router(state);
        let read_error = json!({
            "schema_version": 1,
            "desired_revision": null,
            "applied_revision": null,
            "generation": null,
            "applied_generation": null,
            "state": "read_error",
            "applied_at": null,
            "error_code": null,
        });

        sqlx::query("ALTER TABLE cameras RENAME TO cameras_away")
            .execute(store.pool())
            .await
            .expect("make the saved cameras unreadable");
        for key in KEYS {
            assert_eq!(
                receipts(&app, id, key).await,
                (read_error.clone(), read_error.clone()),
                "{key}: a camera with frames hid the failed read"
            );
            assert_eq!(
                receipts(&app, frameless, key).await.0,
                read_error,
                "{key}: a camera with no frame, saved or not, cannot be told apart while the \
                 read fails"
            );
        }
        // SPEC-252 — nor is an unread ALPR mode reported as off.
        let (one, row) = receipts(&app, id, "alpr").await;
        assert_eq!(
            (&one["mode"], &row["mode"]),
            (&json!(null), &json!(null)),
            "a failed read reported an ALPR mode"
        );

        sqlx::query("ALTER TABLE cameras_away RENAME TO cameras")
            .execute(store.pool())
            .await
            .expect("make the saved cameras readable again");
        let mut unreadable = camera.clone();
        unreadable.id = frameless;
        store
            .upsert_camera(&unreadable)
            .await
            .expect("save a camera");
        sqlx::query(
            "UPDATE cameras SET config_json = json_set(config_json, '$.codec', 'av1') WHERE id = ?",
        )
        .bind(frameless)
        .execute(store.pool())
        .await
        .expect("give it a codec this build cannot read");
        for (key, desired) in KEYS.into_iter().zip([
            nexus_pipeline::zone_application::zone_revision(&camera.zones),
            nexus_pipeline::zone_application::parking_revision(&camera),
        ]) {
            let (one, row) = receipts(&app, id, key).await;
            assert_eq!(one, row, "{key}: the batch and the single read disagree");
            assert_eq!(
                (&one["state"], &one["desired_revision"]),
                (&json!("applying"), &json!(desired)),
                "{key}: the receipt did not recover with the store: {one}"
            );
            assert_eq!(
                receipts(&app, frameless, key).await,
                (read_error.clone(), read_error.clone()),
                "{key}: a row this build cannot read hid the failed read"
            );
        }
        assert_eq!(receipts(&app, id, "alpr").await.0["mode"], json!("off"));
        assert_eq!(
            receipts(&app, frameless, "alpr").await.0["mode"],
            json!(null),
            "a row this build cannot read reported an ALPR mode"
        );
    }

    /// SPEC-093 — one camera's `long_distance` stats object from the single
    /// read and from its batch row, on `prefix`'s routes (`/api/v1` or the
    /// admin `/api/v1/admin`, with `token`). A missing row reads `null`.
    async fn long_distance_stats(
        app: &axum::Router,
        prefix: &str,
        token: Option<&str>,
        id: nexus_types::CameraId,
    ) -> (serde_json::Value, serde_json::Value) {
        async fn get(app: &axum::Router, uri: String, token: Option<&str>) -> serde_json::Value {
            let mut req = Request::builder().method(Method::GET).uri(&uri);
            if let Some(token) = token {
                req = req.header("authorization", format!("Bearer {token}"));
            }
            let mut req = req.body(Body::empty()).unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            let status = res.status();
            let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
            let body = serde_json::from_slice(&bytes).unwrap_or_default();
            assert_eq!(status, StatusCode::OK, "GET {uri}: {body}");
            body
        }
        let one = get(app, format!("{prefix}/cameras/{id}/stats"), token).await;
        let all = get(app, format!("{prefix}/cameras/stats"), token).await;
        let row = all
            .as_array()
            .and_then(|rows| rows.iter().find(|r| r["camera_id"] == id))
            .map_or(serde_json::Value::Null, |r| r["long_distance"].clone());
        (one["long_distance"].clone(), row)
    }

    /// SPEC-093 — the seven-key object, hand-written per case; the size is
    /// nano unless a case sets it.
    fn long_distance_json(
        effective: Option<(u32, &str)>,
        inherited: (u32, &str),
        in_effect: Option<bool>,
        reason: Option<&str>,
    ) -> serde_json::Value {
        serde_json::json!({
            "effective_detector_input_width": effective.map(|e| e.0),
            "effective_model_kind": effective.map(|e| e.1),
            "effective_detector_size": effective.map(|_| "n"),
            "inherited_detector_input_width": inherited.0,
            "inherited_model_kind": inherited.1,
            "in_effect": in_effect,
            "reason": reason,
        })
    }

    fn yolo_core(width: u32) -> nexus_config::ModelConfig {
        nexus_config::ModelConfig {
            input_width: width,
            input_height: width * 9 / 16,
            ..Default::default()
        }
    }

    fn ensemble_core() -> nexus_config::ModelConfig {
        nexus_config::ModelConfig {
            kind: "ensemble".into(),
            ..Default::default()
        }
    }

    /// Replaces the saved camera's whole `model_override` with `json` in
    /// its stored row, so absent override fields take the override's own
    /// deserialization defaults.
    async fn store_model_override(store: &Store, id: nexus_types::CameraId, json: &str) {
        sqlx::query(
            "UPDATE cameras SET config_json = json_set(config_json, '$.model_override', json(?)) \
             WHERE id = ?",
        )
        .bind(json)
        .bind(id)
        .execute(store.pool())
        .await
        .expect("store the model override");
    }

    const LD_ENSEMBLE: &str = "the effective model kind is ensemble";
    const LD_WIDE: &str = "the detector input width is already 1536 or more";
    const LD_UNREAD: &str = "Camera configuration could not be read.";

    /// SPEC-093 — every saved camera's stats carry `long_distance`, its
    /// effective detector resolved as the pipeline resolves it (a whole
    /// override with its own defaults, else the core's), the core's model
    /// reported apart even under an override, and whether the stored mode is
    /// in effect with the resolver's reason when not. Mode off still reports
    /// the object. The single read and its batch row agree. Every case runs
    /// on its own state and all are reported together.
    #[tokio::test]
    async fn long_distance_stats_report_each_saved_cameras_resolved_detector() {
        struct Case {
            name: &'static str,
            core: nexus_config::ModelConfig,
            mode: bool,
            model_override: Option<&'static str>,
            frames: bool,
            want: serde_json::Value,
        }
        let yolo_1024 = r#"{"kind":"yolo","input_width":1024,"input_height":576}"#;
        // SPEC-227: the pack holds the small file at 1024x576 only.
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_1024x576.onnx"), b"").unwrap();
        let packed_core = nexus_config::ModelConfig {
            pack_path: Some(pack.path().to_path_buf()),
            ..yolo_core(512)
        };
        let small_ran = {
            let mut want =
                long_distance_json(Some((1024, "yolo")), (512, "yolo"), Some(false), None);
            want["effective_detector_size"] = "s".into();
            want
        };
        let cases = [
            Case {
                name: "a small override with its file runs size s",
                core: packed_core.clone(),
                mode: false,
                model_override: Some(
                    r#"{"kind":"yolo","input_width":1024,"input_height":576,"size":"s"}"#,
                ),
                frames: false,
                want: small_ran,
            },
            Case {
                name: "a small override without its file runs size n at its shape",
                core: packed_core.clone(),
                mode: false,
                model_override: Some(
                    r#"{"kind":"yolo","input_width":1536,"input_height":864,"size":"s"}"#,
                ),
                frames: false,
                want: long_distance_json(Some((1536, "yolo")), (512, "yolo"), Some(false), None),
            },
            Case {
                name: "mode off, inherits, with frames",
                core: yolo_core(512),
                mode: false,
                model_override: None,
                frames: true,
                want: long_distance_json(Some((512, "yolo")), (512, "yolo"), Some(false), None),
            },
            Case {
                name: "mode off, inherits, saved with no frame",
                core: yolo_core(512),
                mode: false,
                model_override: None,
                frames: false,
                want: long_distance_json(Some((512, "yolo")), (512, "yolo"), Some(false), None),
            },
            Case {
                name: "mode off under a restrictive override gives no reason",
                core: yolo_core(512),
                mode: false,
                model_override: Some(r#"{"kind":"ensemble"}"#),
                frames: false,
                want: long_distance_json(Some((512, "ensemble")), (512, "yolo"), Some(false), None),
            },
            Case {
                name: "mode on, eligible core, no override",
                core: yolo_core(512),
                mode: true,
                model_override: None,
                frames: true,
                want: long_distance_json(Some((512, "yolo")), (512, "yolo"), Some(true), None),
            },
            Case {
                name: "whole override with absent fields takes its own defaults",
                core: yolo_core(1536),
                mode: true,
                model_override: Some(r#"{"kind":"yoloe"}"#),
                frames: false,
                want: long_distance_json(Some((512, "yoloe")), (1536, "yolo"), Some(true), None),
            },
            Case {
                name: "eligible override over an ensemble core",
                core: ensemble_core(),
                mode: true,
                model_override: Some(yolo_1024),
                frames: false,
                want: long_distance_json(Some((1024, "yolo")), (512, "ensemble"), Some(true), None),
            },
            Case {
                name: "eligible override over a full-width core",
                core: yolo_core(1536),
                mode: true,
                model_override: Some(yolo_1024),
                frames: false,
                want: long_distance_json(Some((1024, "yolo")), (1536, "yolo"), Some(true), None),
            },
            Case {
                name: "ensemble override over an eligible core",
                core: yolo_core(512),
                mode: true,
                model_override: Some(r#"{"kind":"ensemble"}"#),
                frames: false,
                want: long_distance_json(
                    Some((512, "ensemble")),
                    (512, "yolo"),
                    Some(false),
                    Some(LD_ENSEMBLE),
                ),
            },
            Case {
                name: "full-width override over an eligible core",
                core: yolo_core(512),
                mode: true,
                model_override: Some(r#"{"kind":"yolo","input_width":1536,"input_height":864}"#),
                frames: false,
                want: long_distance_json(
                    Some((1536, "yolo")),
                    (512, "yolo"),
                    Some(false),
                    Some(LD_WIDE),
                ),
            },
            Case {
                name: "stored on, inherits an ensemble core",
                core: ensemble_core(),
                mode: true,
                model_override: None,
                frames: true,
                want: long_distance_json(
                    Some((512, "ensemble")),
                    (512, "ensemble"),
                    Some(false),
                    Some(LD_ENSEMBLE),
                ),
            },
            Case {
                name: "stored on, inherits a full-width core",
                core: yolo_core(1536),
                mode: true,
                model_override: None,
                frames: false,
                want: long_distance_json(
                    Some((1536, "yolo")),
                    (1536, "yolo"),
                    Some(false),
                    Some(LD_WIDE),
                ),
            },
        ];
        let mut failures = Vec::new();
        for case in cases {
            let (mut state, store, _dir, _reg, _bus) = build_test_state(None).await;
            store_default_camera(&store, true).await;
            let mut camera = store.list_cameras().await.expect("list cameras")[0].clone();
            camera.behavior.long_distance_mode = case.mode;
            store.upsert_camera(&camera).await.expect("save the camera");
            if let Some(json) = case.model_override {
                store_model_override(&store, camera.id, json).await;
            }
            // Booted with the saved camera, so its override's layer is built.
            let saved = store.list_cameras().await.expect("list cameras");
            boot_inference(&mut state, case.core, &saved);
            if case.frames {
                let epoch = state.frame_stats.begin_session(camera.id);
                state
                    .frame_stats
                    .observe_frame(camera.id, epoch, chrono::Utc::now(), 512, 288);
            }
            let app = super::router(state);
            let got = long_distance_stats(&app, "/api/v1", None, camera.id).await;
            if got != (case.want.clone(), case.want.clone()) {
                failures.push(format!(
                    "{}: want {} in both reads, got single {} batch {}",
                    case.name, case.want, got.0, got.1
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// SPEC-093 — removing a saved override hands the camera back to the
    /// core's model in both directions, read through both admin routes.
    #[tokio::test]
    async fn long_distance_stats_follow_a_removed_override_back_to_the_core() {
        const ADMIN_SECRET: &[u8] = b"long-distance-stats-secret";
        let token = sign_admin_jwt(ADMIN_SECRET);
        let cases = [
            (
                "eligible override removed over an ensemble core",
                ensemble_core(),
                r#"{"kind":"yolo","input_width":1024,"input_height":576}"#,
                long_distance_json(Some((1024, "yolo")), (512, "ensemble"), Some(true), None),
                long_distance_json(
                    Some((512, "ensemble")),
                    (512, "ensemble"),
                    Some(false),
                    Some(LD_ENSEMBLE),
                ),
            ),
            (
                "ensemble override removed over an eligible core",
                yolo_core(512),
                r#"{"kind":"ensemble"}"#,
                long_distance_json(
                    Some((512, "ensemble")),
                    (512, "yolo"),
                    Some(false),
                    Some(LD_ENSEMBLE),
                ),
                long_distance_json(Some((512, "yolo")), (512, "yolo"), Some(true), None),
            ),
        ];
        let mut failures = Vec::new();
        for (name, core, model_override, with, without) in cases {
            let (mut state, store, _dir, _reg, _bus) = build_test_state(Some(ADMIN_SECRET)).await;
            store_default_camera(&store, true).await;
            let mut camera = store.list_cameras().await.expect("list cameras")[0].clone();
            camera.behavior.long_distance_mode = true;
            store.upsert_camera(&camera).await.expect("save the camera");
            store_model_override(&store, camera.id, model_override).await;
            // Booted with the override, so its layer is built.
            let saved = store.list_cameras().await.expect("list cameras");
            boot_inference(&mut state, core, &saved);
            let app = super::router(state);
            for (step, want) in [("with override", with), ("override removed", without)] {
                if step == "override removed" {
                    store_model_override(&store, camera.id, "null").await;
                }
                let got = long_distance_stats(&app, "/api/v1/admin", Some(&token), camera.id).await;
                if got != (want.clone(), want.clone()) {
                    failures.push(format!(
                        "{name}, {step}: want {want} in both reads, got single {} batch {}",
                        got.0, got.1
                    ));
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// PR422 — the effective pair reports the layer the router really runs
    /// the camera on. An override saved after the router booted was never
    /// built, so the camera runs on the core default, in either direction,
    /// and `in_effect`/`reason` follow that default. The inherited pair stays
    /// the core's. Read through both authenticated admin routes.
    #[tokio::test]
    async fn long_distance_stats_follow_the_layer_the_router_selected() {
        const ADMIN_SECRET: &[u8] = b"long-distance-router-secret";
        let token = sign_admin_jwt(ADMIN_SECRET);
        let yolo_1024 = r#"{"kind":"yolo","input_width":1024,"input_height":576}"#;
        let cases = [
            (
                "on: an unbuilt ensemble override over an eligible core",
                yolo_core(512),
                true,
                r#"{"kind":"ensemble"}"#,
                long_distance_json(Some((512, "yolo")), (512, "yolo"), Some(true), None),
            ),
            (
                "on: an unbuilt eligible override over an ensemble core",
                ensemble_core(),
                true,
                yolo_1024,
                long_distance_json(
                    Some((512, "ensemble")),
                    (512, "ensemble"),
                    Some(false),
                    Some(LD_ENSEMBLE),
                ),
            ),
            (
                "on: an unbuilt eligible override over a full-width core",
                yolo_core(1536),
                true,
                yolo_1024,
                long_distance_json(
                    Some((1536, "yolo")),
                    (1536, "yolo"),
                    Some(false),
                    Some(LD_WIDE),
                ),
            ),
            (
                "off: an unbuilt ensemble override",
                yolo_core(512),
                false,
                r#"{"kind":"ensemble"}"#,
                long_distance_json(Some((512, "yolo")), (512, "yolo"), Some(false), None),
            ),
        ];
        let mut failures = Vec::new();
        for (name, core, mode, model_override, want) in cases {
            let (app, store, _dir, _reg, _bus) =
                build_test_router_with_model(Some(ADMIN_SECRET), core).await;
            store_default_camera(&store, true).await;
            let mut camera = store.list_cameras().await.expect("list cameras")[0].clone();
            camera.behavior.long_distance_mode = mode;
            store.upsert_camera(&camera).await.expect("save the camera");
            store_model_override(&store, camera.id, model_override).await;
            let got = long_distance_stats(&app, "/api/v1/admin", Some(&token), camera.id).await;
            if got != (want.clone(), want.clone()) {
                failures.push(format!(
                    "{name}: want {want} in both reads, got single {} batch {}",
                    got.0, got.1
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// SPEC-093 — a stats row with no readable camera config still carries
    /// the object, so it still signals support: the core's model known, the
    /// camera-effective values and `in_effect` `null`, never guessed off.
    /// That holds for a frame-only camera that is not saved, a saved row
    /// this build cannot read, and every row while the store cannot list the
    /// cameras, which the next read after the store recovers resolves again.
    #[tokio::test]
    async fn long_distance_stats_report_unknown_values_without_a_readable_config() {
        let (mut state, store, _dir, _reg, _bus) = build_test_state(None).await;
        boot_inference(&mut state, wide_default_model(), &[]);
        store_default_camera(&store, true).await;
        let mut camera = store.list_cameras().await.expect("list cameras")[0].clone();
        camera.behavior.long_distance_mode = true;
        store.upsert_camera(&camera).await.expect("save the camera");
        let (id, orphan, undecodable) = (camera.id, camera.id + 1, camera.id + 2);
        let mut unreadable = camera.clone();
        unreadable.id = undecodable;
        store
            .upsert_camera(&unreadable)
            .await
            .expect("save a camera");
        sqlx::query(
            "UPDATE cameras SET config_json = json_set(config_json, '$.codec', 'av1') WHERE id = ?",
        )
        .bind(undecodable)
        .execute(store.pool())
        .await
        .expect("give it a codec this build cannot read");
        for cam in [id, orphan] {
            let epoch = state.frame_stats.begin_session(cam);
            state
                .frame_stats
                .observe_frame(cam, epoch, chrono::Utc::now(), 512, 288);
        }
        let app = super::router(state);
        let known = long_distance_json(Some((1024, "yolo")), (1024, "yolo"), Some(true), None);
        let unknown = long_distance_json(None, (1024, "yolo"), None, Some(LD_UNREAD));

        let mut failures = Vec::new();
        let mut check =
            |name: &str, got: (serde_json::Value, serde_json::Value), want: &serde_json::Value| {
                if got != (want.clone(), want.clone()) {
                    failures.push(format!(
                        "{name}: want {want} in both reads, got single {} batch {}",
                        got.0, got.1
                    ));
                }
            };
        check(
            "saved with frames",
            long_distance_stats(&app, "/api/v1", None, id).await,
            &known,
        );
        check(
            "frame-only orphan",
            long_distance_stats(&app, "/api/v1", None, orphan).await,
            &unknown,
        );
        check(
            "undecodable saved row",
            long_distance_stats(&app, "/api/v1", None, undecodable).await,
            &unknown,
        );

        sqlx::query("ALTER TABLE cameras RENAME TO cameras_away")
            .execute(store.pool())
            .await
            .expect("make the saved cameras unreadable");
        check(
            "store unreadable, camera with frames",
            long_distance_stats(&app, "/api/v1", None, id).await,
            &unknown,
        );
        // With the store unreadable the batch has frames only, so a frameless
        // camera answers on the single read alone, as its zone receipt does.
        let frameless = long_distance_stats(&app, "/api/v1", None, undecodable).await;
        check(
            "store unreadable, frameless camera (single read)",
            (frameless.0.clone(), frameless.0),
            &unknown,
        );

        sqlx::query("ALTER TABLE cameras_away RENAME TO cameras")
            .execute(store.pool())
            .await
            .expect("make the saved cameras readable again");
        check(
            "store recovered",
            long_distance_stats(&app, "/api/v1", None, id).await,
            &known,
        );
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// An admin JSON request from a loopback peer; its status.
    async fn send_admin(
        app: axum::Router,
        token: String,
        method: Method,
        uri: String,
        body: String,
    ) -> StatusCode {
        let mut req = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(body))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        app.oneshot(req).await.unwrap().status()
    }

    /// SPEC-088 — every full-camera writer saves inside the registry's
    /// boundary. An ONVIF port change reads the camera, waits on the camera,
    /// then persists: zones B saved and acknowledged while it waited survive
    /// it, or the store holds A while the registry reads B applied, and a
    /// later save of B reads applied without a new acknowledgement.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_network_rewrite_waiting_on_the_camera_keeps_a_zone_save() {
        use axum::response::IntoResponse;
        use nexus_pipeline::zone_application::zone_revision;
        const SECRET: &[u8] = b"network-rewrite-zone-save-secret";

        // The camera answers only once released, holding the handler
        // between its read and its write.
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let stub = {
            let (entered, release) = (entered.clone(), release.clone());
            axum::Router::new().fallback(move || {
                let (entered, release) = (entered.clone(), release.clone());
                async move {
                    entered.notify_one();
                    release.notified().await;
                    (StatusCode::OK, "<ok/>").into_response()
                }
            })
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, stub.into_make_service()).await;
        });

        let (state, store, _dir, _reg, _bus) = build_test_state(Some(SECRET)).await;
        let mut a_camera = fleet_test_camera(31, "cam-31");
        a_camera.zones = vec![snapshot_zone("a", 0.2)];
        a_camera.onvif = nexus_config::CameraOnvif {
            endpoint: Some(format!("http://{addr}/onvif/device_service")),
            username: Some("admin".into()),
            password: Some(uuid::Uuid::now_v7().to_string()),
        };
        store.upsert_camera(&a_camera).await.unwrap();
        let mut b_camera = a_camera.clone();
        b_camera.zones = vec![snapshot_zone("b", 0.3)];
        let b = zone_revision(&b_camera.zones);
        let frame_stats = state.frame_stats.clone();
        let registry = frame_stats.zone_application();
        let app = super::router(state);
        let token = sign_admin_jwt(SECRET);

        let rewrite = tokio::spawn(send_admin(
            app.clone(),
            token.clone(),
            Method::PUT,
            "/api/v1/admin/cameras/31/network/safe".into(),
            serde_json::json!({
                "action": "set_network_protocols",
                "protocols": [{ "name": "RTSP", "enabled": true, "port": 8554 }],
            })
            .to_string(),
        ));
        entered.notified().await;
        let saved_b = send_admin(
            app.clone(),
            token,
            Method::PUT,
            "/api/v1/cameras/31".into(),
            serde_json::to_string(&b_camera).unwrap(),
        )
        .await;
        assert_eq!(saved_b, StatusCode::OK);
        let g1 = registry.start(31, &b);
        let b_request = registry.current_request(31, g1).expect("g1 runs B");
        registry.acknowledge(31, g1, b_request, &b, chrono::Utc::now());
        release.notify_one();
        assert_eq!(rewrite.await.unwrap(), StatusCode::OK);

        let saved = store.list_cameras().await.unwrap().remove(0);
        assert_eq!(
            saved.ingest.url.port(),
            Some(8554),
            "the port rewrite landed"
        );
        assert_eq!(
            saved.zones, b_camera.zones,
            "the rewrite wrote back the zones it read before B was saved and acknowledged"
        );
    }

    /// SPEC-088 — what every read-modify-write of a camera's whole row must
    /// do: take the save lock before it reads the row, and commit and
    /// request only under it. Holds the lock for reading, so `writer` has to
    /// queue for it, and once it has (a queued writer takes every free
    /// permit, so `try_read` fails) checks it has not committed. Zone save
    /// `b_camera` then lands ahead of it, and the writer must write B's zones
    /// back, not a row it read before it queued. Returns the row it left.
    async fn write_behind_a_zone_save(
        store: &Store,
        registry: &nexus_pipeline::zone_application::ZoneApplicationRegistry,
        b_camera: &nexus_config::CameraConfig,
        writer: impl std::future::Future<Output = StatusCode> + Send + 'static,
    ) -> nexus_config::CameraConfig {
        let row = || async move {
            let cameras = store.list_cameras().await.unwrap();
            cameras.into_iter().find(|c| c.id == b_camera.id).unwrap()
        };
        let before = serde_json::to_value(row().await).unwrap();
        let reading = registry.saves().read().await;
        let writer = tokio::spawn(writer);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while registry.saves().try_read().is_ok() {
            assert!(
                !writer.is_finished() && std::time::Instant::now() < deadline,
                "the writer never queued for the save lock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let while_queued = serde_json::to_value(row().await).unwrap();
        store.upsert_camera(b_camera).await.unwrap();
        registry.request(
            b_camera.id,
            &nexus_pipeline::zone_application::zone_revision(&b_camera.zones),
            b_camera.ingest.enabled,
        );
        drop(reading);
        assert_eq!(writer.await.unwrap(), StatusCode::OK);
        assert_eq!(
            while_queued, before,
            "the writer committed before it held the save lock"
        );
        let after = row().await;
        assert_eq!(
            after.zones, b_camera.zones,
            "the writer wrote back zones it read before it held the save lock"
        );
        after
    }

    /// SPEC-088 — as above for a fleet push of text prompts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fleet_push_across_a_zone_save_keeps_the_save() {
        const SECRET: &[u8] = b"fleet-push-zone-save-secret";
        let (state, store, _dir, _reg, _bus) = build_test_state(Some(SECRET)).await;
        let mut b_camera = fleet_test_camera(1, "front");
        store.upsert_camera(&b_camera).await.unwrap();
        b_camera.zones = vec![snapshot_zone("b", 0.3)];
        let frame_stats = state.frame_stats.clone();
        let app = super::router(state);
        let push = async move {
            fleet_apply(&app, SECRET, "text_prompts", serde_json::json!(["person"]))
                .await
                .status()
        };
        let saved =
            write_behind_a_zone_save(&store, frame_stats.zone_application(), &b_camera, push).await;
        assert_eq!(saved.detector.prompts, vec!["person"], "the push landed");
    }

    /// SPEC-088 — as above for a fleet push of the detector config.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fleet_detector_config_across_a_zone_save_keeps_the_save() {
        const SECRET: &[u8] = b"fleet-detector-config-zone-save-secret";
        let (state, store, _dir, _reg, _bus) = build_test_state(Some(SECRET)).await;
        let mut b_camera = fleet_test_camera(1, "front");
        store.upsert_camera(&b_camera).await.unwrap();
        b_camera.zones = vec![snapshot_zone("b", 0.3)];
        let frame_stats = state.frame_stats.clone();
        let app = super::router(state);
        let push = async move {
            let model = serde_json::json!({ "kind": "yolo", "preset": "640" });
            fleet_apply(&app, SECRET, "detector_config", model)
                .await
                .status()
        };
        let saved =
            write_behind_a_zone_save(&store, frame_stats.zone_application(), &b_camera, push).await;
        assert_eq!(
            saved.detector.model_override.map(|m| m.kind).as_deref(),
            Some("yolo"),
            "the push landed"
        );
    }

    /// SPEC-088 — as above for a reprobe apply, which probes before it takes
    /// the lock and reads the rows it writes back only once it holds it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reprobe_apply_across_a_zone_save_keeps_the_save() {
        let onvif = serve_onvif_media_stub().await;
        let (mut state, store, _dir, _reg, _bus) = build_test_state(None).await;
        boot_inference(&mut state, wide_default_model(), &[]);
        let endpoint = format!("http://{onvif}/onvif/device_service");
        seed_onvif_camera(&store, 1, Some(&endpoint)).await;
        let mut b_camera = store.list_cameras().await.unwrap().remove(0);
        b_camera.zones = vec![snapshot_zone("b", 0.3)];
        let frame_stats = state.frame_stats.clone();
        let app = super::router(state);
        let apply = async move {
            let mut req = Request::builder()
                .method(Method::POST)
                .uri("/api/v1/admin/cameras/reprobe/apply")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"camera_ids":[1]}"#))
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            app.oneshot(req).await.unwrap().status()
        };
        let saved =
            write_behind_a_zone_save(&store, frame_stats.zone_application(), &b_camera, apply)
                .await;
        assert!(
            saved
                .ingest
                .analysis_url
                .is_some_and(|u| u.path().ends_with("/third")),
            "the reprobe landed"
        );
    }

    /// SPEC-088 — as above for an ONVIF network rewrite, which reads the
    /// camera and calls it before it takes the lock.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_network_rewrite_across_a_zone_save_keeps_the_save() {
        use axum::response::IntoResponse;
        const SECRET: &[u8] = b"network-rewrite-across-zone-save-secret";
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stub =
            axum::Router::new().fallback(|| async { (StatusCode::OK, "<ok/>").into_response() });
        tokio::spawn(async move {
            let _ = axum::serve(listener, stub.into_make_service()).await;
        });
        let (state, store, _dir, _reg, _bus) = build_test_state(Some(SECRET)).await;
        let mut b_camera = fleet_test_camera(31, "cam-31");
        b_camera.onvif = nexus_config::CameraOnvif {
            endpoint: Some(format!("http://{addr}/onvif/device_service")),
            username: Some("admin".into()),
            password: Some(uuid::Uuid::now_v7().to_string()),
        };
        store.upsert_camera(&b_camera).await.unwrap();
        b_camera.zones = vec![snapshot_zone("b", 0.3)];
        let frame_stats = state.frame_stats.clone();
        let rewrite = send_admin(
            super::router(state),
            sign_admin_jwt(SECRET),
            Method::PUT,
            "/api/v1/admin/cameras/31/network/safe".into(),
            serde_json::json!({
                "action": "set_network_protocols",
                "protocols": [{ "name": "RTSP", "enabled": true, "port": 8554 }],
            })
            .to_string(),
        );
        let saved =
            write_behind_a_zone_save(&store, frame_stats.zone_application(), &b_camera, rewrite)
                .await;
        assert_eq!(saved.ingest.url.port(), Some(8554), "the rewrite landed");
    }

    /// SPEC-089 — a camera write as the cloud and the local UI send it: the
    /// camera's JSON, with `expected_recording_policy_revision` beside it
    /// when given. Its status and JSON body.
    async fn send_camera(
        app: &axum::Router,
        token: &str,
        method: Method,
        uri: &str,
        mut camera: serde_json::Value,
        expected: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        if let Some(expected) = expected {
            camera["expected_recording_policy_revision"] = expected.into();
        }
        let mut req = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(camera.to_string()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, body)
    }

    /// SPEC-089 — camera `id` as `GET /api/v1/admin/cameras` lists it.
    async fn listed_camera(app: &axum::Router, token: &str, id: i64) -> serde_json::Value {
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/cameras")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let cameras: Vec<serde_json::Value> = serde_json::from_slice(&bytes).unwrap();
        cameras
            .into_iter()
            .find(|c| c["id"] == id)
            .expect("the camera is listed")
    }

    /// SPEC-089 — the engine's default camera created through the admin API
    /// with a revision of the client's own, which it must not keep; its id
    /// and the camera as listed.
    async fn create_policy_camera(app: &axum::Router, token: &str) -> (i64, serde_json::Value) {
        let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cfg = nexus_config::Config::load(repo_root.join(crate::DEFAULT_CONFIG))
            .expect("load the engine's default config");
        let mut camera = serde_json::to_value(&cfg.cameras[0]).unwrap();
        camera["recording_policy_revision"] = "client-chosen".into();
        let (status, created) = send_camera(
            app,
            token,
            Method::POST,
            "/api/v1/admin/cameras",
            camera,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{created}");
        let id = created["id"].as_i64().unwrap();
        let listed = listed_camera(app, token, id).await;
        assert_eq!(
            created["recording_policy_revision"], listed["recording_policy_revision"],
            "the create answers the revision it saved"
        );
        (id, listed)
    }

    fn with_policy(camera: &serde_json::Value, mode: &str) -> serde_json::Value {
        let mut camera = camera.clone();
        camera["recording_policy"] = serde_json::json!({ "mode": mode });
        camera
    }

    fn revision(camera: &serde_json::Value) -> String {
        camera["recording_policy_revision"]
            .as_str()
            .expect("a revision")
            .to_owned()
    }

    fn policy_conflict() -> (StatusCode, serde_json::Value) {
        (
            StatusCode::CONFLICT,
            serde_json::json!({ "error": "recording_policy_conflict" }),
        )
    }

    /// SPEC-089 — the compare-and-set rules of a camera write, one by one:
    /// the revision is the engine's; a supplied expected revision is checked
    /// even when the policy is unchanged; a policy change needs the current
    /// one and saves a new one with it; a refused write changes nothing and
    /// names no revision. The local route runs the same handler.
    #[tokio::test]
    async fn a_camera_write_compares_and_sets_the_recording_policy() {
        const SECRET: &[u8] = b"recording-policy-cas-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let (id, read) = create_policy_camera(&app, &token).await;
        let r0 = revision(&read);
        assert!(r0 != "client-chosen" && !r0.is_empty(), "{read}");
        assert_eq!(read.get("recording_policy"), None, "absent is legacy");
        let uri = format!("/api/v1/admin/cameras/{id}");

        // Policy unchanged, no expected revision: an unrelated edit lands, the
        // revision stays, a forged one is ignored, and an explicit default
        // legacy is the absent policy, kept as saved.
        let mut edit = with_policy(&read, "legacy");
        edit["name"] = "renamed".into();
        edit["recording_policy_revision"] = "forged".into();
        let (status, body) = send_camera(&app, &token, Method::PUT, &uri, edit, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let read = listed_camera(&app, &token, id).await;
        assert_eq!(read["name"], "renamed");
        assert_eq!(revision(&read), r0);
        assert_eq!(read.get("recording_policy"), None);

        // A supplied expected revision is checked even when nothing changes.
        let mut stale = read.clone();
        stale["name"] = "stale".into();
        let refused = send_camera(&app, &token, Method::PUT, &uri, stale, Some("old")).await;
        assert_eq!(refused, policy_conflict());
        // A policy change needs one.
        let shadow = with_policy(&read, "shadow");
        let refused = send_camera(&app, &token, Method::PUT, &uri, shadow.clone(), None).await;
        assert_eq!(refused, policy_conflict());
        assert_eq!(
            listed_camera(&app, &token, id).await,
            read,
            "a refused write changes nothing"
        );

        // With the current one, the policy and a new revision land in one
        // write, and nothing else moves.
        let (status, body) = send_camera(&app, &token, Method::PUT, &uri, shadow, Some(&r0)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let after = listed_camera(&app, &token, id).await;
        let r1 = revision(&after);
        assert_ne!(r1, r0);
        assert_eq!(revision(&body), r1, "the answer names the saved revision");
        assert_eq!(
            after["recording_policy"],
            serde_json::json!({ "mode": "shadow", "analysis_stale_after_ms": 10_000 })
        );
        let without_policy = |camera: &serde_json::Value| {
            let mut camera = camera.clone();
            let fields = camera.as_object_mut().unwrap();
            fields.remove("recording_policy");
            fields.remove("recording_policy_revision");
            camera
        };
        assert_eq!(
            without_policy(&after),
            without_policy(&read),
            "a policy change alters no detector, encoder or other field"
        );

        // The old revision is stale now, through the local route as well.
        let local = format!("/api/v1/cameras/{id}");
        let refused =
            send_camera(&app, &token, Method::PUT, &local, after.clone(), Some(&r0)).await;
        assert_eq!(refused, policy_conflict());
        let (status, _) =
            send_camera(&app, &token, Method::PUT, &local, after.clone(), Some(&r1)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed_camera(&app, &token, id).await,
            after,
            "an unchanged policy keeps its revision"
        );
    }

    /// SPEC-089 — the policy-only write: a rename another operator saved
    /// after this writer's read survives; a stale revision is a 409 that
    /// changes nothing; an unknown camera is a 404; the answer is the saved
    /// camera with the new policy and revision; the local route matches; and
    /// `recording_policy_write_v1` and the cloud's camera `settings.write`
    /// mapping both stand behind it.
    #[tokio::test]
    async fn a_policy_only_write_keeps_a_concurrent_rename() {
        use nexus_cloud_client::actor_token::{EnvelopeContext, VerifiedActor};
        const SECRET: &[u8] = b"recording-policy-write-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let (id, read) = create_policy_camera(&app, &token).await;
        let r0 = revision(&read);
        let policy_uri = format!("/api/v1/admin/cameras/{id}/recording-policy");
        let policy = |mode: &str, expected: &str| {
            serde_json::json!({
                "recording_policy": { "mode": mode },
                "expected_recording_policy_revision": expected,
            })
        };

        // Another operator renames the camera after this writer's read.
        let mut renamed = read.clone();
        renamed["name"] = "renamed by another operator".into();
        let uri = format!("/api/v1/admin/cameras/{id}");
        let (status, _) = send_camera(&app, &token, Method::PUT, &uri, renamed, None).await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = send_camera(
            &app,
            &token,
            Method::PUT,
            &policy_uri,
            policy("shadow", &r0),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let after = listed_camera(&app, &token, id).await;
        assert_eq!(after["name"], "renamed by another operator");
        assert_eq!(after["recording_policy"]["mode"], "shadow");
        let r1 = revision(&after);
        assert_ne!(r1, r0);
        assert_eq!(body, after, "the answer is the saved camera");

        // The old revision is stale: 409, nothing changes, locally too.
        for uri in [
            policy_uri.clone(),
            format!("/api/v1/cameras/{id}/recording-policy"),
        ] {
            let refused = send_camera(
                &app,
                &token,
                Method::PUT,
                &uri,
                policy("observed", &r0),
                None,
            )
            .await;
            assert_eq!(refused, policy_conflict(), "{uri}");
        }
        assert_eq!(listed_camera(&app, &token, id).await, after);
        let (status, _) = send_camera(
            &app,
            &token,
            Method::PUT,
            &format!("/api/v1/cameras/{id}/recording-policy"),
            policy("observed", &r1),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed_camera(&app, &token, id).await["recording_policy"]["mode"],
            "observed"
        );

        // An unknown camera, and a full camera body, are refused.
        let (status, _) = send_camera(
            &app,
            &token,
            Method::PUT,
            "/api/v1/admin/cameras/999999/recording-policy",
            policy("shadow", &r0),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) =
            send_camera(&app, &token, Method::PUT, &policy_uri, after.clone(), None).await;
        assert!(status.is_client_error(), "{status}");

        assert!(crate::cloud_tunnel::heartbeat_caps(None, false, false)
            .iter()
            .any(|c| c == "recording_policy_write_v1"));
        let allows = |perm: &str| {
            VerifiedActor {
                sub: "human".into(),
                role: "viewer".into(),
                perm: Some(perm.into()),
                jti: "jti".into(),
                org_id: "org".into(),
                actor_org_id: None,
            }
            .allows_rpc(
                EnvelopeContext {
                    method: "PUT",
                    path: "/admin/cameras/7/recording-policy",
                },
                Some(br#"{"recording_policy":{"mode":"observed"}}"#),
                false,
            )
        };
        assert!(allows("settings.write"));
        assert!(!allows("settings.read"));
    }

    /// SPEC-089 R-9 — two policy changes made from one read: exactly one
    /// lands, and the saved camera is the one it wrote.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_policy_changes_from_one_read_let_exactly_one_through() {
        const SECRET: &[u8] = b"recording-policy-race-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let (id, read) = create_policy_camera(&app, &token).await;
        let r0 = revision(&read);
        let write = |mode: &'static str| {
            let (app, token, read, r0) = (app.clone(), token.clone(), read.clone(), r0.clone());
            tokio::spawn(async move {
                let uri = format!("/api/v1/admin/cameras/{id}");
                let body = with_policy(&read, mode);
                (
                    mode,
                    send_camera(&app, &token, Method::PUT, &uri, body, Some(&r0)).await,
                )
            })
        };
        let (a, b) = (write("shadow"), write("observed"));
        let answers = [a.await.unwrap(), b.await.unwrap()];
        let landed: Vec<_> = answers
            .iter()
            .filter(|(_, (status, _))| *status == StatusCode::OK)
            .collect();
        assert_eq!(landed.len(), 1, "{answers:?}");
        assert!(
            answers
                .iter()
                .any(|(_, answer)| *answer == policy_conflict()),
            "{answers:?}"
        );
        let (mode, (_, body)) = landed[0];
        let saved = listed_camera(&app, &token, id).await;
        assert_eq!(saved["recording_policy"]["mode"], *mode);
        assert_eq!(revision(&saved), revision(body));
    }

    /// SPEC-089 — the two-operator race: B read the camera observed; A rolls
    /// it back to legacy; B's enable toggle, sent with B's cached observed
    /// policy and a stale or no expected revision, is refused and legacy
    /// stays. The rollback is a policy ABA (legacy, observed, legacy) and
    /// gets a new revision each time, so the first legacy's is stale too.
    #[tokio::test]
    async fn a_stale_enable_toggle_cannot_undo_a_rollback() {
        const SECRET: &[u8] = b"recording-policy-rollback-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let (id, read) = create_policy_camera(&app, &token).await;
        let uri = format!("/api/v1/admin/cameras/{id}");
        let r0 = revision(&read);
        let observed = with_policy(&read, "observed");
        let (status, _) = send_camera(&app, &token, Method::PUT, &uri, observed, Some(&r0)).await;
        assert_eq!(status, StatusCode::OK);
        let b_read = listed_camera(&app, &token, id).await;
        let r1 = revision(&b_read);

        let rollback = with_policy(&b_read, "legacy");
        let (status, _) = send_camera(&app, &token, Method::PUT, &uri, rollback, Some(&r1)).await;
        assert_eq!(status, StatusCode::OK, "A's rollback");
        let rolled_back = listed_camera(&app, &token, id).await;
        let r2 = revision(&rolled_back);
        assert!(r0 != r1 && r1 != r2 && r0 != r2, "{r0} {r1} {r2}");

        let mut toggle = b_read.clone();
        toggle["enabled"] = false.into();
        for expected in [Some(r1.as_str()), None] {
            let refused =
                send_camera(&app, &token, Method::PUT, &uri, toggle.clone(), expected).await;
            assert_eq!(refused, policy_conflict(), "B expecting {expected:?}");
        }
        let unchanged = rolled_back.clone();
        let refused = send_camera(&app, &token, Method::PUT, &uri, unchanged, Some(&r0)).await;
        assert_eq!(refused, policy_conflict(), "the first legacy's revision");
        assert_eq!(
            listed_camera(&app, &token, id).await,
            rolled_back,
            "legacy, enabled and A's revision intact"
        );
    }

    /// SPEC-089 — every camera writer other than the camera write itself
    /// (a reprobe apply, fleet pushes, an ONVIF network rewrite) keeps the
    /// camera's recording policy and its revision exactly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn other_camera_writers_keep_the_recording_policy_and_its_revision() {
        use axum::response::IntoResponse;
        use nexus_config::{RecordingPolicyConfig, RecordingPolicyMode};
        const SECRET: &[u8] = b"recording-policy-other-writers-secret";
        async fn policies(store: &Store) -> Vec<(i64, Option<RecordingPolicyConfig>, String)> {
            let cameras = store.list_cameras().await.unwrap();
            cameras
                .into_iter()
                .map(|c| {
                    let b = c.behavior;
                    (c.id, b.recording_policy, b.recording_policy_revision)
                })
                .collect()
        }
        let media = serve_onvif_media_stub().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let device = listener.local_addr().unwrap();
        let stub =
            axum::Router::new().fallback(|| async { (StatusCode::OK, "<ok/>").into_response() });
        tokio::spawn(async move {
            let _ = axum::serve(listener, stub.into_make_service()).await;
        });
        let (mut state, store, _dir, _reg, _bus) = build_test_state(Some(SECRET)).await;
        boot_inference(&mut state, wide_default_model(), &[]);
        for (id, addr, mode) in [
            (1, media, RecordingPolicyMode::Shadow),
            (31, device, RecordingPolicyMode::Observed),
        ] {
            let endpoint = format!("http://{addr}/onvif/device_service");
            seed_onvif_camera(&store, id, Some(&endpoint)).await;
            let mut camera = store.list_cameras().await.unwrap().pop().unwrap();
            camera.behavior.recording_policy = Some(RecordingPolicyConfig {
                mode,
                analysis_stale_after_ms: 4_000,
            });
            camera.behavior.recording_policy_revision = format!("rev-{id}");
            store.upsert_camera(&camera).await.unwrap();
        }
        let kept = policies(&store).await;
        let app = super::router(state);
        let token = sign_admin_jwt(SECRET);

        let reprobe = send_admin(
            app.clone(),
            token.clone(),
            Method::POST,
            "/api/v1/admin/cameras/reprobe/apply".into(),
            r#"{"camera_ids":[1]}"#.into(),
        )
        .await;
        assert_eq!(reprobe, StatusCode::OK);
        assert!(
            store.list_cameras().await.unwrap()[0]
                .ingest
                .analysis_url
                .is_some(),
            "the reprobe landed"
        );
        assert_eq!(policies(&store).await, kept, "a reprobe apply");

        let prompts =
            fleet_apply(&app, SECRET, "text_prompts", serde_json::json!(["person"])).await;
        assert_eq!(prompts.status(), StatusCode::OK);
        assert_eq!(policies(&store).await, kept, "a fleet text_prompts push");
        let model = serde_json::json!({ "kind": "yolo", "preset": "640" });
        let detector = fleet_apply(&app, SECRET, "detector_config", model).await;
        assert_eq!(detector.status(), StatusCode::OK);
        assert_eq!(policies(&store).await, kept, "a fleet detector_config push");

        let rewrite = send_admin(
            app,
            token,
            Method::PUT,
            "/api/v1/admin/cameras/31/network/safe".into(),
            serde_json::json!({
                "action": "set_network_protocols",
                "protocols": [{ "name": "RTSP", "enabled": true, "port": 8554 }],
            })
            .to_string(),
        )
        .await;
        assert_eq!(rewrite, StatusCode::OK);
        assert_eq!(
            store.list_cameras().await.unwrap()[1].ingest.url.port(),
            Some(8554),
            "the rewrite landed"
        );
        assert_eq!(policies(&store).await, kept, "an ONVIF network rewrite");
    }

    // Regression: the cloud UI sends `POST /api/v1/admin/cameras`
    // with a body that omits `id` (the server assigns it). Pre-fix
    // `CameraConfig.id` had no serde default, so axum's
    // `Json<CameraConfig>` extractor returned 422 and the operator
    // saw "edge returned status 422" from the api-gateway. The fix
    // adds `#[serde(default)]` to `id` so a missing id deserialises
    // to 0 — the same value `create_camera` force-assigns on insert.
    #[tokio::test]
    async fn cloud_tunnel_create_camera_accepts_body_without_id() {
        use axum::body::to_bytes;
        const ADMIN_SECRET: &[u8] = b"cloud-tunnel-create-no-id-secret";
        let (app, _store, _dir) = build_test_router(Some(ADMIN_SECRET)).await;
        let token = sign_admin_jwt(ADMIN_SECRET);

        // Cloud-UI shape: no `id`, codec pinned so the rtsp_probe
        // path is skipped (otherwise the handler would block on a
        // DESCRIBE against a non-routable address).
        let body = serde_json::json!({
            "name": "regression cam",
            "url": "rtsp://camera.invalid:554/stream",
            "codec": "h264",
        });
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/cameras")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(body.to_string()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        let status = res.status();
        let body_bytes = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        assert_eq!(
            status,
            StatusCode::OK,
            "POST /api/v1/admin/cameras without id must succeed; got {status} body={}",
            String::from_utf8_lossy(&body_bytes)
        );
        let cam: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(cam["name"], "regression cam");
        // SQLite assigns id 1 for the first row.
        assert!(
            cam["id"].as_i64().is_some_and(|i| i > 0),
            "engine should have stamped a server-assigned id; got {:?}",
            cam["id"]
        );
    }

    #[tokio::test]
    async fn camera_deletion_local_and_cloud_retries_audit_one_removal() {
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let id = store.list_cameras().await.unwrap()[0].id;
        let app = super::router(state);
        for prefix in ["/api/v1/admin", "/api/v1"] {
            let mut req = Request::builder()
                .method(Method::DELETE)
                .uri(format!("{prefix}/cameras/{id}"))
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert_eq!(res.status(), StatusCode::NO_CONTENT);
            assert!(store.list_cameras().await.unwrap().is_empty());
        }
        let audit = store
            .list_audit_for_resource("camera", &id.to_string(), 10)
            .await
            .unwrap();
        assert_eq!(
            audit.iter().filter(|e| e.action == "camera.delete").count(),
            1,
            "a retry must not record a second removal"
        );
    }

    #[tokio::test]
    async fn camera_deletion_resumes_without_another_request_after_restart() {
        use std::time::Duration;
        let (state, store, dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let camera = store.list_cameras().await.unwrap().remove(0);
        let id = camera.id;
        sqlx::query(
            "INSERT INTO motion_clips(camera_id, started_at, hot_handle, hot_path)
             VALUES (?, CURRENT_TIMESTAMP, 'local', 'pending')",
        )
        .bind(id)
        .execute(store.pool())
        .await
        .unwrap();
        let mut req = Request::builder()
            .method(Method::DELETE)
            .uri(format!("/api/v1/cameras/{id}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let app = super::router(state);
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        drop(res);
        // A stale client cannot recreate this ID while the old history drains.
        let mut put = Request::builder()
            .method(Method::PUT)
            .uri(format!("/api/v1/cameras/{id}"))
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&camera).unwrap()))
            .unwrap();
        put.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let response = app.oneshot(put).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        store.pool().close().await;
        let reopened = Arc::new(
            Store::open(&StoreConfig {
                url: format!("sqlite:{}", dir.path().join("nexus.db").display()),
                seed_from_config: false,
                ..StoreConfig::default()
            })
            .await
            .unwrap(),
        );
        assert!(reopened.list_cameras().await.unwrap().is_empty());
        let remaining = || {
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM cameras WHERE id = ?")
                .bind(id)
                .fetch_one(reopened.pool())
        };
        assert_eq!(remaining().await.unwrap(), 1, "ID reserved until cleanup");
        let task = tokio::spawn(crate::run_camera_cleanup(reopened.clone()));
        tokio::time::timeout(Duration::from_secs(5), async {
            while remaining().await.unwrap() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("startup must drain pending history without a new DELETE");
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(!reopened.cleanup_camera_batch().await.unwrap());
    }

    /// While one camera's row cannot be read, an edit or a delete of another
    /// camera still records what that camera was before. The pre-state read
    /// needed every row, so while any one could not be read every camera
    /// edit was audited as a create and every delete as the deletion of
    /// nothing.
    #[tokio::test]
    async fn a_camera_change_keeps_its_audit_before_state_while_another_row_is_unreadable() {
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let mut camera = store.list_cameras().await.expect("list cameras")[0].clone();
        let mut other = camera.clone();
        other.id += 1;
        store
            .upsert_camera(&other)
            .await
            .expect("store a second camera");
        sqlx::query(
            "UPDATE cameras SET config_json = json_set(config_json, '$.codec', 'av1') WHERE id = ?",
        )
        .bind(other.id)
        .execute(store.pool())
        .await
        .expect("give the second camera a codec this build cannot read");
        camera.name = "renamed".to_string();
        let app = super::router(state);
        let uri = format!("/api/v1/cameras/{}", camera.id);
        for (method, body) in [
            (
                Method::PUT,
                Body::from(serde_json::to_string(&camera).unwrap()),
            ),
            (Method::DELETE, Body::empty()),
        ] {
            let mut req = Request::builder()
                .method(method.clone())
                .uri(&uri)
                .header("content-type", "application/json")
                .body(body)
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert!(
                res.status().is_success(),
                "{method} {uri}: {}",
                res.status()
            );
        }

        let rows = store
            .list_audit_for_resource("camera", &camera.id.to_string(), 10)
            .await
            .expect("read the camera's audit rows");
        for (action, was) in [("camera.upsert", "Virtual"), ("camera.delete", "renamed")] {
            let before = rows
                .iter()
                .find(|e| e.action == action)
                .unwrap_or_else(|| panic!("a {action} audit row: {rows:?}"))
                .before_json
                .as_deref()
                .unwrap_or_default();
            assert!(
                before.contains(&format!("\"name\":\"{was}\"")),
                "{action} must record the camera it changed: {before:?}",
            );
        }
    }

    /// A camera write cannot store a number JSON has no literal for. `1e39`
    /// is beyond f32's range, so it parses to infinity, and `serde_json`
    /// writes that as `null`, which no later read of the row can parse. One
    /// such PUT used to answer 200 and leave every `list_cameras` failing.
    /// Both writes refuse it with 400 and leave the stored camera as it was.
    #[tokio::test]
    async fn a_camera_write_with_a_number_json_cannot_hold_is_refused() {
        use axum::body::to_bytes;
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let stored = store
            .list_cameras()
            .await
            .expect("fixture: a readable list");
        let before = serde_json::to_value(&stored).unwrap();
        let mut zone_vertex = before[0].clone();
        zone_vertex["zones"] = serde_json::json!([{
            "id": "z1",
            "name": "door",
            "polygon": [[1e39, 0.5], [0.1, 0.1], [0.2, 0.9]],
        }]);
        let mut threshold = before[0].clone();
        threshold["model_override"] = serde_json::json!({ "score_threshold": 1e39 });
        // Pinned so a create that is let through does not probe the URL.
        threshold["codec"] = serde_json::json!("h264");
        let app = super::router(state);
        for (method, uri, body) in [
            (
                Method::PUT,
                format!("/api/v1/cameras/{}", stored[0].id),
                zone_vertex,
            ),
            (Method::POST, "/api/v1/cameras".to_string(), threshold),
        ] {
            let mut req = Request::builder()
                .method(method.clone())
                .uri(&uri)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            let status = res.status();
            let text = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "{method} {uri} must refuse the number: {}",
                String::from_utf8_lossy(&text),
            );
            let after = store
                .list_cameras()
                .await
                .unwrap_or_else(|e| panic!("{method} {uri} must leave the list readable: {e}"));
            assert_eq!(
                serde_json::to_value(&after).unwrap(),
                before,
                "{method} {uri} must not write",
            );
        }
    }

    //
    // Each test stands up its own router so the inserted rows
    // (rules, motion_events, outbox entries) don't leak. We exercise
    // the HTTP round-trip rather than the handler fn directly so the
    // admin auth gate, the route layout, and the JSON shapes are all
    // covered end-to-end.
    // -------------------------------------------------------------------

    /// GET /api/v1/admin/delivery returns the seeded singleton row
    /// (migration 0007 seeds `enabled=1, schedule=null, tz=UTC`).
    #[tokio::test]
    async fn admin_delivery_get_returns_seeded_defaults() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"m7-admin-delivery-get-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/delivery")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["enabled"], serde_json::Value::Bool(true));
        assert_eq!(v["timezone"], serde_json::Value::String("UTC".into()));
        assert!(v["schedule"].is_null());
    }

    /// PUT /api/v1/admin/delivery writes a 7×48 schedule, then the
    /// follow-up GET reads it back. Round-trips through SQLite.
    #[tokio::test]
    async fn admin_delivery_put_then_get_round_trip() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"m7-admin-delivery-put-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);

        // Build a never-schedule then flip a single slot true so we
        // can detect a misindex in the round-trip.
        let mut grid = vec![vec![false; 48]; 7];
        grid[3][10] = true; // Thursday, 05:00–05:30
        let put_body = serde_json::json!({
            "enabled": true,
            "timezone": "America/Los_Angeles",
            "schedule": { "grid": grid },
        });
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/delivery")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(put_body.to_string()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // Now GET and confirm.
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/delivery")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["enabled"], serde_json::Value::Bool(true));
        assert_eq!(
            v["timezone"],
            serde_json::Value::String("America/Los_Angeles".into())
        );
        assert_eq!(v["schedule"]["grid"][3][10], serde_json::Value::Bool(true));
        assert_eq!(v["schedule"]["grid"][3][9], serde_json::Value::Bool(false));
    }

    /// PUT /api/v1/admin/delivery rejects an unknown IANA tz with a
    /// 400 so the operator catches typos at form-submit time
    /// (otherwise the policy silently falls back to UTC).
    #[tokio::test]
    async fn admin_delivery_put_rejects_unknown_timezone() {
        const SECRET: &[u8] = b"m7-admin-delivery-bad-tz-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let body = serde_json::json!({
            "enabled": true,
            "timezone": "Mars/Olympus_Mons",
            "schedule": null,
        });
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/delivery")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(body.to_string()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    /// Admin gate: PUT without a bearer is 401. The handler must
    /// never run; we don't bother checking the body.
    #[tokio::test]
    async fn admin_delivery_put_requires_bearer() {
        const SECRET: &[u8] = b"m7-admin-delivery-gate-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/delivery")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({"enabled": false}).to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }

    /// GET /api/v1/rules/{id}/delivery for a rule that has no
    /// override returns `inherited=true` with `policy=null` and an
    /// `effective` block resolved from global. Default seed:
    /// enabled=true, schedule=null → effective enabled=true,
    /// schedule=null.
    #[tokio::test]
    async fn rule_delivery_get_inherits_global_when_no_override() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"m7-rule-delivery-inherit-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;

        // Need an actual rule row so the FK check on
        // rule_delivery_policy_put would pass — but the GET path
        // also works for rule ids that don't exist (treated as
        // "inherit global"). Insert one anyway so the test mirrors
        // the realistic flow.
        store
            .upsert_rule(&nexus_config::RuleConfig {
                id: "rule_test".into(),
                name: "test rule".into(),
                predicate: nexus_config::RulePredicate {
                    when: "true".into(),
                    severity: "low".into(),
                },
                gates: nexus_config::RuleGates::default(),
                debounce: nexus_config::RuleDebounce {
                    min_track_age_ms: 0,
                    consecutive_frames: 1,
                    cooldown_ms: 0,
                    ..Default::default()
                },
                enabled: true,
                sinks: Vec::new(),
                verify: false,
                talk_down: None,
            })
            .await
            .unwrap();

        let req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/rules/rule_test/delivery")
            .body(Body::empty())
            .unwrap();
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(v["policy"].is_null(), "no override → policy must be null");
        assert_eq!(v["inherited"], serde_json::Value::Bool(true));
        assert_eq!(v["effective"]["enabled"], serde_json::Value::Bool(true));
        assert!(v["effective"]["schedule"].is_null());
    }

    /// PUT /api/v1/rules/{id}/delivery with a payload, then GET
    /// reads it back. `inherited` flips to false. The rule's own
    /// schedule REPLACES the (still-null) global one.
    #[tokio::test]
    async fn rule_delivery_put_then_get_round_trip() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"m7-rule-delivery-put-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        store
            .upsert_rule(&nexus_config::RuleConfig {
                id: "rule_put".into(),
                name: "put".into(),
                predicate: nexus_config::RulePredicate {
                    when: "true".into(),
                    severity: "low".into(),
                },
                gates: nexus_config::RuleGates::default(),
                debounce: nexus_config::RuleDebounce {
                    min_track_age_ms: 0,
                    consecutive_frames: 1,
                    cooldown_ms: 0,
                    ..Default::default()
                },
                enabled: true,
                sinks: Vec::new(),
                verify: false,
                talk_down: None,
            })
            .await
            .unwrap();

        let mut grid = vec![vec![false; 48]; 7];
        grid[0][24] = true; // Monday noon
        let put_body = serde_json::json!({
            "policy": { "enabled": true, "schedule": { "grid": grid } }
        });
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/rules/rule_put/delivery")
            .header(
                "authorization",
                format!("Bearer {}", sign_admin_jwt(SECRET)),
            )
            .header("content-type", "application/json")
            .body(Body::from(put_body.to_string()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);

        let req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/rules/rule_put/delivery")
            .body(Body::empty())
            .unwrap();
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["inherited"], serde_json::Value::Bool(false));
        assert_eq!(v["policy"]["enabled"], serde_json::Value::Bool(true));
        assert_eq!(
            v["policy"]["schedule"]["grid"][0][24],
            serde_json::Value::Bool(true)
        );
        // Rule schedule replaces global (which is null), so
        // `effective.schedule` mirrors the rule's grid exactly.
        assert_eq!(
            v["effective"]["schedule"]["grid"][0][24],
            serde_json::Value::Bool(true)
        );
    }

    /// PUT /api/v1/rules/{id}/delivery with `{"policy": null}`
    /// clears the override. GET then reports `inherited=true`.
    #[tokio::test]
    async fn rule_delivery_put_null_clears_override() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"m7-rule-delivery-clear-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        store
            .upsert_rule(&nexus_config::RuleConfig {
                id: "rule_clear".into(),
                name: "clear".into(),
                predicate: nexus_config::RulePredicate {
                    when: "true".into(),
                    severity: "low".into(),
                },
                gates: nexus_config::RuleGates::default(),
                debounce: nexus_config::RuleDebounce {
                    min_track_age_ms: 0,
                    consecutive_frames: 1,
                    cooldown_ms: 0,
                    ..Default::default()
                },
                enabled: true,
                sinks: Vec::new(),
                verify: false,
                talk_down: None,
            })
            .await
            .unwrap();

        // Set then clear.
        for body in [
            serde_json::json!({"policy":{"enabled":false}}),
            serde_json::json!({"policy": null}),
        ] {
            let mut req = Request::builder()
                .method(Method::PUT)
                .uri("/api/v1/rules/rule_clear/delivery")
                .header(
                    "authorization",
                    format!("Bearer {}", sign_admin_jwt(SECRET)),
                )
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let res = app.clone().oneshot(req).await.unwrap();
            assert_eq!(res.status(), StatusCode::NO_CONTENT);
        }

        let req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/rules/rule_clear/delivery")
            .body(Body::empty())
            .unwrap();
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["inherited"], serde_json::Value::Bool(true));
        assert!(v["policy"].is_null());
    }

    /// PUT /api/v1/rules/{id}/delivery for an unknown rule returns
    /// 404. The store layer surfaces NotFound; the handler maps to
    /// the right status (instead of leaking as a 500).
    #[tokio::test]
    async fn rule_delivery_put_unknown_rule_returns_404() {
        const SECRET: &[u8] = b"m7-rule-delivery-404-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/rules/no_such_rule/delivery")
            .header(
                "authorization",
                format!("Bearer {}", sign_admin_jwt(SECRET)),
            )
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({"policy":{"enabled":false}}).to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    /// GET /api/v1/events/{event_id}/delivery returns the outbox
    /// rows for that event. We hand-craft the outbox by going
    /// through the store's `record_event_and_enqueue` path so the
    /// returned rows match exactly what the dispatcher would see.
    #[tokio::test]
    async fn event_delivery_lists_outbox_rows() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"m7-event-delivery-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;

        // Need a camera so the event FK is satisfied.
        store
            .upsert_camera(&nexus_config::CameraConfig {
                id: 1,
                name: "front".into(),
                ingest: nexus_config::CameraIngest {
                    url: url::Url::parse("rtsp://127.0.0.1/s").unwrap(),
                    analysis_url: None,
                    enabled: true,
                    max_fps: 0,
                    codec: None,
                },
                detector: nexus_config::CameraDetector {
                    prompts: vec![],
                    visual_prompts: vec![],
                    model_override: None,
                },
                behavior: nexus_config::CameraBehavior {
                    parking_lot_mode: false,
                    anchor_ttl_secs: None,
                    ..Default::default()
                },
                onvif: Default::default(),
                talk_down: Default::default(),
                zones: vec![],
            })
            .await
            .unwrap();
        let ev = nexus_types::AlertEvent {
            event_id: uuid::Uuid::now_v7(),
            camera_id: 1,
            rule_id: "rule_event_delivery".into(),
            track_id: None,
            label: "person".into(),
            severity: nexus_types::Severity::Low,
            bbox: None,
            frame_id: 1,
            captured_at: chrono::Utc::now(),
            trace_id: "trace-test".into(),
            artifacts: nexus_types::Artifacts::default(),
            context: serde_json::Map::new(),
            frame_w: 0,
            frame_h: 0,
        };
        store
            .record_event_and_enqueue(&ev, &["webhook:foo"])
            .await
            .unwrap();

        let req = Request::builder()
            .method(Method::GET)
            .uri(format!("/api/v1/events/{}/delivery", ev.event_id))
            .body(Body::empty())
            .unwrap();
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let rows = v.as_array().expect("array");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["sink_id"], "webhook:foo");
        assert_eq!(rows[0]["status"], "pending");
        assert_eq!(rows[0]["attempts"], 0);
    }

    /// BUG-390: `GET /api/v1/stream/events` carries the stored `alerted`
    /// classification of each event, so a live consumer never has to guess it.
    /// An event with no stored row (record failed) carries no classification.
    #[tokio::test]
    async fn stream_events_carries_the_stored_disposition() {
        use futures::StreamExt;
        use nexus_bus::BusExt;
        let (app, store, _dir, _reg, bus) = build_test_router_full(None).await;
        seed_onvif_camera(&store, 1, None).await;
        let mk = |rule: &str| nexus_types::AlertEvent {
            event_id: uuid::Uuid::now_v7(),
            camera_id: 1,
            rule_id: rule.into(),
            track_id: None,
            label: "person".into(),
            severity: nexus_types::Severity::Low,
            bbox: None,
            frame_id: 1,
            captured_at: chrono::Utc::now(),
            trace_id: "trace-test".into(),
            artifacts: nexus_types::Artifacts::default(),
            context: serde_json::Map::new(),
            frame_w: 0,
            frame_h: 0,
        };
        let (audit, alert, unrecorded) = (mk("audit"), mk("alert"), mk("unrecorded"));
        store
            .record_event_and_enqueue_classified(&audit, &[], false)
            .await
            .unwrap();
        store
            .record_event_and_enqueue_classified(&alert, &[], true)
            .await
            .unwrap();

        let req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/stream/events")
            .body(Body::empty())
            .unwrap();
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let mut body = res.into_body().into_data_stream();
        for ev in [&audit, &alert, &unrecorded] {
            bus.publish(nexus_bus::topic::ALERT_EVENT, ev)
                .await
                .unwrap();
        }
        let mut seen = std::collections::HashMap::new();
        let mut text = String::new();
        while seen.len() < 3 {
            let chunk = tokio::time::timeout(std::time::Duration::from_secs(5), body.next())
                .await
                .expect("SSE frame within 5s")
                .expect("stream open")
                .expect("body chunk");
            text.push_str(&String::from_utf8_lossy(&chunk));
            while let Some(end) = text.find("\n\n") {
                let frame: String = text.drain(..end + 2).collect();
                if let Some(data) = frame.lines().find_map(|l| l.strip_prefix("data:")) {
                    let v: serde_json::Value = serde_json::from_str(data.trim()).unwrap();
                    seen.insert(v["rule_id"].as_str().unwrap().to_string(), v);
                }
            }
        }
        assert_eq!(seen["audit"]["alerted"], serde_json::json!(false));
        assert_eq!(seen["alert"]["alerted"], serde_json::json!(true));
        assert!(
            seen["unrecorded"].get("alerted").is_none(),
            "an unclassified event must not claim a disposition: {}",
            seen["unrecorded"]
        );
    }

    /// GET /api/v1/admin/sinks/health returns a card for every
    /// configured sink even when the outbox is empty. With no
    /// configured sinks and an empty outbox, `sinks` is `[]`.
    #[tokio::test]
    async fn sinks_health_empty_returns_window_grid() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"m7-sinks-health-empty-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/sinks/health")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let windows = v["windows"].as_array().expect("windows array");
        // We ship 1h + 24h windows by default.
        assert_eq!(windows.len(), 2);
        assert_eq!(windows[0]["label"], "1h");
        assert_eq!(windows[1]["label"], "24h");
        assert_eq!(v["sinks"].as_array().unwrap().len(), 0);
    }

    /// BUG-057 — the live-status endpoint exists and is authenticated. With
    /// no subscribed cameras it returns an empty list plus the stall
    /// threshold, so an operator can tell "nobody is watching" from "every
    /// source is dead" without reading engine source.
    #[tokio::test]
    async fn live_status_reports_the_stall_threshold_and_no_pumps() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"bug057-live-status-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/live/status")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["stall_after_s"], 5);
        assert_eq!(v["cameras"].as_array().expect("cameras array").len(), 0);
    }

    /// BUG-048 — the sinks-health response must carry drain-loop
    /// liveness, not just per-sink counts. An all-zero counts grid is
    /// ambiguous (quiet night vs. wedged dispatcher); `dispatcher.live`
    /// resolves it. No dispatcher runs in the test router, so this must
    /// report not-live rather than defaulting to healthy.
    #[tokio::test]
    async fn sinks_health_reports_dispatcher_liveness() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"m7-sinks-health-dispatcher-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/sinks/health")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();

        let d = &v["dispatcher"];
        assert!(d.is_object(), "response must carry a dispatcher block");
        assert_eq!(
            d["live"], false,
            "a dispatcher that never ticked must not read as live",
        );
        assert!(d["last_tick_age_ms"].is_null());
        assert!(d["last_tick_completed_ms"].is_null());
        assert_eq!(d["ticks_completed"], 0);
        assert_eq!(d["rows_processed"], 0);
        assert_eq!(
            d["stall_after_ms"],
            crate::api::DISPATCHER_STALL_AFTER.as_millis() as u64,
        );
    }

    /// Minimal reserved-sink double for the sinks-health test: any id,
    /// no-op delivery.
    struct ReservedTestSink {
        id: nexus_sinks::SinkId,
    }

    #[async_trait::async_trait]
    impl nexus_sinks::AlertSink for ReservedTestSink {
        fn kind(&self) -> &'static str {
            "cloud"
        }
        fn id(&self) -> &nexus_sinks::SinkId {
            &self.id
        }
        async fn deliver(
            &self,
            _event: &nexus_types::AlertEvent,
        ) -> Result<(), nexus_sinks::SinkError> {
            Ok(())
        }
    }

    /// Regression: a *reserved* (subsystem-owned) sink such as the
    /// always-on `cloud:console` audit sink is reported as `configured`,
    /// not badged as an orphaned dead-letter row. The health handler
    /// unions `reserved_ids()` into the configured set; before that fix
    /// the reserved sink — excluded from `SinkRegistry::ids()` — fell
    /// through to `configured: false` and the console rendered "orphan".
    #[tokio::test]
    async fn sinks_health_reserved_sink_is_configured_not_orphan() {
        use axum::body::to_bytes;
        const SECRET: &[u8] = b"m7-sinks-health-reserved-secret";
        let (app, _store, _dir, registry, _bus) = build_test_router_full(Some(SECRET)).await;
        registry.insert_reserved(Arc::new(ReservedTestSink {
            id: nexus_sinks::SinkId::new("cloud", "console").unwrap(),
        }));
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/sinks/health")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let sinks = v["sinks"].as_array().expect("sinks array");
        let row = sinks
            .iter()
            .find(|s| s["sink_id"] == "cloud:console")
            .expect("reserved cloud:console sink must appear in sinks-health");
        assert_eq!(
            row["configured"], true,
            "reserved sink must report `configured`, not orphan"
        );
    }

    /// POST /v1/admin/sinks/config/{kind}/{name}/test for a sink that
    /// isn't in the live registry returns 409 (not active). Proves the
    /// route is wired, sits behind the admin gate, and the not-active
    /// branch fires — `build_test_router` ships an empty `SinkRegistry`
    /// so every id resolves to "inactive".
    #[tokio::test]
    async fn sink_test_unknown_sink_returns_409() {
        const SECRET: &[u8] = b"m7-sink-test-409-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/sinks/config/webhook/nope/test")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);
    }

    /// M6 Phase 2 Step 2.9 — public auth-mode probe is reachable
    /// WITHOUT a bearer (anonymous visitors need to know how to
    /// log in) and returns the mode plus the two derived flags.
    /// `build_test_router` defaults to `Local`.
    #[tokio::test]
    async fn auth_info_is_public_and_returns_mode() {
        use axum::body::to_bytes;
        let (app, _store, _dir) = build_test_router(None).await;
        let req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/auth/info")
            .body(Body::empty())
            .unwrap();
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 4 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["mode"], "local");
        assert_eq!(v["allows_local"], true);
        assert_eq!(v["allows_oidc"], false);
        // M6 Phase 3 Step 3.3 UI — when OIDC isn't wired the
        // field is JSON null, NOT missing, so the SPA can rely
        // on `"oidc_display_name" in info` everywhere.
        assert!(v["oidc_display_name"].is_null());
    }

    // ---------------------------------------------------------------
    // M6 Phase 4 Step 4.2 + 4.3 — audit read endpoints.
    // ---------------------------------------------------------------

    /// `GET /api/v1/admin/audit/resource/{kind}/{id}` is gated by
    /// the admin bearer and returns rows for the requested
    /// (resource_kind, resource_id) pair newest-first.
    #[tokio::test]
    async fn audit_resource_endpoint_returns_rows_for_admin() {
        use axum::body::to_bytes;
        use nexus_store::audit::{AuditActorKind, AuditOutcome, NewAuditEntry};

        const SECRET: &[u8] = b"m6-audit-read-resource-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;

        // Seed two audit rows against `camera/42` directly via
        // the store (we don't need the full mutation pipeline —
        // we're testing the read path).
        let mut tx = store.pool().begin().await.unwrap();
        for action in ["camera.upsert", "camera.delete"] {
            store
                .record_audit_event(
                    &mut tx,
                    &NewAuditEntry {
                        actor_kind: Some(AuditActorKind::LocalUser),
                        actor_id: Some("7"),
                        actor_label: "user:7",
                        action,
                        resource_kind: Some("camera"),
                        resource_id: Some("42"),
                        before_json: None,
                        after_json: Some("{\"name\":\"cam\"}"),
                        outcome: AuditOutcome::Success,
                        ip: None,
                        user_agent: None,
                    },
                )
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();

        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/audit/resource/camera/42?limit=10")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let rows: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let arr = rows.as_array().expect("array");
        assert_eq!(arr.len(), 2);
        // Newest-first: camera.delete then camera.upsert.
        assert_eq!(arr[0]["action"], "camera.delete");
        assert_eq!(arr[1]["action"], "camera.upsert");
        assert_eq!(arr[0]["actor_kind"], "local_user");
        assert_eq!(arr[0]["outcome"], "success");
    }

    /// `GET /api/v1/admin/audit/resource/...` without a bearer is
    /// 401 even from loopback (a secret is configured).
    #[tokio::test]
    async fn audit_resource_endpoint_requires_bearer() {
        const SECRET: &[u8] = b"m6-audit-read-resource-no-bearer";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/audit/resource/camera/42")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }

    /// `GET /api/v1/admin/audit` filters by outcome.
    #[tokio::test]
    async fn audit_global_endpoint_filters_by_outcome() {
        use axum::body::to_bytes;
        use nexus_store::audit::{AuditActorKind, AuditOutcome, NewAuditEntry};

        const SECRET: &[u8] = b"m6-audit-read-global-outcome";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;

        let mut tx = store.pool().begin().await.unwrap();
        for outcome in [
            AuditOutcome::Success,
            AuditOutcome::Failure,
            AuditOutcome::Failure,
        ] {
            store
                .record_audit_event(
                    &mut tx,
                    &NewAuditEntry {
                        actor_kind: Some(AuditActorKind::LocalUser),
                        actor_id: Some("1"),
                        actor_label: "user:1",
                        action: "rule.upsert",
                        resource_kind: Some("rule"),
                        resource_id: Some("r1"),
                        before_json: None,
                        after_json: None,
                        outcome,
                        ip: None,
                        user_agent: None,
                    },
                )
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();

        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/audit?outcome=failure&limit=10")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["limit"], 10);
        assert_eq!(v["offset"], 0);
        let rows = v["rows"].as_array().expect("rows array");
        assert_eq!(rows.len(), 2);
        for r in rows {
            assert_eq!(r["outcome"], "failure");
        }
    }

    /// `GET /api/v1/admin/audit?outcome=bogus` returns 400 so a
    /// typo in the URL surfaces immediately rather than being
    /// silently dropped.
    #[tokio::test]
    async fn audit_global_endpoint_rejects_unknown_outcome() {
        const SECRET: &[u8] = b"m6-audit-read-bad-outcome";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/audit?outcome=bogus")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    // ===============================================================
    // M3.1 Phase H — visual prompts admin REST API
    // ===============================================================

    /// Smoke test: `GET /v1/admin/visual-prompts` requires the
    /// admin bearer (loopback bypass does NOT apply once an admin
    /// secret is configured). Confirms the route is reachable
    /// under the admin layer.
    #[tokio::test]
    async fn visual_prompts_list_requires_admin_auth() {
        const SECRET: &[u8] = b"m3-1-visual-prompts-auth";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/visual-prompts")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(
            res.status(),
            StatusCode::UNAUTHORIZED,
            "no bearer → 401 (loopback bypass disabled when secret configured)"
        );
    }

    /// `GET /v1/admin/visual-prompts` returns an empty JSON array
    /// when no prompts have been uploaded yet. Catches route-
    /// registration regressions where the path resolves but the
    /// handler isn't wired.
    #[tokio::test]
    async fn visual_prompts_list_empty_returns_empty_array() {
        const SECRET: &[u8] = b"m3-1-visual-prompts-list-empty";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/visual-prompts")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(v.is_array(), "response must be a JSON array");
        assert_eq!(v.as_array().unwrap().len(), 0);
    }

    /// `POST /v1/admin/visual-prompts` returns 503 with
    /// `encoder_not_configured` when no encoder model path is
    /// resolvable from `inference.model.pack_path`. The test
    /// harness builds the state with `encoder_model_path = None`,
    /// so this is the default no-encoder path.
    ///
    /// The handler validates required multipart fields (name,
    /// image) BEFORE checking the encoder path, so the test
    /// posts a real (tiny) PNG to make sure the 503 surfaces
    /// rather than a 400 "missing field" error.
    #[tokio::test]
    async fn visual_prompts_post_returns_503_when_encoder_unconfigured() {
        const SECRET: &[u8] = b"m3-1-visual-prompts-no-encoder";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        // Smallest valid PNG: 1×1 transparent pixel. We don't
        // need the encoder to actually run — the handler must
        // return 503 BEFORE it touches the encoder session, but
        // AFTER it validates the multipart fields.
        let png_1x1: &[u8] = &[
            0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, // PNG signature
            0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52, // IHDR chunk
            0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1F,
            0x15, 0xC4, 0x89, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x44, 0x41, // IDAT chunk
            0x54, 0x78, 0x9C, 0x62, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D,
            0xB4, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4E, 0x44, 0xAE, // IEND chunk
            0x42, 0x60, 0x82,
        ];
        let boundary = "------------------------testboundary";
        let mut body: Vec<u8> = Vec::new();
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"name\"\r\n\r\ntest-prompt\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"image\"; filename=\"a.png\"\r\nContent-Type: image/png\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(png_1x1);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/visual-prompts")
            .header(
                "content-type",
                format!("multipart/form-data; boundary={boundary}"),
            )
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(body))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(
            res.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "no encoder configured → 503",
        );
        let body = to_bytes(res.into_body(), 4096).await.unwrap();
        let s = String::from_utf8_lossy(&body);
        assert!(
            s.contains("encoder_not_configured"),
            "503 body must mention encoder_not_configured, got: {s}",
        );
    }

    /// `GET /v1/admin/cameras/{cid}/visual-prompts` against a
    /// camera that has no attachments returns an empty array
    /// (NOT 404 — the camera might not even exist in the test
    /// DB; the join-table query just returns no rows).
    #[tokio::test]
    async fn visual_prompts_list_for_unknown_camera_returns_empty() {
        const SECRET: &[u8] = b"m3-1-visual-prompts-unknown-cam";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/cameras/999/visual-prompts")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v.as_array().expect("array").len(), 0);
    }

    // ===============================================================
    // Phase 7.5 · Step 7.5.4 — fleet-settings apply endpoint
    // ===============================================================

    /// Minimal camera row for the fleet-apply tests.
    fn fleet_test_camera(id: nexus_types::CameraId, name: &str) -> nexus_config::CameraConfig {
        nexus_config::CameraConfig {
            id,
            name: name.into(),
            ingest: nexus_config::CameraIngest {
                url: url::Url::parse("rtsp://127.0.0.1/stream").unwrap(),
                analysis_url: None,
                enabled: true,
                max_fps: 0,
                codec: None,
            },
            detector: nexus_config::CameraDetector {
                prompts: vec![],
                visual_prompts: vec![],
                model_override: None,
            },
            behavior: nexus_config::CameraBehavior {
                parking_lot_mode: false,
                anchor_ttl_secs: None,
                ..Default::default()
            },
            onvif: Default::default(),
            talk_down: Default::default(),
            zones: vec![],
        }
    }

    /// POST a category payload to the fleet-apply route with an admin
    /// bearer from a loopback peer (matching the cloud-tunnel
    /// passthrough). The payload is wrapped in the `{effective,
    /// scope}` envelope the cloud api-gateway sends.
    async fn fleet_apply(
        app: &axum::Router,
        secret: &[u8],
        category: &str,
        effective: serde_json::Value,
    ) -> axum::http::Response<Body> {
        fleet_apply_scoped(app, secret, category, effective, "core").await
    }

    async fn fleet_apply_scoped(
        app: &axum::Router,
        secret: &[u8],
        category: &str,
        effective: serde_json::Value,
        scope_type: &str,
    ) -> axum::http::Response<Body> {
        let token = sign_admin_jwt(secret);
        let body = serde_json::json!({
            "effective": effective,
            "scope": { "type": scope_type, "id": "00000000-0000-0000-0000-000000000000" },
        });
        let mut req = Request::builder()
            .method(Method::POST)
            .uri(format!("/api/v1/admin/fleet/{category}"))
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(body.to_string()))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        app.clone().oneshot(req).await.unwrap()
    }

    /// Spin a throwaway HTTP server on an ephemeral loopback port that
    /// serves `bytes` at `GET /img` with the given content-type.
    /// Returns the bound address and the server task handle (kept
    /// alive by the caller via a binding). Stands in for a real Blob
    /// SAS endpoint in the fleet visual-prompt create-by-image tests.
    async fn serve_image_once(
        bytes: Vec<u8>,
        content_type: &'static str,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = axum::Router::new().route(
            "/img",
            axum::routing::get(move || {
                let bytes = bytes.clone();
                async move { ([(axum::http::header::CONTENT_TYPE, content_type)], bytes) }
            }),
        );
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (addr, handle)
    }

    /// `rules` overlay upserts by id and is idempotent: applying the
    /// same payload twice leaves exactly one rule row.
    #[tokio::test]
    async fn fleet_apply_rules_is_idempotent() {
        const SECRET: &[u8] = b"fleet-rules-idempotent-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let body = serde_json::json!([{
            "id": "fleet-1",
            "name": "Fleet person rule",
            "when": "object.label == 'person'",
            "severity": "low",
            "enabled": true,
        }]);

        let res = fleet_apply(&app, SECRET, "rules", body.clone()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["targets"], serde_json::json!(1));
        assert_eq!(store.list_rules().await.unwrap().len(), 1);

        // Second identical apply — still exactly one rule.
        let res = fleet_apply(&app, SECRET, "rules", body).await;
        assert_eq!(res.status(), StatusCode::OK);
        let rules = store.list_rules().await.unwrap();
        assert_eq!(rules.len(), 1, "overlay apply must be idempotent");
        assert_eq!(rules[0].id, "fleet-1");
        assert_eq!(rules[0].predicate.when, "object.label == 'person'");
    }

    /// `rules` with an invalid CEL `when` is rejected atomically with
    /// a 400 and nothing is persisted.
    #[tokio::test]
    async fn fleet_apply_rules_rejects_bad_cel() {
        const SECRET: &[u8] = b"fleet-rules-bad-cel-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let body = serde_json::json!([{
            "id": "fleet-bad",
            "name": "broken",
            "when": "(object.label",
            "severity": "low",
        }]);
        let res = fleet_apply(&app, SECRET, "rules", body).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert_eq!(store.list_rules().await.unwrap().len(), 0);
    }

    /// `text_prompts` is applied to every local camera regardless of
    /// scope, and is idempotent.
    #[tokio::test]
    async fn fleet_apply_text_prompts_targets_all_cameras() {
        const SECRET: &[u8] = b"fleet-text-prompts-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        store
            .upsert_camera(&fleet_test_camera(1, "front"))
            .await
            .unwrap();
        store
            .upsert_camera(&fleet_test_camera(2, "back"))
            .await
            .unwrap();

        let body = serde_json::json!(["person", "car"]);
        let res = fleet_apply(&app, SECRET, "text_prompts", body.clone()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["targets"], serde_json::json!(2));

        for cam in store.list_cameras().await.unwrap() {
            assert_eq!(cam.detector.prompts, vec!["person", "car"]);
        }

        // Idempotent re-apply leaves the same prompts.
        let res = fleet_apply(&app, SECRET, "text_prompts", body).await;
        assert_eq!(res.status(), StatusCode::OK);
        for cam in store.list_cameras().await.unwrap() {
            assert_eq!(cam.detector.prompts, vec!["person", "car"]);
        }
    }

    /// `detector_config` overlays a `ModelConfig` onto every camera's
    /// `model_override`.
    #[tokio::test]
    async fn fleet_apply_detector_config_sets_model_override() {
        const SECRET: &[u8] = b"fleet-detector-config-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        store
            .upsert_camera(&fleet_test_camera(1, "front"))
            .await
            .unwrap();

        let body = serde_json::json!({ "kind": "yolo", "preset": "640" });
        let res = fleet_apply(&app, SECRET, "detector_config", body).await;
        assert_eq!(res.status(), StatusCode::OK);

        let cam = &store.list_cameras().await.unwrap()[0];
        let model = cam
            .detector
            .model_override
            .as_ref()
            .expect("model_override set");
        assert_eq!(model.kind, "yolo");
        assert_eq!(model.preset, "640");
    }

    /// The fleet's `detector_config` is written into every camera's
    /// `model_override`, so a threshold JSON has no literal for would leave
    /// every camera row unreadable. It is refused with 400 before any camera
    /// is written.
    #[tokio::test]
    async fn fleet_apply_detector_config_refuses_a_number_json_cannot_hold() {
        const SECRET: &[u8] = b"fleet-detector-config-non-finite-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        store
            .upsert_camera(&fleet_test_camera(1, "front"))
            .await
            .unwrap();

        let body = serde_json::json!({ "kind": "yolo", "score_threshold": 1e39 });
        let res = fleet_apply(&app, SECRET, "detector_config", body).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        let cameras = store
            .list_cameras()
            .await
            .expect("the camera list must stay readable");
        assert!(cameras[0].detector.model_override.is_none());
    }

    /// SPEC-227 — a `size: "s"` detector config is refused, naming the
    /// missing file, while this core's pack lacks the small model for the
    /// shape; no camera is written, so each keeps the model it runs. Once the
    /// file is there the same push applies.
    #[tokio::test]
    async fn fleet_apply_detector_config_refuses_a_size_without_its_file() {
        const SECRET: &[u8] = b"fleet-detector-size-secret";
        let pack = tempfile::tempdir().unwrap();
        let host = nexus_config::ModelConfig {
            pack_path: Some(pack.path().to_path_buf()),
            ..Default::default()
        };
        let (app, store, _dir, _reg, _bus) = build_test_router_with_model(Some(SECRET), host).await;
        store
            .upsert_camera(&fleet_test_camera(1, "front"))
            .await
            .unwrap();

        let body = serde_json::json!({
            "kind": "yolo", "preset": "1024x576", "input_width": 1024, "input_height": 576,
            "size": "s",
        });
        let res = fleet_apply(&app, SECRET, "detector_config", body.clone()).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let why = String::from_utf8(
            to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(why.contains("yolo26s_1024x576.onnx"), "{why}");
        assert!(store.list_cameras().await.unwrap()[0]
            .detector
            .model_override
            .is_none());

        std::fs::write(pack.path().join("yolo26s_1024x576.onnx"), b"").unwrap();
        let res = fleet_apply(&app, SECRET, "detector_config", body).await;
        assert_eq!(res.status(), StatusCode::OK);
        let cam = &store.list_cameras().await.unwrap()[0];
        assert_eq!(
            cam.detector.model_override.as_ref().map(|m| m.size),
            Some(nexus_config::DetectorSize::S)
        );
    }

    /// SPEC-227 — a camera saved with a small `model_override` this core
    /// cannot run is refused the same way, and the saved camera is unchanged.
    #[tokio::test]
    async fn a_camera_save_with_an_unrunnable_size_is_refused() {
        let (app, store, _dir) = build_test_router(None).await;
        store_default_camera(&store, true).await;
        let saved = store.list_cameras().await.unwrap()[0].clone();
        let mut edit = saved.clone();
        edit.detector.model_override = Some(nexus_config::ModelConfig {
            size: nexus_config::DetectorSize::S,
            ..Default::default()
        });
        let (status, body) = put_camera_expecting(app, edit, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(store.list_cameras().await.unwrap()[0]
            .detector
            .model_override
            .is_none());
    }

    /// SPEC-290 — a Hailo chip holds one size, so a camera or a fleet push
    /// asking for the other is refused and nothing is saved.
    #[tokio::test]
    async fn a_size_other_than_the_hailo_cores_is_refused_on_save() {
        const SECRET: &[u8] = b"fleet-hailo-size-secret";
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_512x288_hailo.hef"), b"").unwrap();
        let host = nexus_config::InferenceConfig {
            ep_priority: vec!["hailo".into(), "cpu".into()],
            model: nexus_config::ModelConfig {
                pack_path: Some(pack.path().to_path_buf()),
                ..yolo_core(512)
            },
            ..Default::default()
        };
        let router = Arc::new(nexus_inference::InferenceRouter::build(&host, &[]).unwrap());

        let (mut state, store, _dir, _reg, _bus) = build_test_state(None).await;
        state.inference_router = router.clone();
        store_default_camera(&store, true).await;
        let mut edit = store.list_cameras().await.unwrap()[0].clone();
        edit.detector.model_override = Some(nexus_config::ModelConfig {
            size: nexus_config::DetectorSize::S,
            ..yolo_core(512)
        });
        let (status, body) = put_camera_expecting(super::router(state), edit, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.to_string().contains("one size"), "{body}");
        assert!(store.list_cameras().await.unwrap()[0]
            .detector
            .model_override
            .is_none());

        let (mut state, store, _dir, _reg, _bus) = build_test_state(Some(SECRET)).await;
        state.inference_router = router;
        store
            .upsert_camera(&fleet_test_camera(1, "front"))
            .await
            .unwrap();
        let app = super::router(state);

        let push = serde_json::json!({
            "kind": "yolo", "preset": "512x288", "input_width": 512, "input_height": 288,
            "size": "s",
        });
        let res = fleet_apply(&app, SECRET, "detector_config", push).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(store.list_cameras().await.unwrap()[0]
            .detector
            .model_override
            .is_none());
    }

    /// SPEC-227 — a small override saved while its file was there, and
    /// lost since (an update restages the pack), does not block an
    /// unrelated edit that resends it unchanged.
    #[tokio::test]
    async fn a_camera_save_keeping_its_saved_size_is_not_refused() {
        let (app, store, _dir) = build_test_router(None).await;
        store_default_camera(&store, true).await;
        let mut saved = store.list_cameras().await.unwrap()[0].clone();
        saved.detector.model_override = Some(nexus_config::ModelConfig {
            size: nexus_config::DetectorSize::S,
            ..Default::default()
        });
        store.upsert_camera(&saved).await.unwrap();
        let mut edit = saved.clone();
        edit.name = "renamed".into();
        let (status, body) = put_camera_expecting(app, edit, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(store.list_cameras().await.unwrap()[0].name, "renamed");
    }

    /// `delivery_settings` upserts the singleton row.
    #[tokio::test]
    async fn fleet_apply_delivery_settings_round_trips() {
        const SECRET: &[u8] = b"fleet-delivery-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let body = serde_json::json!({ "enabled": true, "timezone": "America/Los_Angeles" });
        let res = fleet_apply(&app, SECRET, "delivery_settings", body).await;
        assert_eq!(res.status(), StatusCode::OK);
        let settings = store.delivery_settings_get().await.unwrap();
        assert!(settings.enabled);
        assert_eq!(settings.timezone, "America/Los_Angeles");
    }

    /// SPEC-229: a fleet push carrying `override` stores it; a push without
    /// one ends it (ending removes the field). A local PUT keeps it.
    #[tokio::test]
    async fn fleet_apply_delivery_override_sets_and_ends() {
        const SECRET: &[u8] = b"fleet-delivery-override-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let held = nexus_types::DeliveryOverride {
            deliver: false,
            until: "2026-12-25T08:00:00Z".parse().unwrap(),
        };
        let body = serde_json::json!({
            "enabled": true,
            "timezone": "UTC",
            "override": { "deliver": false, "until": "2026-12-25T08:00:00Z" },
        });
        let res = fleet_apply(&app, SECRET, "delivery_settings", body).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            store
                .delivery_settings_get()
                .await
                .unwrap()
                .delivery_override,
            Some(held)
        );

        // The local Delivery tab saves without the field: the override stays.
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/admin/delivery")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                serde_json::json!({ "enabled": true, "timezone": "UTC", "schedule": null })
                    .to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            store
                .delivery_settings_get()
                .await
                .unwrap()
                .delivery_override,
            Some(held)
        );

        let body = serde_json::json!({ "enabled": true, "timezone": "UTC" });
        let res = fleet_apply(&app, SECRET, "delivery_settings", body).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            store
                .delivery_settings_get()
                .await
                .unwrap()
                .delivery_override,
            None
        );
    }

    /// `delivery_settings` with a bogus IANA timezone is a 400.
    #[tokio::test]
    async fn fleet_apply_delivery_settings_rejects_bad_tz() {
        const SECRET: &[u8] = b"fleet-delivery-bad-tz-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let body = serde_json::json!({ "enabled": true, "timezone": "Mars/Olympus_Mons" });
        let res = fleet_apply(&app, SECRET, "delivery_settings", body).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    /// `visual_prompts` referencing a name not present on this core
    /// AND carrying no `image_url` is a 400 (legacy attach-by-name
    /// miss — there's nothing to download or create from).
    #[tokio::test]
    async fn fleet_apply_visual_prompts_unknown_name_is_400() {
        const SECRET: &[u8] = b"fleet-vp-unknown-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let body = serde_json::json!([{ "name": "not-uploaded-yet" }]);
        let res = fleet_apply(&app, SECRET, "visual_prompts", body).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    /// `visual_prompts` create-by-image rejects a body whose bytes
    /// don't hash to the advertised `sha256` — the content-address
    /// integrity check fires before the encoder is ever touched, so
    /// this is a 400 even on a no-`ort` build.
    #[tokio::test]
    async fn fleet_apply_visual_prompts_image_sha_mismatch_is_400() {
        const SECRET: &[u8] = b"fleet-vp-sha-mismatch-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let (addr, _server) = serve_image_once(b"tampered-bytes".to_vec(), "image/png").await;
        let body = serde_json::json!([{
            "name": "blue-pallet",
            "sha256": "0000000000000000000000000000000000000000000000000000000000000000",
            "ext": "png",
            "image_url": format!("http://{addr}/img"),
        }]);
        let res = fleet_apply(&app, SECRET, "visual_prompts", body).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        // Verify gate runs before create — nothing persisted.
        assert!(store.list_visual_prompts().await.unwrap().is_empty());
    }

    /// `visual_prompts` create-by-image whose bytes DO hash to
    /// `sha256` clears the integrity gate and reaches the encoder. The
    /// unit harness builds `ApiState` with `encoder_model_path =
    /// None`, so the create path surfaces a 503
    /// (`encoder_not_configured`) rather than silently succeeding —
    /// proving the download → verify → create wiring runs end-to-end.
    #[tokio::test]
    async fn fleet_apply_visual_prompts_image_verified_reaches_encoder() {
        const SECRET: &[u8] = b"fleet-vp-verified-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let image = b"reference-image-bytes".to_vec();
        let sha = crate::fleet_apply::sha256_hex(&image);
        let (addr, _server) = serve_image_once(image, "image/png").await;
        let body = serde_json::json!([{
            "name": "blue-pallet",
            "sha256": sha,
            "ext": "png",
            "image_url": format!("http://{addr}/img"),
        }]);
        let res = fleet_apply(&app, SECRET, "visual_prompts", body).await;
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(store.list_visual_prompts().await.unwrap().is_empty());
    }

    /// `visual_prompts` create-by-image with an `image_url` whose host
    /// refuses the connection surfaces a 502 (bad gateway), keeping
    /// the cloud's per-target failure accounting honest.
    #[tokio::test]
    async fn fleet_apply_visual_prompts_image_fetch_failure_is_502() {
        const SECRET: &[u8] = b"fleet-vp-fetch-fail-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        // Bind + immediately drop a listener to get a port nothing is
        // listening on, so the GET is refused rather than hanging.
        let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead.local_addr().unwrap();
        drop(dead);
        let body = serde_json::json!([{
            "name": "blue-pallet",
            "sha256": "0000000000000000000000000000000000000000000000000000000000000000",
            "ext": "png",
            "image_url": format!("http://{dead_addr}/img"),
        }]);
        let res = fleet_apply(&app, SECRET, "visual_prompts", body).await;
        assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
        assert!(store.list_visual_prompts().await.unwrap().is_empty());
    }

    /// An unknown category segment is a 404.
    #[tokio::test]
    async fn fleet_apply_unknown_category_is_404() {
        const SECRET: &[u8] = b"fleet-unknown-category-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let res = fleet_apply(&app, SECRET, "bogus", serde_json::json!([])).await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    /// The fleet-apply route sits behind the admin gate: no bearer
    /// from a remote peer is a 401.
    const TD_UID: &str = "0190f3a2-7b1c-7e0a-9c55-3f2a1b4c5d6e";

    fn td_rule(id: &str, cooldown_ms: u64, td: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "id": id, "name": "td", "when": "object.label == 'person'", "severity": "low",
            "cooldown_ms": cooldown_ms, "talk_down": td,
        })
    }

    /// ADR-095 / D10: upsert refuses a bad talk-down (window not above the rule's
    /// cooldown, unknown speaker) and accepts a valid one.
    #[tokio::test]
    async fn upsert_rule_validates_talk_down() {
        let (app, store, _dir) = build_test_router(None).await;
        let put = |body: serde_json::Value| {
            let mut req = Request::builder()
                .method(Method::PUT)
                .uri("/api/v1/rules/td1")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(loopback_peer()));
            let app = app.clone();
            async move { app.oneshot(req).await.unwrap().status() }
        };
        let steps = serde_json::json!([{ "audio_uid": TD_UID }]);
        // window 30 s <= cooldown 60 s, with a second step to escalate to
        let two = serde_json::json!([{ "audio_uid": TD_UID }, { "audio_uid": TD_UID }]);
        let bad = td_rule("td1", 60_000, serde_json::json!({ "steps": two }));
        assert_eq!(put(bad).await, StatusCode::BAD_REQUEST);
        // unknown speaker
        let spk = td_rule(
            "td1",
            0,
            serde_json::json!({ "steps": steps, "speaker_id": 99 }),
        );
        assert_eq!(put(spk).await, StatusCode::BAD_REQUEST);
        // 0 steps
        let none = td_rule("td1", 0, serde_json::json!({ "steps": [] }));
        assert_eq!(put(none).await, StatusCode::BAD_REQUEST);
        assert!(store.list_rules().await.unwrap().is_empty());
        let ok = td_rule("td1", 0, serde_json::json!({ "steps": steps }));
        assert_eq!(put(ok).await, StatusCode::OK);
        assert!(store.list_rules().await.unwrap()[0].talk_down.is_some());
    }

    /// A rules push is this core's resolved effective rules whatever scope the
    /// operator applied from, and the cloud refuses a `speaker_id` on a
    /// non-core rule when it is saved (ADR-095). So a core-authored
    /// `speaker_id` applies under every envelope scope, and the talk-down
    /// shape is still checked under each. A speaker this core no longer has is
    /// accepted: the responder reports it as `no_speaker`, and one deleted
    /// speaker must not block every later rules push.
    #[tokio::test]
    async fn fleet_apply_rules_validates_talk_down() {
        const SECRET: &[u8] = b"fleet-rules-talkdown-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let steps = serde_json::json!([{ "audio_uid": TD_UID }]);
        let two = serde_json::json!([{ "audio_uid": TD_UID }, { "audio_uid": TD_UID }]);
        let bad_window = serde_json::json!([td_rule(
            "a",
            60_000,
            serde_json::json!({ "steps": two, "speaker_id": 1 })
        )]);
        for scope in ["org", "site", "camera", "core"] {
            let res = fleet_apply_scoped(&app, SECRET, "rules", bad_window.clone(), scope).await;
            assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{scope}");
        }
        assert!(store.list_rules().await.unwrap().is_empty());
        let with_speaker = serde_json::json!([td_rule(
            "a",
            0,
            serde_json::json!({ "steps": steps, "speaker_id": 1 })
        )]);
        for scope in ["org", "site", "camera", "core"] {
            let res = fleet_apply_scoped(&app, SECRET, "rules", with_speaker.clone(), scope).await;
            assert_eq!(res.status(), StatusCode::OK, "{scope}");
            let rules = store.list_rules().await.unwrap();
            assert_eq!(rules[0].talk_down.as_ref().unwrap().speaker_id, Some(1));
        }
        // org-wide rule without a speaker applies; an unknown uid is accepted.
        let ok = serde_json::json!([td_rule("a", 0, serde_json::json!({ "steps": steps }))]);
        let res = fleet_apply_scoped(&app, SECRET, "rules", ok, "org").await;
        assert_eq!(res.status(), StatusCode::OK);
        assert!(store.list_rules().await.unwrap()[0].talk_down.is_some());
        let unknown_speaker = serde_json::json!([td_rule(
            "a",
            0,
            serde_json::json!({ "steps": steps, "speaker_id": 99 })
        )]);
        let res = fleet_apply_scoped(&app, SECRET, "rules", unknown_speaker, "core").await;
        assert_eq!(res.status(), StatusCode::OK);
        let rules = store.list_rules().await.unwrap();
        assert_eq!(rules[0].talk_down.as_ref().unwrap().speaker_id, Some(99));
    }

    #[tokio::test]
    async fn fleet_apply_requires_admin_bearer() {
        const SECRET: &[u8] = b"fleet-gate-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/fleet/rules")
            .header("content-type", "application/json")
            .body(Body::from("[]"))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(remote_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }

    /// REPLACE semantics: a fleet apply that drops a rule from the
    /// payload deletes that rule locally (it is not merely additive).
    #[tokio::test]
    async fn fleet_apply_rules_replace_deletes_unlisted() {
        const SECRET: &[u8] = b"fleet-rules-replace-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;

        // Apply two rules.
        let two = serde_json::json!([
            { "id": "a", "name": "A", "when": "object.label == 'person'", "severity": "low", "enabled": true },
            { "id": "b", "name": "B", "when": "object.label == 'car'", "severity": "low", "enabled": true },
        ]);
        let res = fleet_apply(&app, SECRET, "rules", two).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(store.list_rules().await.unwrap().len(), 2);

        // Re-apply with only one — the other must be deleted.
        let one = serde_json::json!([
            { "id": "a", "name": "A", "when": "object.label == 'person'", "severity": "low", "enabled": true },
        ]);
        let res = fleet_apply(&app, SECRET, "rules", one).await;
        assert_eq!(res.status(), StatusCode::OK);
        let rules = store.list_rules().await.unwrap();
        assert_eq!(rules.len(), 1, "replace must delete unlisted rules");
        assert_eq!(rules[0].id, "a");
    }

    /// Every successful apply records a per-category fleet-managed
    /// marker (the local UI's "Fleet-managed" badge source) carrying
    /// the canonical hash of the applied payload and the apply scope.
    #[tokio::test]
    async fn fleet_apply_records_managed_marker() {
        const SECRET: &[u8] = b"fleet-marker-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let payload = serde_json::json!([
            { "id": "a", "name": "A", "when": "object.label == 'person'", "severity": "low", "enabled": true },
        ]);
        let res = fleet_apply(&app, SECRET, "rules", payload.clone()).await;
        assert_eq!(res.status(), StatusCode::OK);

        let markers = store.list_fleet_managed_markers().await.unwrap();
        let marker = markers
            .iter()
            .find(|m| m.category == "rules")
            .expect("rules marker recorded");
        assert_eq!(marker.scope_type.as_deref(), Some("core"));
        assert_eq!(
            marker.scope_id.as_deref(),
            Some("00000000-0000-0000-0000-000000000000")
        );
        assert_eq!(
            marker.effective_sha256.as_deref(),
            Some(crate::fleet_hash::sha256_canonical(&payload).as_str()),
            "marker carries the canonical hash of the applied payload"
        );
    }

    /// `GET /v1/admin/fleet/managed` lists the recorded markers.
    #[tokio::test]
    async fn fleet_managed_list_endpoint() {
        const SECRET: &[u8] = b"fleet-managed-list-secret";
        let (app, _store, _dir) = build_test_router(Some(SECRET)).await;

        // Nothing managed yet → empty list.
        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/fleet/managed")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["managed"].as_array().expect("array").len(), 0);

        // After an apply the category shows up.
        let payload = serde_json::json!({ "enabled": true, "timezone": "UTC" });
        let res = fleet_apply(&app, SECRET, "delivery_settings", payload).await;
        assert_eq!(res.status(), StatusCode::OK);

        let token = sign_admin_jwt(SECRET);
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/admin/fleet/managed")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let managed = v["managed"].as_array().expect("array");
        assert!(managed.iter().any(|m| m["category"] == "delivery_settings"));
    }

    /// SPEC-223: both rules reads, the console's `/admin/rules` among them,
    /// list each rule's `unresolved_zones`; a saved zone clears its entry.
    #[tokio::test]
    async fn the_rules_read_reports_zones_a_camera_does_not_have() {
        const SECRET: &[u8] = b"rules-zone-report-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        let mut cam = fleet_test_camera(1, "front");
        store.upsert_camera(&cam).await.unwrap();
        for rule in [
            serde_json::json!({ "id": "r1", "name": "gated", "when": "true",
                "severity": "low", "zones": ["dock"] }),
            serde_json::json!({ "id": "r2", "name": "open", "when": "true", "severity": "low" }),
        ] {
            let rule: nexus_config::RuleConfig = serde_json::from_value(rule).unwrap();
            store.upsert_rule(&rule).await.unwrap();
        }
        let read = |uri: &'static str| {
            let app = app.clone();
            async move {
                let mut req = Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .header(
                        "authorization",
                        format!("Bearer {}", sign_admin_jwt(SECRET)),
                    )
                    .body(Body::empty())
                    .unwrap();
                req.extensions_mut().insert(ConnectInfo(loopback_peer()));
                let res = app.oneshot(req).await.unwrap();
                assert_eq!(res.status(), StatusCode::OK, "{uri}");
                let bytes = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
                let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                v.as_array()
                    .expect("array")
                    .iter()
                    .map(|r| (r["id"].clone(), r["unresolved_zones"].clone()))
                    .collect::<Vec<_>>()
            }
        };
        for uri in ["/api/v1/rules", "/api/v1/admin/rules"] {
            assert_eq!(
                read(uri).await,
                [
                    (
                        "r1".into(),
                        serde_json::json!([{ "camera_id": 1, "zone_id": "dock" }])
                    ),
                    ("r2".into(), serde_json::json!([])),
                ],
                "{uri}"
            );
        }
        cam.zones = vec![nexus_config::ZoneConfig {
            id: "dock".into(),
            name: "dock".into(),
            polygon: vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0)],
            kind: nexus_config::ZoneKind::Inclusion,
            min_bbox_area_px_override: None,
        }];
        store.upsert_camera(&cam).await.unwrap();
        assert_eq!(
            read("/api/v1/admin/rules").await[0].1,
            serde_json::json!([])
        );
    }

    /// REPLACE semantics for `visual_prompts`: a prompt currently
    /// attached but absent from the fleet payload is detached.
    #[tokio::test]
    async fn fleet_apply_visual_prompts_replace_detaches_unlisted() {
        const SECRET: &[u8] = b"fleet-vp-replace-secret";
        let (app, store, _dir) = build_test_router(Some(SECRET)).await;
        store
            .upsert_camera(&fleet_test_camera(1, "front"))
            .await
            .unwrap();

        // Two local prompts, both attached to the camera.
        let embedding = [0.1f32, 0.2, 0.3];
        let vp_a = store
            .create_visual_prompt(&nexus_store::NewVisualPrompt {
                name: "alpha",
                description: None,
                image_path: "/tmp/a.jpg",
                image_sha256: "a",
                embedding: &embedding,
                encoder_model_id: "test",
            })
            .await
            .unwrap();
        let vp_b = store
            .create_visual_prompt(&nexus_store::NewVisualPrompt {
                name: "beta",
                description: None,
                image_path: "/tmp/b.jpg",
                image_sha256: "b",
                embedding: &embedding,
                encoder_model_id: "test",
            })
            .await
            .unwrap();
        store.attach_camera_visual_prompt(1, vp_a).await.unwrap();
        store.attach_camera_visual_prompt(1, vp_b).await.unwrap();
        assert_eq!(
            store.list_camera_visual_prompt_ids(1).await.unwrap().len(),
            2
        );

        // Apply a fleet payload listing only "alpha".
        let body = serde_json::json!([{ "name": "alpha" }]);
        let res = fleet_apply(&app, SECRET, "visual_prompts", body).await;
        assert_eq!(res.status(), StatusCode::OK);

        let attached = store.list_camera_visual_prompt_ids(1).await.unwrap();
        assert_eq!(attached, vec![vp_a], "beta must be detached by replace");
    }

    /// `config/single-camera.toml` (the engine's `DEFAULT_CONFIG`) has
    /// a `[runtime.clips]` table with no `recorder` key, so `RecorderKind`'s
    /// `#[default] Stub` boots: an engine with an enabled camera whose clips
    /// are 0-byte placeholders. Drives the health body with the recorder
    /// that boot really builds and the store boot seeds, before any frame,
    /// so a renamed `kind()` cannot silently disarm it.
    ///
    /// Computed as a `gstreamer` build computes it
    /// ([`crate::cloud_tunnel::EngineHealth::with_real_recorder`] given
    /// `true`), so it runs in default-feature CI; `cloud_tunnel` tests the
    /// feature gate.
    /// Asserts on the recorder issue, never on `status == "ok"`: the
    /// detector registry is process-global and a sibling test may have
    /// written it (BUG-159).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_config_without_a_recorder_key_boots_the_stub_and_local_health_says_so() {
        let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cfg = nexus_config::Config::load(repo_root.join(crate::DEFAULT_CONFIG))
            .expect("load the engine's default config");
        assert_eq!(
            cfg.runtime.clips.recorder,
            nexus_config::RecorderKind::Stub,
            "no `recorder` key must resolve to the Stub default"
        );
        assert!(
            cfg.cameras.iter().any(|c| c.ingest.enabled),
            "the default config must boot at least one enabled camera"
        );

        let dir = tempfile::tempdir().expect("tempdir");
        let store = std::sync::Arc::new(
            nexus_store::Store::open(&nexus_config::StoreConfig {
                url: format!("sqlite://{}?mode=rwc", dir.path().join("f6a.db").display()),
                ..nexus_config::StoreConfig::default()
            })
            .await
            .expect("store"),
        );
        store
            .seed_from_config_if_empty(&cfg)
            .await
            .expect("seed the store as boot does");
        let (recorder, webrtc, _analysis) = crate::build_recorder(
            &cfg.runtime.clips.recorder,
            store.clone(),
            &dir.path().join("clips"),
            &cfg.cameras,
            cfg.inference.model.input_width,
            &booted_router(cfg.inference.model.clone(), &cfg.cameras),
            cfg.runtime.clips.pre_roll_secs,
            cfg.runtime.decode.mode,
            Arc::new(nexus_bus::BroadcastBus::new(64)),
            Arc::new(crate::usb_watch::UsbRegistry::new()),
            nexus_pipeline::recorder::PreferredUsbLabel::default(),
            cfg.runtime.clips.alert_clips.clone(),
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
            Arc::new(nexus_pipeline::DecodeHealthRegistry::new()),
            Arc::new(nexus_pipeline::AnalysisStreamRegistry::new()),
        )
        .await
        .expect("build_recorder");
        assert_eq!(recorder.kind(), "stub", "boot must construct the stub");
        assert!(
            !nexus_types::HdTransport::all()
                .into_iter()
                .any(|t| webrtc.can_publish(t)),
            "the stub's WebRTC bridge drops every HD start, so the heartbeat must not offer HD"
        );

        let health = crate::cloud_tunnel::EngineHealth::with_real_recorder(
            true,
            recorder,
            store,
            crate::live_view::LiveViewManager::new(
                Arc::new(nexus_pipeline::LatestFrameCache::new()),
                Arc::new(nexus_cloud_client::TunnelOutbox::new()),
            ),
            crate::reconciler::HandleMap::default(),
        );
        let body = super::health_body(health.rollup().await, true);
        let issue = body["issues"]
            .as_array()
            .and_then(|issues| issues.iter().find(|i| i["component"] == "recorder"))
            .unwrap_or_else(|| {
                panic!("/api/v1/health must report a stub behind an enabled camera: {body}")
            });
        assert_eq!(issue["code"], "recorder_stub", "{body}");
        assert_eq!(body["status"], "degraded", "{body}");
    }

    /// `GET /api/v1/health` through the full router, with the caller's
    /// bearer when there is one.
    async fn get_health(app: axum::Router, bearer: Option<&str>) -> serde_json::Value {
        use axum::body::to_bytes;
        let mut req = Request::builder().method(Method::GET).uri("/api/v1/health");
        if let Some(token) = bearer {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        let res = app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK, "degraded is still HTTP 200");
        let body = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    /// The first camera of the engine's default config, stored with
    /// `ingest.enabled` set to `enabled`.
    async fn store_default_camera(store: &Store, enabled: bool) {
        let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cfg = nexus_config::Config::load(repo_root.join(crate::DEFAULT_CONFIG))
            .expect("load the engine's default config");
        let mut camera = cfg.cameras[0].clone();
        camera.ingest.enabled = enabled;
        store
            .upsert_camera(&camera)
            .await
            .expect("store the camera");
    }

    /// The roll-up's issues apart from the detector's. The detector
    /// registry is process-global and a sibling test may write it between
    /// two reads (BUG-159).
    fn non_detector_issues(
        health: &nexus_cloud_protocol::v1::EdgeHealth,
    ) -> Vec<serde_json::Value> {
        health
            .issues
            .iter()
            .flatten()
            .filter(|i| i.component != "detector")
            .map(|i| serde_json::json!({ "component": i.component, "code": i.code, "detail": i.detail }))
            .collect()
    }

    /// `GET /api/v1/health` reports the roll-up it shares with the
    /// heartbeat, not a list of its own: a stub behind an enabled camera is
    /// on it, and a stub behind only a disabled camera is not. Fails if the
    /// handler drops the roll-up or computes any part of it apart.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_health_reports_the_shared_roll_up() {
        for enabled in [true, false] {
            let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
            store_default_camera(&store, enabled).await;
            let health = state.health.clone();

            let body = get_health(super::router(state), None).await;
            let local: Vec<serde_json::Value> = body["issues"]
                .as_array()
                .expect("issues array")
                .iter()
                .filter(|i| i["component"] != "detector")
                .cloned()
                .collect();
            assert_eq!(local, non_detector_issues(&health.rollup().await), "{body}");
            assert_eq!(
                local.iter().any(|i| i["code"] == "recorder_stub"),
                enabled,
                "a stub behind an enabled camera, and only then: {body}",
            );
        }
    }

    /// `GET /api/v1/health` must answer while the store's pool is exhausted,
    /// and answer the way an unread camera list answers: a stub is still
    /// reported, saying the list could not be read. A pool acquire waits up
    /// to 30 s, and the installer's health probe gives the whole request,
    /// connect included, 2 s (`curl -m 2` in `wait_for_health`). So the
    /// answer must come inside 1.5 s: the store read's 1 s bound and half a
    /// second to spare. A bound equal to the installer's would pass a store
    /// read that took all of it. The host-metrics snapshot is taken once
    /// first, so the bound measures the request and not the one-time GPU
    /// probe (`system_profiler` on macOS, 1 to 3 s).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_health_answers_while_the_store_pool_is_exhausted() {
        const ANSWER_WITHIN: std::time::Duration = std::time::Duration::from_millis(1500);
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        store_default_camera(&store, true).await;
        let _ = crate::system_metrics::snapshot();
        let mut held = Vec::new();
        for _ in 0..store.pool().options().get_max_connections() {
            held.push(
                store
                    .pool()
                    .acquire()
                    .await
                    .expect("hold a pool connection"),
            );
        }

        let body = tokio::time::timeout(ANSWER_WITHIN, get_health(super::router(state), None))
            .await
            .expect("/api/v1/health must answer with the installer's probe to spare");
        let issue = body["issues"]
            .as_array()
            .and_then(|issues| issues.iter().find(|i| i["code"] == "recorder_stub"))
            .unwrap_or_else(|| panic!("an unread camera list keeps the stub reported: {body}"));
        assert!(
            issue["detail"]
                .as_str()
                .unwrap_or_default()
                .contains("could not be read"),
            "{body}",
        );
        drop(held);
    }

    const HEALTH_SECRET: &[u8] = b"local-health-detail-secret";

    /// A stub behind an enabled camera, on a router with an admin secret,
    /// so it can tell a signed-in caller from anyone else.
    async fn degraded_health_state() -> (super::ApiState, Arc<Store>, tempfile::TempDir) {
        let (state, store, dir, _reg, _bus) = build_test_state(Some(HEALTH_SECRET)).await;
        store_default_camera(&store, true).await;
        (state, store, dir)
    }

    fn recorder_stub_issue(body: &serde_json::Value) -> serde_json::Value {
        body["issues"]
            .as_array()
            .and_then(|issues| issues.iter().find(|i| i["code"] == "recorder_stub"))
            .cloned()
            .unwrap_or_else(|| panic!("fixture: the stub is reported: {body}"))
    }

    /// Any LAN host can call `/api/v1/health`, with no bearer or one that
    /// does not verify. It learns that the box is degraded, and the
    /// component and code, but not the detail, which says the box keeps no
    /// video and names the file to change.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_health_withholds_issue_detail_from_an_unauthenticated_caller() {
        for bearer in [None, Some(sign_admin_jwt(b"some-other-secret"))] {
            let (state, _store, _dir) = degraded_health_state().await;
            let body = get_health(super::router(state), bearer.as_deref()).await;
            assert_eq!(body["status"], "degraded", "{body}");
            let issue = recorder_stub_issue(&body);
            assert_eq!(issue["component"], "recorder", "{body}");
            assert!(
                issue.get("detail").is_none(),
                "an unauthenticated caller must not get the detail: {body}",
            );
        }
    }

    /// A signed-in caller, such as the local UI, gets the detail.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_health_gives_a_signed_in_caller_the_issue_detail() {
        let (state, _store, _dir) = degraded_health_state().await;
        let body = get_health(super::router(state), Some(&sign_admin_jwt(HEALTH_SECRET))).await;
        let issue = recorder_stub_issue(&body);
        assert!(
            issue["detail"]
                .as_str()
                .is_some_and(|d| d.contains("restart nexus-engine")),
            "a signed-in caller must get the detail: {body}",
        );
    }

    /// The local UI polls `/api/v1/health` every 10 s from every signed-in
    /// page. Checking the caller's session must not count as activity, or
    /// an open tab would keep its session from ever reaching the idle
    /// timeout.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn polling_local_health_does_not_keep_a_session_active() {
        let (mut state, _store, _dir) = degraded_health_state().await;
        let (tx, mut bumps) = tokio::sync::mpsc::channel(8);
        state.admin_auth = Arc::new(
            AdminAuthState::from_secret_bytes(Some(HEALTH_SECRET), false).with_idle_bump_tx(tx),
        );
        let token = crate::auth::sessions::issue_access_token(
            1,
            nexus_types::Role::Viewer,
            HEALTH_SECRET,
            chrono::Utc::now(),
            chrono::Duration::minutes(5),
            Some("chain-1"),
        )
        .expect("mint a session token");

        let body = get_health(super::router(state), Some(&token)).await;
        assert!(
            recorder_stub_issue(&body).get("detail").is_some(),
            "fixture: the session verified: {body}",
        );
        assert!(
            bumps.try_recv().is_err(),
            "a health poll must not bump the session's idle clock",
        );
    }

    /// The local probe must report what the heartbeat reports. A subscribed
    /// live-view camera whose source never produced a frame stalls after
    /// `STALL_AFTER`, and the heartbeat carries that as
    /// `camera_source_stalled` (`stalled_live_view_sources_become_a_wire_issue`).
    /// Real clock, because the router reads SQLite and a paused clock races
    /// sqlx's acquire timeout.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_health_reports_a_stalled_camera_the_heartbeat_reports() {
        let (state, _store, _dir, _reg, _bus) = build_test_state(None).await;
        let live_view = state.live_view.clone();
        live_view.on_subscribe(&nexus_cloud_protocol::v1::LbrSubscribePayload {
            camera_id: 7,
            tile_w: Some(320),
            tile_h: Some(180),
            fps_tier: Some("grid".to_string()),
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while live_view.stalled_cameras() != vec![7] {
            assert!(
                std::time::Instant::now() < deadline,
                "fixture: the subscribed camera never stalled"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        let body = get_health(super::router(state), None).await;
        let issue = body["issues"]
            .as_array()
            .and_then(|issues| issues.iter().find(|i| i["code"] == "camera_source_stalled"))
            .unwrap_or_else(|| panic!("/api/v1/health must report the stalled camera: {body}"));
        assert_eq!(issue["component"], "live_view", "{body}");
        assert_eq!(body["status"], "degraded", "{body}");
    }

    // ===============================================================
    // ADR-091 — IP speakers and camera talk-down assignment
    // ===============================================================

    /// One admin call from loopback with no secret configured (the gate's
    /// fallback path); returns the status and the raw body.
    async fn speaker_call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<serde_json::Value>,
    ) -> (StatusCode, String) {
        let mut req = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    fn speaker_json(body: &str) -> serde_json::Value {
        serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {body}"))
    }

    /// The password is written, kept, replaced and cleared through the API,
    /// and never appears in a response, an audit row or a bus event.
    #[tokio::test]
    async fn speaker_crud_round_trip_never_shows_the_password() {
        use futures::StreamExt;
        use nexus_bus::BusExt;

        let (app, store, _dir, _reg, bus) = build_test_router_full(None).await;
        let mut changed = bus
            .subscribe::<serde_json::Value>(nexus_bus::topic::CONFIG_CHANGED)
            .await
            .unwrap();
        let secrets = ["first-secret", "second-secret"];
        let mut bodies = Vec::new();

        let (status, body) = speaker_call(
            &app,
            Method::POST,
            "/api/v1/admin/speakers",
            Some(serde_json::json!({
                "name": "lobby",
                "host": "192.0.2.10",
                "username": "admin",
                "password": secrets[0],
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let created = speaker_json(&body);
        let id = created["id"].as_i64().expect("an assigned id");
        assert_eq!(
            created,
            serde_json::json!({
                "id": id,
                "name": "lobby",
                "host": "192.0.2.10",
                "port": 5060,
                "driver": "sip",
                "username": "admin",
                "has_password": true,
                "camera_ids": [],
            })
        );
        bodies.push(body);
        let uri = format!("/api/v1/admin/speakers/{id}");

        for path in ["/api/v1/admin/speakers", uri.as_str()] {
            let (status, body) = speaker_call(&app, Method::GET, path, None).await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            bodies.push(body);
        }

        // Absent keeps the stored password, a value replaces it, "" clears it.
        for (password, stored) in [
            (None, Some(secrets[0])),
            (Some(secrets[1]), Some(secrets[1])),
            (Some(""), None),
        ] {
            let mut input = serde_json::json!({ "name": "front", "host": "speaker.lan" });
            if let Some(p) = password {
                input["password"] = p.into();
            }
            let (status, body) = speaker_call(&app, Method::PUT, &uri, Some(input)).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(speaker_json(&body)["has_password"], stored.is_some());
            let row = store.get_speaker(id).await.unwrap().expect("the speaker");
            assert_eq!(row.password.as_deref(), stored, "after PUT {password:?}");
            assert_eq!(row.host, "speaker.lan");
            bodies.push(body);
        }

        let (status, _) = speaker_call(&app, Method::DELETE, &uri, None).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (status, _) = speaker_call(&app, Method::GET, &uri, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let rows = store
            .list_audit_for_resource("speaker", &id.to_string(), 50)
            .await
            .unwrap();
        let actions: Vec<&str> = rows.iter().map(|r| r.action.as_str()).collect();
        for action in ["speaker.create", "speaker.update", "speaker.delete"] {
            assert!(actions.contains(&action), "{action} in {actions:?}");
        }
        let audit: Vec<String> = rows
            .iter()
            .flat_map(|r| [r.before_json.clone(), r.after_json.clone()])
            .flatten()
            .collect();

        let mut events = Vec::new();
        while let Ok(Some(ev)) =
            tokio::time::timeout(std::time::Duration::from_millis(200), changed.next()).await
        {
            events.push(ev.unwrap().to_string());
        }
        assert_eq!(
            events.len(),
            5,
            "one config.changed per mutation: {events:?}"
        );
        assert!(
            events.iter().all(|e| e.contains(r#""kind":"speaker""#)),
            "{events:?}"
        );

        for text in bodies.iter().chain(&audit).chain(&events) {
            for secret in secrets {
                assert!(!text.contains(secret), "password leaked into {text}");
            }
            assert!(!text.contains(r#""password""#), "password key in {text}");
        }
    }

    #[tokio::test]
    async fn speaker_input_is_validated_and_unknown_ids_are_refused() {
        let (app, store, _dir) = build_test_router(None).await;
        seed_onvif_camera(&store, 1, None).await;
        for bad in [
            serde_json::json!({ "name": "", "host": "192.0.2.10" }),
            serde_json::json!({ "name": "x", "host": "sip://192.0.2.10" }),
            serde_json::json!({ "name": "x", "host": "192.0.2.10", "port": 0 }),
            serde_json::json!({ "name": "x", "host": "192.0.2.10", "driver": "onvif" }),
        ] {
            let (status, body) = speaker_call(
                &app,
                Method::POST,
                "/api/v1/admin/speakers",
                Some(bad.clone()),
            )
            .await;
            assert!(status.is_client_error(), "{bad} answered {status}: {body}");
        }
        assert!(store.list_speakers().await.unwrap().is_empty());

        let (_, body) = speaker_call(
            &app,
            Method::POST,
            "/api/v1/admin/speakers",
            Some(serde_json::json!({ "name": "a", "host": "192.0.2.10" })),
        )
        .await;
        let id = speaker_json(&body)["id"].as_i64().unwrap();
        let input = serde_json::json!({ "name": "a", "host": "192.0.2.10" });
        for (method, uri, body, want) in [
            (
                Method::GET,
                "/api/v1/admin/speakers/999".to_string(),
                None,
                StatusCode::NOT_FOUND,
            ),
            (
                Method::PUT,
                "/api/v1/admin/speakers/999".to_string(),
                Some(input.clone()),
                StatusCode::NOT_FOUND,
            ),
            (
                Method::DELETE,
                "/api/v1/admin/speakers/999".to_string(),
                None,
                StatusCode::NOT_FOUND,
            ),
            (
                Method::PUT,
                "/api/v1/admin/speakers/999/cameras".to_string(),
                Some(serde_json::json!({ "camera_ids": [1] })),
                StatusCode::NOT_FOUND,
            ),
            (
                Method::PUT,
                format!("/api/v1/admin/speakers/{id}/cameras"),
                Some(serde_json::json!({ "camera_ids": [1, 999] })),
                StatusCode::BAD_REQUEST,
            ),
            (
                Method::GET,
                "/api/v1/admin/cameras/999/talk-down".to_string(),
                None,
                StatusCode::NOT_FOUND,
            ),
            (
                Method::PUT,
                "/api/v1/admin/cameras/999/talk-down".to_string(),
                Some(serde_json::json!({ "speaker_id": id })),
                StatusCode::NOT_FOUND,
            ),
            (
                Method::PUT,
                "/api/v1/admin/cameras/1/talk-down".to_string(),
                Some(serde_json::json!({ "speaker_id": 999 })),
                StatusCode::NOT_FOUND,
            ),
        ] {
            let (status, body) = speaker_call(&app, method.clone(), &uri, body).await;
            assert_eq!(status, want, "{method} {uri}: {body}");
        }
        // The refused assignment changed nothing.
        assert_eq!(
            store.speaker_camera_ids(id).await.unwrap(),
            Vec::<i64>::new()
        );
    }

    #[tokio::test]
    async fn speaker_cameras_and_camera_talk_down_round_trip() {
        let (app, store, _dir) = build_test_router(None).await;
        for cam in [1, 2] {
            seed_onvif_camera(&store, cam, None).await;
        }
        let mut ids = Vec::new();
        for name in ["a", "b"] {
            let (_, body) = speaker_call(
                &app,
                Method::POST,
                "/api/v1/admin/speakers",
                Some(serde_json::json!({ "name": name, "host": "192.0.2.10" })),
            )
            .await;
            ids.push(speaker_json(&body)["id"].as_i64().unwrap());
        }
        let (a, b) = (ids[0], ids[1]);
        let talk_down = |cam: i64, speaker: Option<(i64, &str)>| {
            serde_json::json!({
                "camera_id": cam,
                "speaker": speaker.map(|(id, name)| serde_json::json!({
                    "id": id, "name": name, "driver": "sip",
                })),
            })
        };
        // The GET also reports whether the speaker is playing and what it can play.
        let read = |cam: i64, speaker: Option<(i64, &str)>| {
            let mut view = talk_down(cam, speaker);
            view["busy"] = false.into();
            view["session_id"] = serde_json::Value::Null;
            view["modes"] =
                serde_json::json!(crate::talkdown::session::TalkdownSessions::default().modes());
            // Nobody playing; a speaker is armed for rule plays by default.
            for key in [
                "origin",
                "rule_id",
                "rule_name",
                "rearm_at",
                "disarm_reason",
            ] {
                view[key] = serde_json::Value::Null;
            }
            view["armed"] = speaker.map(|_| true).into();
            view
        };

        let (status, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/cameras/1/talk-down", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(speaker_json(&body), read(1, None));

        let (status, body) = speaker_call(
            &app,
            Method::PUT,
            &format!("/api/v1/admin/speakers/{a}/cameras"),
            Some(serde_json::json!({ "camera_ids": [2, 1, 2] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(speaker_json(&body)["camera_ids"], serde_json::json!([1, 2]));
        let (_, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/cameras/1/talk-down", None).await;
        assert_eq!(speaker_json(&body), read(1, Some((a, "a"))));

        // Camera 1 moves to B; A keeps camera 2.
        let (status, body) = speaker_call(
            &app,
            Method::PUT,
            "/api/v1/admin/cameras/1/talk-down",
            Some(serde_json::json!({ "speaker_id": b })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(speaker_json(&body), talk_down(1, Some((b, "b"))));
        let (_, body) = speaker_call(
            &app,
            Method::GET,
            &format!("/api/v1/admin/speakers/{a}"),
            None,
        )
        .await;
        assert_eq!(speaker_json(&body)["camera_ids"], serde_json::json!([2]));

        let (status, body) = speaker_call(
            &app,
            Method::PUT,
            "/api/v1/admin/cameras/1/talk-down",
            Some(serde_json::json!({ "speaker_id": null })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(speaker_json(&body), talk_down(1, None));

        let camera_audit = store
            .list_audit_for_resource("camera", "1", 10)
            .await
            .unwrap();
        assert_eq!(
            camera_audit
                .iter()
                .filter(|r| r.action == "camera.talk_down_assign")
                .count(),
            2
        );
        let speaker_audit = store
            .list_audit_for_resource("speaker", &a.to_string(), 10)
            .await
            .unwrap();
        assert!(speaker_audit
            .iter()
            .any(|r| r.action == "speaker.assign_cameras"));

        // Deleting the speaker clears the camera's talk-down.
        let (status, _) = speaker_call(
            &app,
            Method::DELETE,
            &format!("/api/v1/admin/speakers/{a}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (_, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/cameras/2/talk-down", None).await;
        assert_eq!(speaker_json(&body), read(2, None));
    }

    // ===============================================================
    // ADR-091 — talk-down sessions
    // ===============================================================

    use crate::talkdown::session::TalkdownSessions;
    use crate::talkdown::sip::tests::{answer, fake_uas, reply, SDP};

    /// A fake speaker that answers PCMU toward the returned RTP socket and
    /// OKs the BYE. Its task returns every SIP request seen, ending with the BYE.
    async fn fake_speaker() -> (
        u16,
        tokio::net::UdpSocket,
        tokio::task::JoinHandle<Vec<String>>,
    ) {
        let rtp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let rtp_port = rtp.local_addr().unwrap().port();
        let (port, uas) = fake_uas("BYE", move |req| {
            if req.starts_with("INVITE") {
                vec![reply(req, "200 OK", SDP, &answer(rtp_port, "0"))]
            } else if req.starts_with("BYE") {
                vec![reply(req, "200 OK", "", "")]
            } else {
                vec![]
            }
        })
        .await;
        (port, rtp, uas)
    }

    fn sip_methods(seen: &[String]) -> Vec<&str> {
        seen.iter().map(|r| r.split(' ').next().unwrap()).collect()
    }

    /// Create a speaker at `host:port` and assign it to `camera`.
    async fn assign_speaker(app: &axum::Router, camera: i64, host: &str, port: u16) -> i64 {
        let (status, body) = speaker_call(
            app,
            Method::POST,
            "/api/v1/admin/speakers",
            Some(serde_json::json!({ "name": "spk", "host": host, "port": port })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let id = speaker_json(&body)["id"].as_i64().unwrap();
        let (status, body) = speaker_call(
            app,
            Method::PUT,
            &format!("/api/v1/admin/cameras/{camera}/talk-down"),
            Some(serde_json::json!({ "speaker_id": id })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        id
    }

    /// An app whose camera 1 has the speaker at `host:port`; returns its id.
    async fn talkdown_app(
        sessions: TalkdownSessions,
        host: &str,
        port: u16,
    ) -> (axum::Router, Arc<Store>, tempfile::TempDir, i64) {
        let (mut state, store, dir, _reg, _bus) = build_test_state(None).await;
        state.talkdown = sessions;
        let app = super::router(state);
        seed_onvif_camera(&store, 1, None).await;
        let id = assign_speaker(&app, 1, host, port).await;
        (app, store, dir, id)
    }

    async fn start_talk_down(
        app: &axum::Router,
        camera: i64,
        body: serde_json::Value,
    ) -> (StatusCode, String) {
        let uri = format!("/api/v1/admin/cameras/{camera}/talk-down");
        speaker_call(app, Method::POST, &uri, Some(body)).await
    }

    async fn talk_down_busy(app: &axum::Router) -> bool {
        let (status, body) =
            speaker_call(app, Method::GET, "/api/v1/admin/cameras/1/talk-down", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let view = speaker_json(&body);
        view["busy"]
            .as_bool()
            .unwrap_or_else(|| panic!("busy in {body}"))
    }

    /// The session releases the speaker just after the BYE's 200, and its
    /// play row is finished just after that. Waiting for the row too keeps
    /// a test's next store transaction from racing that write (a deferred
    /// SQLite transaction fails with SQLITE_BUSY_SNAPSHOT if it does).
    async fn wait_idle(app: &axum::Router, within: std::time::Duration) {
        let deadline = tokio::time::Instant::now() + within;
        let unfinished = || async {
            let (_, body) =
                speaker_call(app, Method::GET, "/api/v1/admin/talkdown/plays", None).await;
            serde_json::from_str::<serde_json::Value>(&body)
                .ok()
                .and_then(|v| v.as_array().cloned())
                .is_some_and(|rows| rows.iter().any(|r| r["result"].is_null()))
        };
        while talk_down_busy(app).await || unfinished().await {
            assert!(tokio::time::Instant::now() < deadline, "speaker still busy");
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    fn error_code(body: &str) -> String {
        let v = speaker_json(body);
        assert!(
            v["message"].is_string(),
            "a message beside the code: {body}"
        );
        v["error"].as_str().unwrap_or_default().to_string()
    }

    /// A RIFF/WAVE file: `fmt ` (PCM), an unknown `LIST` chunk to skip, `data`.
    fn wav(channels: u16, rate: u32, samples: &[i16]) -> Vec<u8> {
        let data: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();
        let mut fmt = Vec::new();
        fmt.extend_from_slice(&1u16.to_le_bytes());
        fmt.extend_from_slice(&channels.to_le_bytes());
        fmt.extend_from_slice(&rate.to_le_bytes());
        fmt.extend_from_slice(&(rate * 2 * u32::from(channels)).to_le_bytes());
        fmt.extend_from_slice(&(2 * channels).to_le_bytes());
        fmt.extend_from_slice(&16u16.to_le_bytes());
        let mut body = b"WAVE".to_vec();
        for (id, chunk) in [
            (b"fmt ", fmt.as_slice()),
            (b"LIST", b"INFOx".as_slice()),
            (b"data", data.as_slice()),
        ] {
            body.extend_from_slice(id);
            body.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
            body.extend_from_slice(chunk);
            if chunk.len() % 2 == 1 {
                body.push(0);
            }
        }
        let mut out = b"RIFF".to_vec();
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend(body);
        out
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        use sha2::Digest;
        hex::encode(sha2::Sha256::digest(bytes))
    }

    async fn serve(server: &wiremock::MockServer, path: &str, body: Vec<u8>) {
        wiremock::Mock::given(wiremock::matchers::path(path))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_bytes(body))
            .mount(server)
            .await;
    }

    /// Sessions with a library over `store`, fetching over plain http.
    fn library_sessions(store: &Arc<Store>, bus: &Arc<dyn nexus_bus::Bus>) -> TalkdownSessions {
        let (library, _worker) =
            crate::talkdown::library::Library::spawn(store.clone(), bus.clone(), true, None);
        TalkdownSessions::with_library(library)
    }

    /// A ready library item holding `samples`.
    async fn store_ready_clip(store: &Store, uid: &str, samples: &[i16]) {
        store
            .upsert_talkdown_pending(&nexus_store::NewAudio {
                uid: uid.into(),
                name: "clip".into(),
                description: None,
                kind: nexus_store::AudioKind::Clip,
                tts_text: None,
                tts_voice: None,
                version_token: Some("00".into()),
            })
            .await
            .unwrap();
        store.set_talkdown_ready(uid, samples).await.unwrap();
    }

    const CLIP_UID: &str = "a1b2c3d4-0000-4000-8000-000000000001";
    const TTS_UID: &str = "b2c3d4e5-0000-4000-8000-000000000002";
    const LOCAL_UID: &str = "c0000000-0000-4000-8000-000000000003";

    #[tokio::test]
    async fn talk_down_tone_plays_then_hangs_up_and_frees_the_speaker() {
        let (port, rtp, uas) = fake_speaker().await;
        let (app, store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;
        assert!(!talk_down_busy(&app).await);

        let (status, body) = start_talk_down(&app, 1, serde_json::json!({ "mode": "tone" })).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let started = speaker_json(&body);
        assert_eq!(started["speaker_id"], speaker);
        assert_eq!(started["camera_id"], 1);
        assert_eq!(started["mode"], "tone");
        let session_id = started["session_id"].as_str().unwrap();
        assert!(uuid::Uuid::parse_str(session_id).is_ok(), "{body}");
        assert!(talk_down_busy(&app).await, "busy while playing");

        let seen = tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .expect("BYE within the 2 s chime")
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
        wait_idle(&app, std::time::Duration::from_secs(1)).await;

        // One silent frame opening the media flow, the 2 s chime, then 300 ms
        // of silence: 116 PCMU frames, the last silent.
        let mut buf = [0u8; 2048];
        let mut frames = Vec::new();
        while let Ok(n) = rtp.try_recv(&mut buf) {
            assert_eq!(n, 12 + 160);
            assert_eq!(buf[1] & 0x7f, 0, "PCMU");
            frames.push(buf[12..n].to_vec());
        }
        assert_eq!(frames.len(), 116);
        assert!(
            frames[0].iter().all(|&b| b == 0xff),
            "the silent opening frame"
        );
        assert!(frames[115].iter().all(|&b| b == 0xff), "µ-law silence tail");

        let rows = store
            .list_audit_for_resource("camera", "1", 50)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|r| r.action == "talk_down.start")
            .expect("talk_down.start audited");
        let after = speaker_json(row.after_json.as_deref().unwrap());
        assert_eq!(after["session_id"], session_id);
        assert_eq!(after["speaker_id"], speaker);
        assert_eq!(after["mode"], "tone");
    }

    /// Every RTP payload the speaker has received since the last drain.
    fn drain_rtp(rtp: &tokio::net::UdpSocket) -> Vec<Vec<u8>> {
        let mut buf = [0u8; 2048];
        let mut frames = Vec::new();
        while let Ok(n) = rtp.try_recv(&mut buf) {
            frames.push(buf[12..n].to_vec());
        }
        frames
    }

    /// Every RTP payload the speaker received, the opening silent frame dropped.
    fn rtp_frames(rtp: &tokio::net::UdpSocket) -> Vec<Vec<u8>> {
        let mut frames = drain_rtp(rtp);
        frames.remove(0);
        frames
    }

    /// `before` is what the speaker had received (`rtp_frames`) when a mute
    /// returned mid-chime: every frame received since is silent but one. The
    /// handler sets the call's gain before it replies and `SipCall::send_frame`
    /// reads it once per frame, just before sending, so only the frame the play
    /// loop had already built can still carry the old level.
    #[track_caller]
    fn assert_silent_after(before: &[Vec<u8>], rtp: &tokio::net::UdpSocket) {
        const IN_FLIGHT: usize = 1;
        assert!(!is_silent(&before[0]), "audible before the change");
        // The 2 s chime is 100 frames; its silent tail would prove nothing.
        assert!(
            before.len() + IN_FLIGHT < 100,
            "the change landed mid-chime"
        );
        let after = drain_rtp(rtp);
        assert!(
            after.iter().skip(IN_FLIGHT).all(|f| is_silent(f)),
            "silent after it"
        );
    }

    fn is_silent(frame: &[u8]) -> bool {
        frame.iter().all(|&b| b == 0xff)
    }

    async fn put_output(
        app: &axum::Router,
        speaker: i64,
        body: serde_json::Value,
    ) -> (StatusCode, String) {
        let uri = format!("/api/v1/admin/speakers/{speaker}/output");
        speaker_call(app, Method::PUT, &uri, Some(body)).await
    }

    /// The chime plays at the speaker's stored volume: -20 dB at 50.
    #[tokio::test]
    async fn talk_down_tone_plays_at_the_speakers_stored_volume() {
        let (port, rtp, uas) = fake_speaker().await;
        let (app, store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;
        let (status, body) = put_output(
            &app,
            speaker,
            serde_json::json!({ "volume": 50, "boost": false, "auto_max_per_hour": 6 }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(store.speaker_output(speaker).await.unwrap().volume, 50);

        let (status, body) = start_talk_down(&app, 1, serde_json::json!({ "mode": "tone" })).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .unwrap()
            .unwrap();
        wait_idle(&app, std::time::Duration::from_secs(1)).await;
        let frames = rtp_frames(&rtp);
        let tone = crate::talkdown::tone_pcm(2000);
        let want: Vec<u8> = tone[..160]
            .iter()
            .map(|&s| crate::talkdown::g711::ulaw(crate::talkdown::limit(f32::from(s) * 0.1)))
            .collect();
        assert_eq!(frames[0], want, "the chime's first frame at volume 50");
    }

    /// An ONVIF Media service on loopback with one audio output configuration
    /// (level 40, range 10 to 90). Records every `SetAudioOutputConfiguration`
    /// body; refuses them with a SOAP fault while `fail_set` is true, and
    /// holds its reply to each until `release` is notified while `hold_set` is true.
    struct SoapStub {
        port: u16,
        fail_set: Arc<std::sync::atomic::AtomicBool>,
        hold_set: Arc<std::sync::atomic::AtomicBool>,
        release: Arc<tokio::sync::Notify>,
        sets: Arc<parking_lot::Mutex<Vec<String>>>,
    }

    async fn soap_stub() -> SoapStub {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        const ENV: &str = r#"<?xml version="1.0"?><env:Envelope xmlns:env="http://www.w3.org/2003/05/soap-envelope" xmlns:trt="http://www.onvif.org/ver10/media/wsdl" xmlns:tt="http://www.onvif.org/ver10/schema"><env:Body>"#;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let fail_set = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sets = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let hold_set = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let release = Arc::new(tokio::sync::Notify::new());
        let (fail, rec) = (fail_set.clone(), sets.clone());
        let (hold, gate) = (hold_set.clone(), release.clone());
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let (fail, rec) = (fail.clone(), rec.clone());
                let (hold, gate) = (hold.clone(), gate.clone());
                tokio::spawn(async move {
                    let mut req = Vec::new();
                    let mut buf = [0u8; 4096];
                    let body_at = loop {
                        let n = sock.read(&mut buf).await.unwrap();
                        req.extend_from_slice(&buf[..n]);
                        if let Some(i) = req.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&req[..body_at]).to_ascii_lowercase();
                    let want: usize = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .map_or(0, |v| v.trim().parse().unwrap());
                    while req.len() < body_at + want {
                        let n = sock.read(&mut buf).await.unwrap();
                        req.extend_from_slice(&buf[..n]);
                    }
                    let body = String::from_utf8_lossy(&req[body_at..]).into_owned();
                    let (status, xml) = if body.contains("<trt:SetAudioOutputConfiguration>") {
                        rec.lock().push(body);
                        if hold.load(Ordering::SeqCst) {
                            gate.notified().await;
                        }
                        if fail.load(Ordering::SeqCst) {
                            (
                                "500 Internal Server Error",
                                format!(
                                    r#"{ENV}<env:Fault><env:Code><env:Value>env:Receiver</env:Value></env:Code><env:Reason><env:Text xml:lang="en">volume locked by the speaker</env:Text></env:Reason></env:Fault></env:Body></env:Envelope>"#
                                ),
                            )
                        } else {
                            ("200 OK", format!("{ENV}<trt:SetAudioOutputConfigurationResponse/></env:Body></env:Envelope>"))
                        }
                    } else if body.contains("<trt:GetAudioOutputConfigurationOptions>") {
                        ("200 OK", format!("{ENV}<trt:GetAudioOutputConfigurationOptionsResponse><trt:Options><tt:OutputLevelRange><tt:Min>10</tt:Min><tt:Max>90</tt:Max></tt:OutputLevelRange></trt:Options></trt:GetAudioOutputConfigurationOptionsResponse></env:Body></env:Envelope>"))
                    } else {
                        ("200 OK", format!("{ENV}<trt:GetAudioOutputConfigurationsResponse><trt:Configurations token=\"AudioOutputConfigToken\"><tt:Name>AudioOutputConfig</tt:Name><tt:UseCount>1</tt:UseCount><tt:OutputToken>AudioOutputToken_1</tt:OutputToken><tt:OutputLevel>40</tt:OutputLevel></trt:Configurations></trt:GetAudioOutputConfigurationsResponse></env:Body></env:Envelope>"))
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/soap+xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
                        xml.len()
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                });
            }
        });
        SoapStub {
            port,
            fail_set,
            hold_set,
            release,
            sets,
        }
    }

    /// Create a speaker with credentials, a SIP `port` and an ONVIF endpoint on `endpoint_port`.
    async fn create_onvif_speaker(app: &axum::Router, sip_port: u16, endpoint_port: u16) -> i64 {
        let (status, body) = speaker_call(
            app,
            Method::POST,
            "/api/v1/admin/speakers",
            Some(serde_json::json!({
                "name": "spk", "host": "127.0.0.1", "port": sip_port,
                "username": "admin", "password": "hunter2",
                "onvif_endpoint": format!("http://127.0.0.1:{endpoint_port}/onvif/media_service"),
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(!body.contains("hunter2"), "{body}");
        speaker_json(&body)["id"].as_i64().unwrap()
    }

    fn volume_70() -> serde_json::Value {
        serde_json::json!({ "volume": 70, "boost": false, "auto_max_per_hour": 6 })
    }

    /// Volume goes onto the device (`min + 0.7 * (max - min)`, kept across a
    /// reboot), `hw_volume` is stored, and the chime then plays at unity.
    #[tokio::test]
    async fn speaker_output_put_sets_the_level_on_the_device_and_leaves_software_at_unity() {
        let stub = soap_stub().await;
        let (port, rtp, uas) = fake_speaker().await;
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        let app = super::router(state);
        let speaker = create_onvif_speaker(&app, port, stub.port).await;

        let (status, body) = put_output(&app, speaker, volume_70()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let out = speaker_json(&body);
        assert_eq!(
            (out["volume"].as_u64(), out["hw_volume"].as_bool()),
            (Some(70), Some(true))
        );
        assert!(
            out.get("hw_error").is_none() && !body.contains("hunter2"),
            "{body}"
        );
        let sets = stub.sets.lock().clone();
        assert_eq!(sets.len(), 1, "{sets:?}");
        for want in [
            "<tt:OutputLevel>66</tt:OutputLevel>",
            r#"token="AudioOutputConfigToken""#,
            "<tt:OutputToken>AudioOutputToken_1</tt:OutputToken>",
            "<trt:ForcePersistence>true</trt:ForcePersistence>",
        ] {
            assert!(sets[0].contains(want), "{want} in {}", sets[0]);
        }
        assert!(
            !sets[0].contains("hunter2"),
            "the password is only a digest input"
        );
        let stored = store.speaker_output(speaker).await.unwrap();
        assert_eq!((stored.volume, stored.hw_volume), (70, true));
        assert!(store.any_hw_volume().await.unwrap());

        let (status, body) = speaker_call(
            &app,
            Method::POST,
            &format!("/api/v1/admin/speakers/{speaker}/test"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        uas.await.unwrap();
        let tone = crate::talkdown::tone_pcm(2000);
        let want: Vec<u8> = tone[..160]
            .iter()
            .map(|&s| crate::talkdown::g711::ulaw(crate::talkdown::limit(f32::from(s))))
            .collect();
        assert_eq!(rtp_frames(&rtp)[0], want, "software level stays at unity");

        let rows = store
            .list_audit_for_resource("speaker", &speaker.to_string(), 50)
            .await
            .unwrap();
        assert!(rows.iter().any(|r| r.action == "speaker.output"));
        for r in &rows {
            let text = format!("{:?}{:?}", r.before_json, r.after_json);
            assert!(!text.contains("hunter2"), "{text}");
        }
    }

    /// A speaker that refuses falls back to software volume with `hw_error`,
    /// and one that took the volume earlier gives it up when it stops taking it.
    #[tokio::test]
    async fn speaker_output_put_falls_back_to_software_when_the_device_refuses() {
        use std::sync::atomic::Ordering;
        let stub = soap_stub().await;
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        let app = super::router(state);
        let speaker = create_onvif_speaker(&app, 5060, stub.port).await;

        let (_, body) = put_output(&app, speaker, volume_70()).await;
        assert_eq!(speaker_json(&body)["hw_volume"], true, "{body}");

        stub.fail_set.store(true, Ordering::SeqCst);
        let (status, body) = put_output(&app, speaker, volume_70()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let out = speaker_json(&body);
        assert_eq!(out["hw_volume"], false, "{body}");
        let err = out["hw_error"].as_str().expect("hw_error");
        assert!(err.contains("volume locked by the speaker"), "{err}");
        assert!(!body.contains("hunter2"), "{body}");
        let stored = store.speaker_output(speaker).await.unwrap();
        assert_eq!((stored.volume, stored.hw_volume), (70, false));
        assert!(!store.any_hw_volume().await.unwrap());
    }

    /// The device call can outlive an edit of the speaker: the old device's
    /// reply must not mark the replacement as holding the hardware volume.
    #[tokio::test]
    async fn speaker_output_put_discards_a_device_reply_for_a_speaker_edited_meanwhile() {
        use std::sync::atomic::Ordering;
        let stub = soap_stub().await;
        stub.hold_set.store(true, Ordering::SeqCst);
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        let app = super::router(state);
        let speaker = create_onvif_speaker(&app, 5060, stub.port).await;

        let slow = tokio::spawn({
            let app = app.clone();
            async move { put_output(&app, speaker, volume_70()).await }
        });
        while stub.sets.lock().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let (status, body) = speaker_call(
            &app,
            Method::PUT,
            &format!("/api/v1/admin/speakers/{speaker}"),
            Some(serde_json::json!({
                "name": "spk", "host": "127.0.0.1",
                "onvif_endpoint": format!("http://127.0.0.1:{}/onvif/replacement", stub.port),
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        stub.release.notify_one();

        let (status, body) = slow.await.unwrap();
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        let stored = store.speaker_output(speaker).await.unwrap();
        assert_eq!((stored.volume, stored.hw_volume), (100, false));
    }

    /// Two output PUTs on one speaker overlap: A's device call is accepted but
    /// its reply is held, B runs meanwhile. Whatever the order, the stored
    /// output must agree with the last Set the device received.
    #[tokio::test]
    async fn speaker_output_puts_overlapping_on_one_speaker_commit_the_final_device_level() {
        use std::sync::atomic::Ordering;
        let stub = soap_stub().await;
        stub.hold_set.store(true, Ordering::SeqCst);
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        let app = super::router(state);
        let speaker = create_onvif_speaker(&app, 5060, stub.port).await;
        let put = |volume: u8| {
            let app = app.clone();
            tokio::spawn(async move {
                let body =
                    serde_json::json!({ "volume": volume, "boost": false, "auto_max_per_hour": 6 });
                put_output(&app, speaker, body).await
            })
        };

        let a = put(20);
        while stub.sets.lock().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        stub.hold_set.store(false, Ordering::SeqCst);
        let b = put(80);
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        stub.release.notify_one();
        for r in [a.await.unwrap(), b.await.unwrap()] {
            assert_eq!(r.0, StatusCode::OK, "{}", r.1);
        }

        // range 10..90: volume 20 is level 26, volume 80 is level 74
        let last = stub.sets.lock().last().cloned().unwrap();
        let level = if last.contains("<tt:OutputLevel>74</tt:OutputLevel>") {
            80
        } else {
            20
        };
        let stored = store.speaker_output(speaker).await.unwrap();
        assert_eq!(
            (stored.volume, stored.hw_volume),
            (level, true),
            "stored output must match the device's last Set: {last}"
        );
    }

    /// No endpoint: software volume, and nothing to report.
    #[tokio::test]
    async fn speaker_output_put_without_an_onvif_endpoint_is_software_only() {
        let (state, _store, _dir, _reg, _bus) = build_test_state(None).await;
        let app = super::router(state);
        let (_, body) = speaker_call(
            &app,
            Method::POST,
            "/api/v1/admin/speakers",
            Some(serde_json::json!({ "name": "spk", "host": "127.0.0.1" })),
        )
        .await;
        let speaker = speaker_json(&body)["id"].as_i64().unwrap();
        let (status, body) = put_output(&app, speaker, volume_70()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let out = speaker_json(&body);
        assert_eq!(out["hw_volume"], false);
        assert!(out.get("hw_error").is_none(), "{body}");
    }

    /// An endpoint on another host or scheme is refused when the speaker is
    /// saved, so its credentials can't be sent anywhere else.
    #[tokio::test]
    async fn speaker_save_refuses_an_onvif_endpoint_off_the_speakers_host() {
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        let app = super::router(state);
        for endpoint in ["http://192.0.2.99/onvif", "ftp://127.0.0.1/onvif"] {
            let (status, body) = speaker_call(
                &app,
                Method::POST,
                "/api/v1/admin/speakers",
                Some(serde_json::json!({
                    "name": "spk", "host": "127.0.0.1", "password": "hunter2",
                    "onvif_endpoint": endpoint,
                })),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{endpoint}: {body}");
            assert!(
                body.contains("onvif_endpoint") && !body.contains("hunter2"),
                "{body}"
            );
        }
        assert!(store.list_speakers().await.unwrap().is_empty());
    }

    /// The speakers GETs carry the last probe; before one has run there is none.
    #[tokio::test]
    async fn speakers_get_reports_health_once_probed() {
        let (state, _store, _dir, _reg, _bus) = build_test_state(None).await;
        let map = state.health.speaker_health();
        let app = super::router(state);
        let (_, body) = speaker_call(
            &app,
            Method::POST,
            "/api/v1/admin/speakers",
            Some(serde_json::json!({ "name": "spk", "host": "127.0.0.1" })),
        )
        .await;
        let id = speaker_json(&body)["id"].as_i64().unwrap();
        let uri = format!("/api/v1/admin/speakers/{id}");
        let (_, body) = speaker_call(&app, Method::GET, &uri, None).await;
        assert!(speaker_json(&body).get("health").is_none(), "{body}");

        map.mark_offline_for_test(id);
        let (_, one) = speaker_call(&app, Method::GET, &uri, None).await;
        let (_, all) = speaker_call(&app, Method::GET, "/api/v1/admin/speakers", None).await;
        for health in [
            speaker_json(&one)["health"].clone(),
            speaker_json(&all)[0]["health"].clone(),
        ] {
            assert_eq!(health["online"], false, "{one}");
            assert_eq!(health["user_agent"], "");
            assert!(health["since"].is_string());
        }
    }

    #[tokio::test]
    async fn speaker_output_put_validates_persists_audits_and_leaves_the_session_playing() {
        use futures::StreamExt;
        use nexus_bus::BusExt;

        let (port, rtp, uas) = fake_speaker().await;
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = TalkdownSessions::default();
        let app = super::router(state);
        seed_onvif_camera(&store, 1, None).await;
        let speaker = assign_speaker(&app, 1, "127.0.0.1", port).await;
        let mut changed = bus
            .subscribe::<serde_json::Value>(nexus_bus::topic::CONFIG_CHANGED)
            .await
            .unwrap();

        for bad in [
            serde_json::json!({ "volume": 101, "boost": false, "auto_max_per_hour": 6 }),
            serde_json::json!({ "volume": -1, "boost": false, "auto_max_per_hour": 6 }),
            serde_json::json!({ "volume": 50, "boost": false, "auto_max_per_hour": 0 }),
            serde_json::json!({ "volume": 50, "boost": false, "auto_max_per_hour": 61 }),
            serde_json::json!({ "volume": 50, "auto_max_per_hour": 6 }),
        ] {
            let (status, body) = put_output(&app, speaker, bad.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
        }
        let (status, _) = put_output(
            &app,
            999,
            serde_json::json!({ "volume": 50, "boost": false, "auto_max_per_hour": 6 }),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(store.speaker_output(speaker).await.unwrap().volume, 100);

        // A session is playing; muting the speaker mid-chime silences what is
        // left of it, and does not hang it up.
        let (status, body) = start_talk_down(&app, 1, serde_json::json!({ "mode": "tone" })).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let (status, body) = put_output(
            &app,
            speaker,
            serde_json::json!({ "volume": 0, "boost": true, "auto_max_per_hour": 3 }),
        )
        .await;
        let before = rtp_frames(&rtp);
        assert_eq!(status, StatusCode::OK, "{body}");
        let out = speaker_json(&body);
        assert_eq!(out["volume"], 0);
        assert_eq!(out["boost"], true);
        assert_eq!(out["auto_max_per_hour"], 3);
        assert!(
            talk_down_busy(&app).await,
            "the output change kept the session"
        );

        let started = std::time::Instant::now();
        let seen = tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
        assert!(started.elapsed() >= std::time::Duration::from_millis(1500));
        wait_idle(&app, std::time::Duration::from_secs(1)).await;
        assert_silent_after(&before, &rtp);

        let stored = store.speaker_output(speaker).await.unwrap();
        assert_eq!(
            (
                stored.volume,
                stored.boost,
                stored.hw_volume,
                stored.auto_max_per_hour
            ),
            (0, true, false, 3)
        );
        let rows = store
            .list_audit_for_resource("speaker", &speaker.to_string(), 50)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|r| r.action == "speaker.output")
            .expect("speaker.output audited");
        assert_eq!(
            speaker_json(row.after_json.as_deref().unwrap())["volume"],
            0
        );
        assert_eq!(
            speaker_json(row.before_json.as_deref().unwrap())["volume"],
            100
        );
        let mut events = Vec::new();
        while let Ok(Some(ev)) =
            tokio::time::timeout(std::time::Duration::from_millis(200), changed.next()).await
        {
            events.push(ev.unwrap().to_string());
        }
        assert!(
            events.iter().any(|e| e.contains(r#""action":"output""#)),
            "config.changed published: {events:?}"
        );
    }

    /// The cloud console reads the live session's levels off the start answer.
    #[tokio::test]
    async fn talk_down_start_answer_carries_the_session_volume_and_boost() {
        let (port, _rtp, uas) = fake_speaker().await;
        let (app, _store, _dir, _speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;
        let (status, body) = start_talk_down(&app, 1, serde_json::json!({ "mode": "tone" })).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let started = speaker_json(&body);
        assert_eq!(started["session_volume"], 100, "{body}");
        assert!(started["boost"].is_boolean(), "{body}");
        tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .unwrap()
            .unwrap();
        wait_idle(&app, std::time::Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn talk_down_volume_changes_only_the_session_its_camera_started() {
        let (port, rtp, uas) = fake_speaker().await;
        let (app, store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;
        seed_onvif_camera(&store, 2, None).await;
        let (status, body) = speaker_call(
            &app,
            Method::PUT,
            "/api/v1/admin/cameras/2/talk-down",
            Some(serde_json::json!({ "speaker_id": speaker })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let volume = |camera: i64, body: serde_json::Value| {
            let app = app.clone();
            async move {
                let uri = format!("/api/v1/admin/cameras/{camera}/talk-down/volume");
                speaker_call(&app, Method::POST, &uri, Some(body)).await
            }
        };
        let mute = serde_json::json!({ "volume": 0 });

        // No session, an unknown camera and a bad body.
        let (status, body) = volume(1, mute.clone()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        let (status, _) = volume(999, mute.clone()).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        for bad in [
            serde_json::json!({ "volume": 101 }),
            serde_json::json!({ "volume": -1 }),
            serde_json::json!({}),
        ] {
            let (status, body) = volume(1, bad.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
        }

        let (status, body) = start_talk_down(&app, 1, serde_json::json!({ "mode": "tone" })).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        // Camera 2 shares the speaker but did not start this session.
        let (status, body) = volume(2, mute.clone()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let (status, body) = volume(1, mute).await;
        let before = rtp_frames(&rtp);
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(speaker_json(&body)["volume"], 0);

        tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .unwrap()
            .unwrap();
        wait_idle(&app, std::time::Duration::from_secs(1)).await;
        assert_silent_after(&before, &rtp);

        // Not persisted: the speaker keeps its own volume.
        assert_eq!(store.speaker_output(speaker).await.unwrap().volume, 100);
        let rows = store
            .list_audit_for_resource("camera", "1", 50)
            .await
            .unwrap();
        assert!(
            rows.iter().any(|r| r.action == "talk_down.volume"),
            "audited"
        );
    }

    #[tokio::test]
    async fn talk_down_read_names_the_session_its_camera_started() {
        let (port, _rtp, uas) = fake_speaker().await;
        let (app, store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;
        seed_onvif_camera(&store, 2, None).await;
        let (status, body) = speaker_call(
            &app,
            Method::PUT,
            "/api/v1/admin/cameras/2/talk-down",
            Some(serde_json::json!({ "speaker_id": speaker })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let read = |camera: i64| {
            let app = app.clone();
            async move {
                let uri = format!("/api/v1/admin/cameras/{camera}/talk-down");
                let (status, body) = speaker_call(&app, Method::GET, &uri, None).await;
                assert_eq!(status, StatusCode::OK, "{body}");
                speaker_json(&body)
            }
        };

        let idle = read(1).await;
        assert_eq!(idle["session_id"], serde_json::Value::Null);
        assert_eq!(idle["busy"], false);

        let (status, body) = start_talk_down(&app, 1, serde_json::json!({ "mode": "tone" })).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let session_id = speaker_json(&body)["session_id"].clone();
        let mine = read(1).await;
        assert_eq!(mine["session_id"], session_id);
        assert_eq!(mine["busy"], true);
        let other = read(2).await;
        assert_eq!(other["session_id"], serde_json::Value::Null);
        assert_eq!(other["busy"], true, "camera 1's session holds the speaker");

        tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .expect("BYE within the 2 s chime")
            .unwrap();
        wait_idle(&app, std::time::Duration::from_secs(1)).await;
        assert_eq!(read(1).await["session_id"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn talk_down_is_one_session_per_speaker_and_stop_hangs_up_early() {
        let (port, _rtp, uas) = fake_speaker().await;
        let (app, store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;
        // Camera 2 shares the speaker: the lock is the speaker's, not the camera's.
        seed_onvif_camera(&store, 2, None).await;
        let (status, _) = speaker_call(
            &app,
            Method::PUT,
            "/api/v1/admin/cameras/2/talk-down",
            Some(serde_json::json!({ "speaker_id": speaker })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let started = std::time::Instant::now();
        let tone = serde_json::json!({ "mode": "tone" });
        let (status, body) = start_talk_down(&app, 1, tone.clone()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        for (status, body) in [
            start_talk_down(&app, 1, tone.clone()).await,
            start_talk_down(&app, 2, tone.clone()).await,
            speaker_call(
                &app,
                Method::POST,
                &format!("/api/v1/admin/speakers/{speaker}/test"),
                None,
            )
            .await,
        ] {
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(error_code(&body), "talk_down_busy");
        }

        // A stop ends the session its own camera started: camera 2's leaves
        // camera 1's playing on the speaker they share.
        let stop = |camera: i64| format!("/api/v1/admin/cameras/{camera}/talk-down/stop");
        let (status, body) = speaker_call(&app, Method::POST, &stop(2), None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert!(
            talk_down_busy(&app).await,
            "camera 2 stopped camera 1's session"
        );
        let (status, body) = speaker_call(&app, Method::POST, &stop(1), None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        let seen = tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
        assert!(
            started.elapsed() < std::time::Duration::from_millis(1500),
            "BYE before the 2 s chime ended: {:?}",
            started.elapsed()
        );
        wait_idle(&app, std::time::Duration::from_secs(1)).await;

        let (status, body) = speaker_call(&app, Method::POST, &stop(1), None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "idle stop: {body}");
        let (status, _) = speaker_call(
            &app,
            Method::POST,
            "/api/v1/admin/cameras/999/talk-down/stop",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let actions = |rows: Vec<nexus_store::AuditEntry>| {
            rows.into_iter()
                .map(|r| (r.action, r.outcome))
                .collect::<Vec<_>>()
        };
        let cam1 = actions(
            store
                .list_audit_for_resource("camera", "1", 50)
                .await
                .unwrap(),
        );
        let cam2 = actions(
            store
                .list_audit_for_resource("camera", "2", 50)
                .await
                .unwrap(),
        );
        let count = |rows: &[(String, nexus_store::AuditOutcome)], action: &str, ok: bool| {
            rows.iter()
                .filter(|(a, o)| {
                    a == action && matches!(o, nexus_store::AuditOutcome::Success) == ok
                })
                .count()
        };
        assert_eq!(count(&cam1, "talk_down.start", true), 1, "{cam1:?}");
        assert_eq!(count(&cam1, "talk_down.start", false), 1, "{cam1:?}");
        assert_eq!(count(&cam2, "talk_down.start", false), 1, "{cam2:?}");
        assert_eq!(count(&cam1, "talk_down.stop", true), 2, "{cam1:?}");
        assert_eq!(count(&cam2, "talk_down.stop", true), 1, "{cam2:?}");
    }

    /// Every way camera 1 and its speaker `a` part: the camera moves to `b`
    /// (by either route), `a` drops the camera, either is deleted, or `a` is
    /// edited (a session plays on the speaker as it was read).
    const PARTINGS: [&str; 6] = [
        "camera to b",
        "b takes camera",
        "a drops camera",
        "delete a",
        "delete camera",
        "edit a",
    ];

    /// The request that makes one of [`PARTINGS`].
    fn parting(change: &str, a: i64, b: i64) -> (Method, String, Option<serde_json::Value>) {
        match change {
            "camera to b" => (
                Method::PUT,
                "/api/v1/admin/cameras/1/talk-down".to_string(),
                Some(serde_json::json!({ "speaker_id": b })),
            ),
            "b takes camera" => (
                Method::PUT,
                format!("/api/v1/admin/speakers/{b}/cameras"),
                Some(serde_json::json!({ "camera_ids": [1, 2] })),
            ),
            "a drops camera" => (
                Method::PUT,
                format!("/api/v1/admin/speakers/{a}/cameras"),
                Some(serde_json::json!({ "camera_ids": [] })),
            ),
            "delete a" => (Method::DELETE, format!("/api/v1/admin/speakers/{a}"), None),
            "edit a" => (
                Method::PUT,
                format!("/api/v1/admin/speakers/{a}"),
                Some(serde_json::json!({ "name": "spk", "host": "127.0.0.1", "port": 9 })),
            ),
            _ => (Method::DELETE, "/api/v1/admin/cameras/1".to_string(), None),
        }
    }

    /// A session ends as soon as its camera stops pairing with its speaker.
    /// No stop is sent; the camera's stop afterwards finds nothing, and never
    /// calls the new speaker.
    #[tokio::test]
    async fn talk_down_ends_when_its_camera_and_speaker_part() {
        for change in PARTINGS {
            let (port, _rtp, uas) = fake_speaker().await;
            let (app, store, _dir, a) =
                talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;
            let b_sip = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            seed_onvif_camera(&store, 2, None).await;
            let b = assign_speaker(&app, 2, "127.0.0.1", b_sip.local_addr().unwrap().port()).await;

            let started = std::time::Instant::now();
            let (status, body) =
                start_talk_down(&app, 1, serde_json::json!({ "mode": "tone" })).await;
            assert_eq!(status, StatusCode::OK, "{change}: {body}");
            let (method, uri, body) = parting(change, a, b);
            let (status, body) = speaker_call(&app, method, &uri, body).await;
            assert!(status.is_success(), "{change}: {status} {body}");

            let seen = tokio::time::timeout(std::time::Duration::from_secs(5), uas)
                .await
                .unwrap_or_else(|_| panic!("{change}: no BYE"))
                .unwrap();
            assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"], "{change}");
            assert!(
                started.elapsed() < std::time::Duration::from_millis(1500),
                "{change}: BYE before the 2 s chime ended: {:?}",
                started.elapsed()
            );
            let stop = "/api/v1/admin/cameras/1/talk-down/stop";
            let (status, body) = speaker_call(&app, Method::POST, stop, None).await;
            let want = if change == "delete camera" {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::NO_CONTENT
            };
            assert_eq!(status, want, "{change}: {body}");
            let mut buf = [0u8; 64];
            assert!(b_sip.try_recv(&mut buf).is_err(), "{change}: b was called");
        }
    }

    /// A start that read the camera's speaker before a parting, and claims
    /// it only after the parting's cleanup found nothing to end, is refused
    /// and never calls the speaker it read.
    #[tokio::test]
    async fn talk_down_start_from_a_speaker_read_before_a_parting_is_refused() {
        for change in PARTINGS {
            let (port, _rtp, mut uas) = fake_speaker().await;
            let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
            let app = super::router(state.clone());
            seed_onvif_camera(&store, 1, None).await;
            let a = assign_speaker(&app, 1, "127.0.0.1", port).await;
            let b_sip = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            seed_onvif_camera(&store, 2, None).await;
            let b = assign_speaker(&app, 2, "127.0.0.1", b_sip.local_addr().unwrap().port()).await;

            let read = store.speaker_for_camera(1).await.unwrap().unwrap();
            let (method, uri, body) = parting(change, a, b);
            let (status, body) = speaker_call(&app, method, &uri, body).await;
            assert!(status.is_success(), "{change}: {status} {body}");

            let audio = crate::talkdown::session::Audio::Tone;
            let refusal =
                match crate::speakers_admin::start_on(&state, 1, &read, &audio, None).await {
                    Err(refusal) => axum::response::IntoResponse::into_response(refusal),
                    Ok(_) => {
                        let seen = uas.await.unwrap();
                        panic!("{change}: the start called a: {:?}", sip_methods(&seen));
                    }
                };
            assert_eq!(refusal.status(), StatusCode::CONFLICT, "{change}");
            let body = to_bytes(refusal.into_body(), 64 * 1024).await.unwrap();
            let body = String::from_utf8(body.to_vec()).unwrap();
            assert_eq!(
                error_code(&body),
                "talk_down_unsupported",
                "{change}: {body}"
            );
            assert!(!state.talkdown.is_busy(a), "{change}: a stayed claimed");
            let heard = tokio::time::timeout(std::time::Duration::from_millis(200), &mut uas).await;
            assert!(heard.is_err(), "{change}: a was called");
            uas.abort();
            let mut buf = [0u8; 64];
            assert!(b_sip.try_recv(&mut buf).is_err(), "{change}: b was called");
        }
    }

    /// A speaker test that read the speaker before a delete or an edit, and
    /// claims it only after that change's cleanup found nothing to end, is
    /// refused and dials nothing.
    #[tokio::test]
    async fn talk_down_speaker_test_from_a_speaker_read_before_a_change_is_refused() {
        for change in ["delete a", "edit a"] {
            let (port, _rtp, mut uas) = fake_speaker().await;
            let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
            let app = super::router(state.clone());
            seed_onvif_camera(&store, 1, None).await;
            let a = assign_speaker(&app, 1, "127.0.0.1", port).await;

            let read = store.get_speaker(a).await.unwrap().unwrap();
            let (method, uri, body) = parting(change, a, a);
            let (status, body) = speaker_call(&app, method, &uri, body).await;
            assert!(status.is_success(), "{change}: {status} {body}");

            let refusal = match crate::speakers_admin::test_on(&state, &read).await {
                Err(refusal) => axum::response::IntoResponse::into_response(refusal),
                Ok(_) => {
                    let seen = uas.await.unwrap();
                    panic!("{change}: the test called a: {:?}", sip_methods(&seen));
                }
            };
            assert_eq!(refusal.status(), StatusCode::CONFLICT, "{change}");
            assert!(!state.talkdown.is_busy(a), "{change}: a stayed claimed");
            let heard = tokio::time::timeout(std::time::Duration::from_millis(200), &mut uas).await;
            assert!(heard.is_err(), "{change}: a was called");
            uas.abort();
        }
    }

    /// A parting while the speaker rings CANCELs the INVITE at once, not at
    /// the answer timeout; the start is refused and frees the speaker.
    #[tokio::test]
    async fn talk_down_parting_while_the_speaker_rings_cancels_the_call() {
        let rang = Arc::new(tokio::sync::Notify::new());
        let invite = std::sync::Mutex::new(String::new());
        let ringing = rang.clone();
        let (port, uas) = fake_uas("ACK", move |req| {
            if req.starts_with("INVITE") {
                *invite.lock().unwrap() = req.to_string();
                ringing.notify_one();
                vec![reply(req, "180 Ringing", "", "")]
            } else if req.starts_with("CANCEL") {
                let invite = invite.lock().unwrap();
                vec![
                    reply(&invite, "487 Request Terminated", "", ""),
                    reply(req, "200 OK", "", ""),
                ]
            } else {
                vec![]
            }
        })
        .await;
        let sessions = TalkdownSessions::default();
        let (app, store, _dir, a) = talkdown_app(sessions.clone(), "127.0.0.1", port).await;
        let b_sip = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        seed_onvif_camera(&store, 2, None).await;
        let b = assign_speaker(&app, 2, "127.0.0.1", b_sip.local_addr().unwrap().port()).await;

        let starting = app.clone();
        let start = tokio::spawn(async move {
            start_talk_down(&starting, 1, serde_json::json!({ "mode": "tone" })).await
        });
        tokio::time::timeout(std::time::Duration::from_secs(2), rang.notified())
            .await
            .expect("the speaker rang");
        let (method, uri, body) = parting("camera to b", a, b);
        let (status, body) = speaker_call(&app, method, &uri, body).await;
        assert!(status.is_success(), "{status} {body}");

        let seen = tokio::time::timeout(std::time::Duration::from_secs(2), uas)
            .await
            .expect("a CANCEL well before the 8 s answer timeout")
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "CANCEL", "ACK"]);
        let (status, body) = tokio::time::timeout(std::time::Duration::from_secs(1), start)
            .await
            .expect("the start answers once cancelled")
            .unwrap();
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(error_code(&body), "talk_down_unsupported");
        assert!(!sessions.is_busy(a), "a stayed claimed");
        let mut buf = [0u8; 64];
        assert!(b_sip.try_recv(&mut buf).is_err(), "b was called");
    }

    /// Camera 1 moves to the speaker camera 2 is playing on: camera 1's stop
    /// is not camera 2's, and the chime plays to its end.
    #[tokio::test]
    async fn talk_down_stop_never_ends_another_cameras_session() {
        // Speaker a, on the discard port, is never called.
        let (app, store, _dir, _a) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", 9).await;
        let (port, _rtp, uas) = fake_speaker().await;
        seed_onvif_camera(&store, 2, None).await;
        let b = assign_speaker(&app, 2, "127.0.0.1", port).await;

        let started = std::time::Instant::now();
        let (status, body) = start_talk_down(&app, 2, serde_json::json!({ "mode": "tone" })).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = speaker_call(
            &app,
            Method::PUT,
            "/api/v1/admin/cameras/1/talk-down",
            Some(serde_json::json!({ "speaker_id": b })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let stop = "/api/v1/admin/cameras/1/talk-down/stop";
        let (status, body) = speaker_call(&app, Method::POST, stop, None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert!(talk_down_busy(&app).await, "camera 2's session still plays");

        let seen = tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .expect("BYE after the chime")
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
        assert!(
            started.elapsed() >= std::time::Duration::from_secs(2),
            "camera 1's stop ended camera 2's chime: {:?}",
            started.elapsed()
        );
    }

    /// A stop that names a session ends only that one: a late stop for the
    /// camera's ended session leaves its next one playing. Its own id, or no
    /// id, ends it.
    #[tokio::test]
    async fn talk_down_stop_with_a_session_id_ends_only_that_session() {
        let (port, _rtp, uas) = fake_speaker().await;
        let (app, store, _dir, _) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;
        let tone = serde_json::json!({ "mode": "tone" });
        let stop = "/api/v1/admin/cameras/1/talk-down/stop";
        let session_id = |body: &str| speaker_json(body)["session_id"].clone();

        let (status, body) = start_talk_down(&app, 1, tone.clone()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let a = session_id(&body);
        let (status, body) = speaker_call(&app, Method::POST, stop, None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .expect("a's BYE")
            .unwrap();
        wait_idle(&app, std::time::Duration::from_secs(1)).await;

        for case in ["a's id", "b's id", "no body", "{}"] {
            let (port, _rtp, uas) = fake_speaker().await;
            assign_speaker(&app, 1, "127.0.0.1", port).await;
            let started = std::time::Instant::now();
            let (status, body) = start_talk_down(&app, 1, tone.clone()).await;
            assert_eq!(status, StatusCode::OK, "{case}: {body}");
            let b = session_id(&body);
            let stop_body = match case {
                "a's id" => Some(serde_json::json!({ "session_id": a })),
                "b's id" => Some(serde_json::json!({ "session_id": b })),
                "{}" => Some(serde_json::json!({})),
                _ => None,
            };
            let (status, body) = speaker_call(&app, Method::POST, stop, stop_body).await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{case}: {body}");
            let seen = tokio::time::timeout(std::time::Duration::from_secs(5), uas)
                .await
                .unwrap_or_else(|_| panic!("{case}: no BYE"))
                .unwrap();
            assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"], "{case}");
            let ended_early = started.elapsed() < std::time::Duration::from_millis(1500);
            assert_eq!(
                ended_early,
                case != "a's id",
                "{case}: the BYE came {:?} after the start",
                started.elapsed()
            );
            wait_idle(&app, std::time::Duration::from_secs(1)).await;
        }

        let bad = serde_json::json!({ "session_id": "not-a-uuid" });
        let (status, body) = speaker_call(&app, Method::POST, stop, Some(bad)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        let rows = store
            .list_audit_for_resource("camera", "1", 50)
            .await
            .unwrap();
        assert!(
            rows.iter().any(|r| r.action == "talk_down.stop"
                && r.after_json
                    .as_deref()
                    .is_some_and(|after| speaker_json(after)["session_id"] == a)),
            "the stop's audit row names the session"
        );
    }

    /// A stop body with a field the edge does not know (a misspelled
    /// `session_id`) is refused, not read as a stop of every session.
    #[tokio::test]
    async fn talk_down_stop_refuses_an_unknown_field() {
        let (port, _rtp, _uas) = fake_speaker().await;
        let (app, _store, _dir, _) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;
        let (status, body) = start_talk_down(&app, 1, serde_json::json!({ "mode": "tone" })).await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let misspelled = serde_json::json!({ "sessionId": speaker_json(&body)["session_id"] });
        let stop = "/api/v1/admin/cameras/1/talk-down/stop";
        let (status, body) = speaker_call(&app, Method::POST, stop, Some(misspelled)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            talk_down_busy(&app).await,
            "the refused stop ended the session"
        );
    }

    #[tokio::test]
    async fn talk_down_refuses_unknown_and_unassigned_cameras_and_unknown_modes() {
        let (app, store, _dir) = build_test_router(None).await;
        seed_onvif_camera(&store, 1, None).await;
        seed_onvif_camera(&store, 2, None).await;
        let tone = serde_json::json!({ "mode": "tone" });

        let (status, body) = start_talk_down(&app, 999, tone.clone()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        let (status, body) = start_talk_down(&app, 2, tone.clone()).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(error_code(&body), "talk_down_unsupported");

        // Nothing listens on the discard port; no call is placed for these.
        assign_speaker(&app, 1, "127.0.0.1", 9).await;
        for bad in [
            serde_json::json!({ "mode": "siren" }),
            serde_json::json!({}),
            serde_json::json!({ "mode": "clip" }),
            // D13: the fetch-by-URL mode is gone.
            serde_json::json!({
                "mode": "clip",
                "clip": { "url": "https://blob.example/x.wav", "sha256": "00" },
            }),
            serde_json::json!({ "mode": "stored" }),
            serde_json::json!({ "mode": "stored", "audio_uid": "u", "volume": 101 }),
        ] {
            let (status, body) = start_talk_down(&app, 1, bad.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
        }
        let (status, body) =
            speaker_call(&app, Method::POST, "/api/v1/admin/speakers/999/test", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(!talk_down_busy(&app).await);
    }

    #[tokio::test]
    async fn talk_down_to_a_silent_speaker_is_502_and_frees_it() {
        let silent = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = silent.local_addr().unwrap().port();
        let (app, _store, _dir, _) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;

        let (status, body) = start_talk_down(&app, 1, serde_json::json!({ "mode": "tone" })).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
        assert_eq!(error_code(&body), "speaker_unreachable");
        assert_eq!(speaker_json(&body)["message"], "speaker did not answer");
        assert!(!talk_down_busy(&app).await);
        // A start that gets as far as claiming the speaker is not refused as busy.
        let unknown = serde_json::json!({ "mode": "stored", "audio_uid": "nope" });
        let (status, body) = start_talk_down(&app, 1, unknown).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(error_code(&body), "audio_not_found");
    }

    #[tokio::test]
    async fn talk_down_stored_plays_the_library_samples_at_the_body_volume() {
        let samples: Vec<i16> = (0..800)
            .map(|i| ((i * 977) % 20_000 - 10_000) as i16)
            .collect();
        let (port, rtp, uas) = fake_speaker().await;
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = library_sessions(&store, &bus);
        let app = super::router(state);
        seed_onvif_camera(&store, 1, None).await;
        assign_speaker(&app, 1, "127.0.0.1", port).await;
        store_ready_clip(&store, CLIP_UID, &samples).await;

        let (_, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/cameras/1/talk-down", None).await;
        assert!(speaker_json(&body)["modes"]
            .as_array()
            .unwrap()
            .contains(&"stored".into()));
        let play = serde_json::json!({ "mode": "stored", "audio_uid": CLIP_UID, "volume": 50 });
        let (status, body) = start_talk_down(&app, 1, play).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(speaker_json(&body)["mode"], "stored");
        let seen = tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
        wait_idle(&app, std::time::Duration::from_secs(1)).await;
        let want: Vec<u8> = samples[..160]
            .iter()
            .map(|&s| crate::talkdown::g711::ulaw(crate::talkdown::limit(f32::from(s) * 0.1)))
            .collect();
        assert_eq!(
            rtp_frames(&rtp)[0],
            want,
            "the first frame at session volume 50"
        );
    }

    #[tokio::test]
    async fn talk_down_stored_refuses_unknown_and_pending_audio_after_claiming() {
        // A speaker that never hears a request: any INVITE would land here.
        let silent = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = silent.local_addr().unwrap().port();
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = library_sessions(&store, &bus);
        let sessions = state.talkdown.clone();
        let app = super::router(state);
        seed_onvif_camera(&store, 1, None).await;
        assign_speaker(&app, 1, "127.0.0.1", port).await;
        store
            .upsert_talkdown_pending(&nexus_store::NewAudio {
                uid: CLIP_UID.into(),
                name: "pending".into(),
                description: None,
                kind: nexus_store::AudioKind::Clip,
                tts_text: None,
                tts_voice: None,
                version_token: Some("00".into()),
            })
            .await
            .unwrap();
        let stored = |uid: &str| serde_json::json!({ "mode": "stored", "audio_uid": uid });

        let (status, body) = start_talk_down(&app, 1, stored("nope")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(error_code(&body), "audio_not_found");
        let (status, body) = start_talk_down(&app, 1, stored(CLIP_UID)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(error_code(&body), "audio_not_ready");
        assert!(!talk_down_busy(&app).await, "a refusal frees the speaker");

        // The claim comes before the store read: a busy speaker answers busy
        // even for audio that does not exist.
        let speaker = store.speaker_for_camera(1).await.unwrap().unwrap();
        let held = sessions.start(
            crate::talkdown::session::StartRequest {
                speaker: &speaker,
                output: store.speaker_output(speaker.id).await.unwrap(),
                camera_id: Some(1),
                origin: crate::talkdown::session::Origin::Manual,
                audio: &crate::talkdown::session::Audio::Tone,
                event_id: None,
            },
            std::future::pending::<bool>(),
        );
        tokio::pin!(held);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut held)
                .await
                .is_err(),
            "parked on its pairing re-read, holding the speaker"
        );
        let (status, body) = start_talk_down(&app, 1, stored("nope")).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(error_code(&body), "talk_down_busy");

        let mut buf = [0u8; 2048];
        let heard =
            tokio::time::timeout(std::time::Duration::from_millis(200), silent.recv(&mut buf))
                .await;
        assert!(heard.is_err(), "a refused play placed a call");
    }

    // ===============================================================
    // SPEC-086 — text-to-speech (Task 10)
    // ===============================================================

    /// Sessions with a library over `store` and a fake text-to-speech
    /// helper whose voice ids pick its behaviour (`fake-tts.sh`).
    fn tts_sessions(
        store: &Arc<Store>,
        bus: &Arc<dyn nexus_bus::Bus>,
        voices: &[&str],
    ) -> TalkdownSessions {
        let tts = Arc::new(crate::talkdown::tts::tests::fake(voices));
        let (library, _worker) =
            crate::talkdown::library::Library::spawn(store.clone(), bus.clone(), true, Some(tts));
        TalkdownSessions::with_library(library)
    }

    async fn talk_down_modes(app: &axum::Router) -> Vec<serde_json::Value> {
        let (_, body) =
            speaker_call(app, Method::GET, "/api/v1/admin/cameras/1/talk-down", None).await;
        speaker_json(&body)["modes"].as_array().unwrap().clone()
    }

    #[tokio::test]
    async fn talk_down_tts_plays_the_rendered_text_and_audits_it() {
        let (port, rtp, uas) = fake_speaker().await;
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = tts_sessions(&store, &bus, &["en-US-female", "fail"]);
        let app = super::router(state);
        seed_onvif_camera(&store, 1, None).await;
        assign_speaker(&app, 1, "127.0.0.1", port).await;
        assert!(talk_down_modes(&app).await.contains(&"tts".into()));

        let play = serde_json::json!({ "mode": "tts", "text": "Please leave the area" });
        let (status, body) = start_talk_down(&app, 1, play).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(speaker_json(&body)["mode"], "tts");
        let seen = tokio::time::timeout(std::time::Duration::from_secs(10), uas)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
        wait_idle(&app, std::time::Duration::from_secs(1)).await;
        let frames = rtp_frames(&rtp);
        // 22 bytes of input, 800 samples each, in 160-sample frames, and the tail.
        assert!(frames.len() >= 22 * 5, "{} frames", frames.len());
        assert!(!is_silent(&frames[0]));

        // The audit row records the mode and the text.
        let rows = store
            .list_audit_for_resource("camera", "1", 50)
            .await
            .unwrap();
        let start = rows
            .iter()
            .find(|r| r.action == "talk_down.start")
            .expect("a talk_down.start row");
        let after: serde_json::Value =
            serde_json::from_str(start.after_json.as_deref().unwrap()).unwrap();
        assert_eq!(after["mode"], "tts");
        assert_eq!(after["text"], "Please leave the area");
    }

    #[tokio::test]
    async fn talk_down_tts_refuses_bad_text_unknown_voices_and_failed_renders() {
        // A speaker that never hears a request: any INVITE would land here.
        let silent = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = silent.local_addr().unwrap().port();
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = tts_sessions(&store, &bus, &["en-US-female", "fail"]);
        let app = super::router(state);
        seed_onvif_camera(&store, 1, None).await;
        assign_speaker(&app, 1, "127.0.0.1", port).await;

        for (play, want, code) in [
            (
                serde_json::json!({ "mode": "tts", "text": "x".repeat(121) }),
                StatusCode::UNPROCESSABLE_ENTITY,
                "tts_invalid",
            ),
            (
                serde_json::json!({ "mode": "tts", "text": " \n " }),
                StatusCode::UNPROCESSABLE_ENTITY,
                "tts_invalid",
            ),
            (
                serde_json::json!({ "mode": "tts", "text": "Leave", "voice": "es-ES-male" }),
                StatusCode::UNPROCESSABLE_ENTITY,
                "tts_invalid",
            ),
            (
                serde_json::json!({ "mode": "tts", "text": "Leave", "volume": 101 }),
                StatusCode::BAD_REQUEST,
                "bad_request",
            ),
            (
                serde_json::json!({ "mode": "tts", "text": "Leave", "voice": "fail" }),
                StatusCode::BAD_GATEWAY,
                "tts_failed",
            ),
        ] {
            let (status, body) = start_talk_down(&app, 1, play.clone()).await;
            assert_eq!(status, want, "{play}: {body}");
            assert_eq!(error_code(&body), code, "{play}");
            assert!(!talk_down_busy(&app).await, "a refusal frees the speaker");
        }
        let mut buf = [0u8; 2048];
        let heard =
            tokio::time::timeout(std::time::Duration::from_millis(200), silent.recv(&mut buf))
                .await;
        assert!(heard.is_err(), "a refused play placed a call");
        // Duplicate tags cannot smuggle a mode past the permission check.
        assert!(serde_json::from_str::<crate::talkdown::session::Audio>(
            r#"{"mode":"tts","mode":"stored","audio_uid":"x","text":"t"}"#
        )
        .is_err());
    }

    #[tokio::test]
    async fn talk_down_tts_without_a_helper_is_409_and_not_a_mode() {
        let silent = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = silent.local_addr().unwrap().port();
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = library_sessions(&store, &bus);
        let app = super::router(state);
        seed_onvif_camera(&store, 1, None).await;
        assign_speaker(&app, 1, "127.0.0.1", port).await;
        assert!(!talk_down_modes(&app).await.contains(&"tts".into()));
        let play = serde_json::json!({ "mode": "tts", "text": "Please leave the area" });
        let (status, body) = start_talk_down(&app, 1, play).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(error_code(&body), "tts_unavailable");
        let (status, body) = speaker_call(
            &app,
            Method::POST,
            "/api/v1/admin/talkdown/tts/preview",
            Some(serde_json::json!({ "text": "Hi", "voice": "en-US-female" })),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(error_code(&body), "tts_unavailable");
    }

    #[tokio::test]
    async fn library_tts_items_render_to_ready_or_fail_with_the_reason() {
        use nexus_store::AudioStatus;
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = tts_sessions(&store, &bus, &["en-US-female", "fail"]);
        let app = super::router(state);
        let tts = |uid: &str, voice: &str| {
            serde_json::json!({ "uid": uid, "name": "Leave", "kind": "tts",
                "text": "Please leave the area now.", "voice": voice })
        };
        // A voice this core lacks is a failed item, not a refused sync.
        let push = serde_json::json!([
            tts(TTS_UID, "en-US-female"),
            tts(LOCAL_UID, "es-ES-male"),
            tts(CLIP_UID, "fail"),
        ]);
        let (status, body) = talkdown_apply(&app, push, 1).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(settled(&store, TTS_UID).await, AudioStatus::Ready);
        let pcm = store.talkdown_audio_pcm(TTS_UID).await.unwrap().unwrap();
        assert_eq!(pcm.len(), 27 * 800, "26 characters and the newline");
        assert_eq!(settled(&store, LOCAL_UID).await, AudioStatus::Failed);
        let unknown = store.get_talkdown_audio(LOCAL_UID).await.unwrap().unwrap();
        assert!(unknown.error.unwrap().contains("unknown voice"));
        assert_eq!(settled(&store, CLIP_UID).await, AudioStatus::Failed);
        let failed = store.get_talkdown_audio(CLIP_UID).await.unwrap().unwrap();
        assert!(failed.error.unwrap().starts_with("text-to-speech failed"));

        // The ready item plays.
        let (port, _rtp, uas) = fake_speaker().await;
        seed_onvif_camera(&store, 1, None).await;
        assign_speaker(&app, 1, "127.0.0.1", port).await;
        let play = serde_json::json!({ "mode": "stored", "audio_uid": TTS_UID });
        let (status, body) = start_talk_down(&app, 1, play).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let seen = tokio::time::timeout(std::time::Duration::from_secs(10), uas)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
    }

    /// The local preview answers a WAV; the upload preview PUTs one to the
    /// cloud's write SAS and answers its digest and length.
    #[tokio::test]
    async fn tts_previews_render_a_wav_locally_and_to_a_write_sas() {
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = tts_sessions(&store, &bus, &["en-US-female"]);
        let app = super::router(state);

        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/talkdown/tts/preview")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({ "text": "Hi there", "voice": "en-US-female" }).to_string(),
            ))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()["content-type"], "audio/wav");
        let file = to_bytes(res.into_body(), 1 << 20).await.unwrap();
        assert_eq!(&file[..4], b"RIFF");
        assert_eq!(file.len(), 44 + 9 * 800 * 2);

        for bad in [
            serde_json::json!({ "text": "Hi", "voice": "es-ES-male" }),
            serde_json::json!({ "text": "", "voice": "en-US-female" }),
            serde_json::json!({ "text": "x".repeat(501), "voice": "en-US-female" }),
        ] {
            let (status, body) = speaker_call(
                &app,
                Method::POST,
                "/api/v1/admin/talkdown/tts/preview",
                Some(bad.clone()),
            )
            .await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{bad}: {body}");
            assert_eq!(error_code(&body), "tts_invalid");
        }

        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("PUT"))
            .respond_with(wiremock::ResponseTemplate::new(201))
            .mount(&server)
            .await;
        let base = server.uri().replace("127.0.0.1", "localhost");
        let upload = |url: String| serde_json::json!({ "text": "Hi there", "voice": "en-US-female", "upload_url": url });
        let (status, body) = speaker_call(
            &app,
            Method::POST,
            "/api/v1/admin/talkdown/tts/preview-upload",
            Some(upload(format!("{base}/p.wav?sig=SAS-SIGNATURE"))),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let got = server.received_requests().await.unwrap();
        assert_eq!(got.len(), 1);
        let v = speaker_json(&body);
        assert_eq!(v["sha256"], sha256_hex(&got[0].body));
        assert_eq!(v["duration_ms"], 900);

        // An IP-literal host is refused, and the URL is never echoed.
        let ip = format!("{}/p.wav?sig=SAS-SIGNATURE", server.uri());
        let (status, body) = speaker_call(
            &app,
            Method::POST,
            "/api/v1/admin/talkdown/tts/preview-upload",
            Some(upload(ip)),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
        assert_eq!(error_code(&body), "preview_upload_failed");
        assert!(!body.contains("SAS-SIGNATURE") && !body.contains("127.0.0.1"));
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    // ===============================================================
    // ADR-095 — plays, arming and status
    // ===============================================================

    async fn audit_actions(store: &Store) -> Vec<nexus_store::AuditEntry> {
        store
            .list_audit_filtered(&nexus_store::AuditFilter::default(), 200, 0)
            .await
            .unwrap()
    }

    /// The finished play rows, once every play has ended.
    async fn finished_plays(store: &Store, n: usize) -> Vec<nexus_store::TalkdownPlay> {
        for _ in 0..200 {
            let plays = store
                .list_talkdown_plays(&nexus_store::PlayFilter::default())
                .await
                .unwrap();
            if plays.len() == n && plays.iter().all(|p| p.result.is_some()) {
                return plays;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("{n} finished plays never appeared");
    }

    /// ADR-095 (a), (g): the start route, which is also the only path a
    /// cloud RPC has to a play, records a manual play whatever the body
    /// claims; the play links to the alert it names. The plays route
    /// filters by alert, camera and time.
    #[tokio::test]
    async fn a_camera_start_is_a_manual_play_linked_to_its_alert_whatever_the_body_says() {
        let (port, _rtp, uas) = fake_speaker().await;
        let (app, store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;
        let event = uuid::Uuid::now_v7().to_string();
        let body = serde_json::json!({
            "mode": "tone", "event_id": event, "origin": "rule", "rule_id": "r1", "step": 1,
        });
        let (status, body) = start_talk_down(&app, 1, body).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .unwrap()
            .unwrap();
        let p = &finished_plays(&store, 1).await[0];
        assert_eq!(
            (
                p.origin.as_str(),
                p.rule_id.as_deref(),
                p.step,
                p.mode.as_str()
            ),
            ("manual", None, None, "tone")
        );
        assert_eq!(p.event_id.as_deref(), Some(event.as_str()));
        assert_eq!(
            (p.camera_id, p.speaker_id, p.result.as_deref()),
            (Some(1), speaker, Some("played"))
        );

        let rows = |q: String| {
            let app = app.clone();
            async move {
                let (status, body) = speaker_call(
                    &app,
                    Method::GET,
                    &format!("/api/v1/admin/talkdown/plays{q}"),
                    None,
                )
                .await;
                assert_eq!(status, StatusCode::OK, "{q}: {body}");
                speaker_json(&body).as_array().unwrap().len()
            }
        };
        assert_eq!(rows(format!("?event_id={event}")).await, 1);
        assert_eq!(rows("?event_id=other".into()).await, 0);
        assert_eq!(rows("?camera_id=1&limit=5".into()).await, 1);
        assert_eq!(rows("?camera_id=2".into()).await, 0);
        assert_eq!(rows("?since=2999-01-01T00:00:00Z".into()).await, 0);
        let (_, body) = speaker_call(&app, Method::GET, "/api/v1/admin/talkdown/plays", None).await;
        let row = &speaker_json(&body)[0];
        assert_eq!(
            (row["origin"].as_str(), row["result"].as_str()),
            (Some("manual"), Some("played"))
        );
        let (status, _) = speaker_call(
            &app,
            Method::GET,
            "/api/v1/admin/talkdown/plays?limit=0",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, body) = start_talk_down(
            &app,
            1,
            serde_json::json!({ "mode": "tone", "event_id": "not-a-uuid" }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }

    /// The talk-down GET tells a rule play from an operator's, names the
    /// rule, and carries the speaker's arming; the camera's stop ends it.
    #[tokio::test]
    async fn get_talk_down_shows_a_rule_plays_origin_and_rule_name() {
        let (port, _rtp, _uas) = fake_speaker().await;
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = library_sessions(&store, &bus);
        let sessions = state.talkdown.clone();
        let app = super::router(state);
        seed_onvif_camera(&store, 1, None).await;
        assign_speaker(&app, 1, "127.0.0.1", port).await;
        store_ready_clip(&store, CLIP_UID, &[100; 80_000]).await;
        let rule: nexus_config::RuleConfig = serde_json::from_value(serde_json::json!({
            "id": "r1", "name": "Gate rule", "when": "true", "severity": "low",
        }))
        .unwrap();
        store.upsert_rule(&rule).await.unwrap();

        let (_, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/cameras/1/talk-down", None).await;
        let view = speaker_json(&body);
        assert_eq!(view["origin"], serde_json::Value::Null, "{view}");
        assert_eq!(
            (view["armed"].as_bool(), &view["rearm_at"]),
            (Some(true), &serde_json::Value::Null)
        );

        let speaker = store.speaker_for_camera(1).await.unwrap().unwrap();
        let audio = crate::talkdown::session::Audio::Stored {
            audio_uid: CLIP_UID.into(),
            volume: None,
            repeat: 1,
        };
        let req = crate::talkdown::session::StartRequest {
            speaker: &speaker,
            output: store.speaker_output(speaker.id).await.unwrap(),
            camera_id: Some(1),
            origin: crate::talkdown::session::Origin::Rule {
                rule_id: "r1".into(),
                step: 1,
            },
            audio: &audio,
            event_id: None,
        };
        let Ok((_, _, playing)) = sessions.start(req, async { true }).await else {
            panic!("the rule play starts");
        };
        let (_, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/cameras/1/talk-down", None).await;
        let view = speaker_json(&body);
        assert_eq!(view["busy"], true, "{view}");
        assert_eq!(view["origin"], "rule", "{view}");
        assert_eq!(view["rule_id"], "r1");
        assert_eq!(view["rule_name"], "Gate rule");

        let (status, _) = speaker_call(
            &app,
            Method::POST,
            "/api/v1/admin/cameras/1/talk-down/stop",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(matches!(
            playing.await.unwrap(),
            Ok(crate::talkdown::session::Ended::Stopped)
        ));
    }

    /// ADR-095: a disarm that is indefinite or longer than 24 h needs a
    /// reason, which is stored, shown and audited; arming clears it.
    #[tokio::test]
    async fn arming_needs_a_reason_past_24_h_and_the_reason_is_stored_and_audited() {
        let (app, store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", 9).await;
        seed_onvif_camera(&store, 2, None).await;
        let core = "/api/v1/admin/talkdown/arming";
        let camera = "/api/v1/admin/cameras/1/talk-down/arming";
        let put = |uri: &'static str, body: serde_json::Value| {
            let app = app.clone();
            async move { speaker_call(&app, Method::PUT, uri, Some(body)).await }
        };
        let in_hours = |h: i64| (chrono::Utc::now() + chrono::Duration::hours(h)).to_rfc3339();
        for (uri, body) in [
            (core, serde_json::json!({ "armed": false })),
            (
                core,
                serde_json::json!({ "armed": false, "rearm_at": in_hours(25) }),
            ),
            (camera, serde_json::json!({ "armed": false })),
            (
                core,
                serde_json::json!({ "armed": false, "rearm_at": in_hours(-1), "reason": "x" }),
            ),
            (
                core,
                serde_json::json!({ "armed": false, "reason": "x".repeat(201) }),
            ),
            (core, serde_json::json!({ "armed": false, "reason": "  " })),
            (
                core,
                serde_json::json!({ "armed": false, "reason": "x", "extra": 1 }),
            ),
        ] {
            let (status, body) = put(uri, body.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {body}");
        }
        assert!(
            store.talkdown_core().await.unwrap().auto_armed,
            "nothing stored"
        );

        // Within 24 h: no reason needed.
        let (status, body) = put(
            core,
            serde_json::json!({ "armed": false, "rearm_at": in_hours(2) }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let c = store.talkdown_core().await.unwrap();
        assert!(!c.auto_armed && c.auto_rearm_at.is_some() && c.auto_disarm_reason.is_none());

        // Indefinitely, with a reason: stored and audited.
        let (status, body) = put(
            core,
            serde_json::json!({ "armed": false, "reason": "roof works" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let c = store.talkdown_core().await.unwrap();
        assert_eq!(
            (
                c.auto_armed,
                c.auto_rearm_at,
                c.auto_disarm_reason.as_deref()
            ),
            (false, None, Some("roof works"))
        );
        let audits = audit_actions(&store).await;
        let row = audits
            .iter()
            .find(|a| a.action == "talk_down.arming")
            .unwrap();
        assert!(
            row.after_json.as_deref().unwrap().contains("roof works"),
            "{row:?}"
        );

        // The camera's speaker; shown on the talk-down GET.
        let (status, body) = put(
            camera,
            serde_json::json!({ "armed": false, "reason": "tenant asked" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let a = store.speaker_arming(speaker).await.unwrap().unwrap();
        assert_eq!(
            (a.armed, a.reason.as_deref()),
            (false, Some("tenant asked"))
        );
        let (_, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/cameras/1/talk-down", None).await;
        let view = speaker_json(&body);
        assert_eq!(
            (view["armed"].as_bool(), view["disarm_reason"].as_str()),
            (Some(false), Some("tenant asked"))
        );
        let (status, body) = put(
            "/api/v1/admin/cameras/2/talk-down/arming",
            serde_json::json!({ "armed": true }),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "no speaker: {body}");

        // One speaker directly, with the same rules; 404 for an unknown one.
        let speaker_uri = format!("/api/v1/admin/speakers/{speaker}/arming");
        let (status, body) = speaker_call(
            &app,
            Method::PUT,
            &speaker_uri,
            Some(serde_json::json!({ "armed": false, "rearm_at": in_hours(48) })),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "past 24 h needs a reason: {body}"
        );
        let (status, body) = speaker_call(
            &app,
            Method::PUT,
            &speaker_uri,
            Some(serde_json::json!({ "armed": false, "rearm_at": in_hours(48), "reason": "rewiring" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let v = speaker_json(&body);
        assert_eq!(
            (
                v["armed"].as_bool(),
                v["reason"].as_str(),
                v["speaker_id"].as_i64()
            ),
            (Some(false), Some("rewiring"), Some(speaker))
        );
        assert!(v["rearm_at"].is_string(), "{v}");
        let a = store.speaker_arming(speaker).await.unwrap().unwrap();
        assert_eq!((a.armed, a.reason.as_deref()), (false, Some("rewiring")));
        let audits = audit_actions(&store).await;
        assert!(audits.iter().any(|r| r.action == "talk_down.arming"
            && r.resource_kind.as_deref() == Some("speaker")
            && r.after_json
                .as_deref()
                .is_some_and(|j| j.contains("rewiring"))));
        let (status, _) = speaker_call(
            &app,
            Method::PUT,
            "/api/v1/admin/speakers/999/arming",
            Some(serde_json::json!({ "armed": true })),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // Arming clears the re-arm time and the reason.
        let (status, _) = put(core, serde_json::json!({ "armed": true, "reason": "done" })).await;
        assert_eq!(status, StatusCode::OK);
        let c = store.talkdown_core().await.unwrap();
        assert!(c.auto_armed && c.auto_disarm_reason.is_none());
    }

    #[tokio::test]
    async fn talkdown_status_reports_caps_arming_coverage_audio_and_estimated_stats() {
        let (app, store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", 9).await;
        seed_onvif_camera(&store, 2, None).await;
        store_ready_clip(&store, CLIP_UID, &[1; 800]).await;
        let play = |outcome: Option<&str>| nexus_store::NewPlay {
            session_id: "s".into(),
            origin: if outcome.is_some() { "rule" } else { "manual" }.into(),
            rule_id: outcome.map(|_| "r1".into()),
            step: None,
            event_id: None,
            camera_id: Some(1),
            speaker_id: speaker,
            audio_uid: None,
            mode: "stored".into(),
        };
        let id = store
            .insert_talkdown_play(&play(Some("cleared")))
            .await
            .unwrap();
        store
            .set_talkdown_play_outcome(id, "cleared")
            .await
            .unwrap();
        store.insert_talkdown_play(&play(None)).await.unwrap();

        let (status, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/talkdown/status", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let s = speaker_json(&body);
        assert!(
            s["caps"]
                .as_array()
                .unwrap()
                .contains(&"talkdown_rules".into()),
            "{s}"
        );
        assert_eq!(s["cloud_allowed"], false, "never heard true");
        assert_eq!(s["armed"]["core"]["armed"], true);
        assert_eq!(s["armed"]["speakers"][0]["id"], speaker);
        assert_eq!(s["speakers"][0]["id"], speaker);
        assert_eq!(
            s["speakers"][0]["online"],
            serde_json::Value::Null,
            "not probed yet"
        );
        let coverage = s["coverage"].as_array().unwrap();
        assert!(coverage.contains(&serde_json::json!({ "camera_id": 1, "camera_name": "cam-1", "speaker_id": speaker })), "{s}");
        assert!(
            coverage.contains(
                &serde_json::json!({ "camera_id": 2, "camera_name": "cam-2", "speaker_id": null })
            ),
            "{s}"
        );
        assert_eq!(
            (s["audio"]["ready"].as_u64(), s["audio"]["failed"].as_u64()),
            (Some(1), Some(0))
        );
        assert_eq!(s["audio"]["items"][0]["uid"], CLIP_UID);
        assert_eq!(s["rules"], serde_json::json!([]));
        assert_eq!(s["stats"]["24h"]["plays"], 1, "rule plays only");
        assert_eq!(s["stats"]["7d"]["cleared"], 1);
        assert_eq!(s["stats"]["24h"]["persisted"], 0);
        assert_eq!(s["outcomes_estimated"], true);
        assert_eq!(s["voices"], serde_json::json!([]), "no text-to-speech here");

        // The speakers GETs carry each speaker's stored output.
        let (_, body) = speaker_call(
            &app,
            Method::GET,
            &format!("/api/v1/admin/speakers/{speaker}"),
            None,
        )
        .await;
        let out = &speaker_json(&body)["output"];
        assert_eq!(
            out,
            &serde_json::json!({ "volume": 100, "boost": false, "hw_volume": false, "auto_max_per_hour": 6 }),
            "{body}"
        );
        let (_, body) = speaker_call(&app, Method::GET, "/api/v1/admin/speakers", None).await;
        assert_eq!(&speaker_json(&body)[0]["output"], out);
        // ...but the audit rows record the configuration only.
        let audits = audit_actions(&store).await;
        let created = audits
            .iter()
            .find(|r| r.action == "speaker.create")
            .and_then(|r| r.after_json.clone())
            .unwrap();
        assert!(
            !created.contains("output") && created.contains("camera_ids"),
            "{created}"
        );
    }

    /// The status lists the voices the text-to-speech helper offers.
    #[tokio::test]
    async fn talkdown_status_lists_the_tts_voices() {
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = tts_sessions(&store, &bus, &["en-US-female"]);
        let app = super::router(state);
        let (status, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/talkdown/status", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            speaker_json(&body)["voices"],
            serde_json::json!([{ "id": "en-US-female", "label": "en-US-female", "language": "en-US" }])
        );
    }

    // ===============================================================
    // SPEC-086 — the `talkdown_audio` fleet category
    // ===============================================================

    async fn talkdown_apply(
        app: &axum::Router,
        effective: serde_json::Value,
        revision: i64,
    ) -> (StatusCode, serde_json::Value) {
        let body = serde_json::json!({
            "effective": effective,
            "scope": { "type": "org", "id": "00000000-0000-0000-0000-000000000000" },
            "mode": "merge",
            "revision": revision,
        });
        let (status, body) = speaker_call(
            app,
            Method::POST,
            "/api/v1/admin/fleet/talkdown_audio",
            Some(body),
        )
        .await;
        assert!(!body.contains("SAS-SIGNATURE"), "URL echoed: {body}");
        (status, speaker_json(&body))
    }

    /// Wait until the item leaves `pending`; returns its status.
    async fn settled(store: &Store, uid: &str) -> nexus_store::AudioStatus {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let a = store.get_talkdown_audio(uid).await.unwrap().unwrap();
            if a.status != nexus_store::AudioStatus::Pending {
                return a.status;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{uid} still pending"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn fleet_apply_talkdown_audio_downloads_in_the_background_and_reports_the_hash() {
        use futures::StreamExt;
        use nexus_bus::BusExt;
        use nexus_store::AudioStatus;

        let quiet: Vec<i16> = (0..800)
            .map(|i| if i % 2 == 0 { 300 } else { -300 })
            .collect();
        let first = wav(1, 8000, &quiet);
        let second = wav(1, 8000, &quiet[..400]);
        let server = wiremock::MockServer::start().await;
        serve(&server, "/a.wav", first.clone()).await;
        serve(&server, "/b.wav", second.clone()).await;
        // A blob host is a name, never an IP literal.
        let base = server.uri().replace("127.0.0.1", "localhost");
        let url = |path: &str| format!("{base}{path}?sv=1&sig=SAS-SIGNATURE");
        let hits = || async { server.received_requests().await.unwrap().len() };

        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = library_sessions(&store, &bus);
        let app = super::router(state);
        let mut changed = bus
            .subscribe::<serde_json::Value>(nexus_bus::topic::CONFIG_CHANGED)
            .await
            .unwrap();
        // An item made on this core, which no fleet push may touch.
        store_ready_clip(&store, LOCAL_UID, &[1, 2, 3]).await;
        assert_eq!(
            crate::fleet_hash::compute(&store)
                .await
                .unwrap()
                .talkdown_audio,
            None
        );

        let clip = |path: &str, sha: String| {
            serde_json::json!({ "uid": CLIP_UID, "name": "Store closed",
                "description": "After hours", "kind": "clip", "sha256": sha,
                "url": url(path), "duration_ms": 100 })
        };
        let tts = serde_json::json!({ "uid": TTS_UID, "name": "Leave", "kind": "tts",
            "text": "Please leave the area now.", "voice": "en_US-female" });

        // Answers at once with every item pending; the worker then fetches,
        // normalises and readies the clip, and publishes each change.
        let push = serde_json::json!([clip("/a.wav", sha256_hex(&first)), tts.clone()]);
        let (status, body) = talkdown_apply(&app, push.clone(), 7).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["category"], "talkdown_audio");
        assert_eq!(
            body["items"],
            serde_json::json!([
                { "uid": CLIP_UID, "status": "pending" },
                { "uid": TTS_UID, "status": "pending" },
            ])
        );
        assert_eq!(settled(&store, CLIP_UID).await, AudioStatus::Ready);
        // This core has no text-to-speech helper.
        assert_eq!(settled(&store, TTS_UID).await, AudioStatus::Failed);
        let pcm = store.talkdown_audio_pcm(CLIP_UID).await.unwrap().unwrap();
        assert_eq!(pcm.len(), quiet.len());
        assert!(pcm[0] > 3000, "normalised up from -40 dBFS: {}", pcm[0]);
        assert_eq!(hits().await, 1);
        let mut events = 0;
        while let Ok(Some(_)) =
            tokio::time::timeout(std::time::Duration::from_millis(200), changed.next()).await
        {
            events += 1;
        }
        assert!(events >= 3, "the apply and each item published: {events}");

        // The digest covers the managed, ready clip only.
        let ready_clip = store.get_talkdown_audio(CLIP_UID).await.unwrap().unwrap();
        let want = crate::fleet_hash::sha256_canonical(&serde_json::json!([
            crate::talkdown::library::contract_json(&ready_clip)
        ]));
        let hash = crate::fleet_hash::compute(&store)
            .await
            .unwrap()
            .talkdown_audio;
        assert_eq!(hash.as_deref(), Some(want.as_str()));

        // Unchanged content fetches nothing; a new name is taken in place.
        let mut renamed = push.clone();
        renamed[0]["name"] = "Closed".into();
        let (status, body) = talkdown_apply(&app, renamed, 7).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["items"][0]["status"], "ready");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(hits().await, 1, "an unchanged clip is not fetched again");
        let a = store.get_talkdown_audio(CLIP_UID).await.unwrap().unwrap();
        assert_eq!((a.name.as_str(), a.status), ("Closed", AudioStatus::Ready));

        // An older revision is stale and changes nothing.
        let (status, body) = talkdown_apply(
            &app,
            serde_json::json!([clip("/b.wav", sha256_hex(&second))]),
            6,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, serde_json::json!({ "stale": true }));
        assert_eq!(store.talkdown_core().await.unwrap().library_revision, 7);
        assert!(store.get_talkdown_audio(TTS_UID).await.unwrap().is_some());
        assert_eq!(hits().await, 1);

        // A changed sha256 fetches again.
        let (status, body) = talkdown_apply(
            &app,
            serde_json::json!([clip("/b.wav", sha256_hex(&second))]),
            8,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(settled(&store, CLIP_UID).await, AudioStatus::Ready);
        assert_eq!(hits().await, 2);
        assert_eq!(
            store
                .talkdown_audio_pcm(CLIP_UID)
                .await
                .unwrap()
                .unwrap()
                .len(),
            400
        );
        // The TTS item left the push: merge retracted it; the local item stays.
        assert!(store.get_talkdown_audio(TTS_UID).await.unwrap().is_none());
        assert!(store.get_talkdown_audio(LOCAL_UID).await.unwrap().is_some());

        // A body that does not match its sha256 fails, and leaves the hash.
        let (status, _) = talkdown_apply(
            &app,
            serde_json::json!([clip("/a.wav", sha256_hex(b"something else"))]),
            9,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(settled(&store, CLIP_UID).await, AudioStatus::Failed);
        let failed = store.get_talkdown_audio(CLIP_UID).await.unwrap().unwrap();
        assert!(!failed.error.unwrap().contains("SAS-SIGNATURE"));
        assert_eq!(
            crate::fleet_hash::compute(&store)
                .await
                .unwrap()
                .talkdown_audio,
            Some(crate::fleet_hash::sha256_canonical(&serde_json::json!([])))
        );

        // `[]` removes every managed item and only those.
        let (status, body) = talkdown_apply(&app, serde_json::json!([]), 10).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let left: Vec<String> = store
            .list_talkdown_audio()
            .await
            .unwrap()
            .into_iter()
            .map(|a| a.uid)
            .collect();
        assert_eq!(left, [LOCAL_UID]);

        // The library list marks what the fleet manages.
        let (status, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/talkdown/audio", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let list = speaker_json(&body);
        assert_eq!(list[0]["uid"], LOCAL_UID);
        assert_eq!(list[0]["fleet_managed"], false);
        assert_eq!(list[0]["status"], "ready");
        assert_eq!(list[0]["kind"], "clip");

        // No audit row holds the SAS URL.
        let rows = store
            .list_audit_for_resource("fleet", "talkdown_audio", 50)
            .await
            .unwrap();
        assert!(rows.len() >= 5, "{} fleet.apply rows", rows.len());
        for r in &rows {
            for text in [&r.before_json, &r.after_json].into_iter().flatten() {
                assert!(
                    !text.contains("SAS-SIGNATURE"),
                    "URL in the audit row {text}"
                );
            }
        }
    }

    /// A core unenrolled (and later enrolled into another org) drops the old
    /// org's library and accepts revision 1 again, not `{"stale": true}`.
    #[tokio::test]
    async fn unenrolment_resets_the_talkdown_library_revision_and_fleet_items() {
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = library_sessions(&store, &bus);
        let library = state.talkdown.library().unwrap().clone();
        let app = super::router(state);
        store_ready_clip(&store, LOCAL_UID, &[1, 2, 3]).await;
        let tts = serde_json::json!([{ "uid": TTS_UID, "name": "Leave", "kind": "tts",
            "text": "Please leave.", "voice": "es" }]);
        let (status, _) = talkdown_apply(&app, tts.clone(), 57).await;
        assert_eq!(status, StatusCode::OK);

        // An in-flight push holds the library lock: the reset waits for it,
        // or the push would write the old org's revision back after it.
        let push = library.lock().await;
        let mut unenrol = Box::pin(speaker_call(
            &app,
            Method::DELETE,
            "/api/v1/admin/cloud/enrollment",
            None,
        ));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), &mut unenrol)
                .await
                .is_err(),
            "the reset ran during a push"
        );
        assert!(store.get_talkdown_audio(TTS_UID).await.unwrap().is_some());
        drop(push);
        let (status, body) = unenrol.await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert!(store.get_talkdown_audio(TTS_UID).await.unwrap().is_none());
        assert!(store.get_talkdown_audio(LOCAL_UID).await.unwrap().is_some());

        let (status, body) = talkdown_apply(&app, tts, 1).await;
        assert_eq!(status, StatusCode::OK);
        assert_ne!(body, serde_json::json!({ "stale": true }));
        assert_eq!(store.talkdown_core().await.unwrap().library_revision, 1);
    }

    #[tokio::test]
    async fn fleet_apply_talkdown_audio_refuses_bad_items_and_lists_fleet_items() {
        let (mut state, store, _dir, _reg, bus) = build_test_state(None).await;
        state.talkdown = library_sessions(&store, &bus);
        let app = super::router(state);
        let tts = serde_json::json!({ "uid": TTS_UID, "name": "Leave", "kind": "tts",
            "text": "Please leave.", "voice": "es" });
        for bad in [
            serde_json::json!({ "not": "an array" }),
            serde_json::json!([tts, tts]),
            serde_json::json!([{ "uid": "x", "name": "n", "kind": "tts", "text": "t", "voice": "v" }]),
            serde_json::json!([{ "uid": CLIP_UID, "name": "n", "kind": "clip",
                "sha256": "00", "url": "https://h/x?sig=SAS-SIGNATURE" }]),
        ] {
            let (status, body) = talkdown_apply(&app, bad.clone(), 1).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
        }
        assert_eq!(store.count_talkdown_audio().await.unwrap(), 0);
        assert_eq!(store.talkdown_core().await.unwrap().library_revision, 0);

        let (status, _) = talkdown_apply(&app, serde_json::json!([tts]), 1).await;
        assert_eq!(status, StatusCode::OK);
        let (_, body) = speaker_call(&app, Method::GET, "/api/v1/admin/talkdown/audio", None).await;
        let list = speaker_json(&body);
        assert_eq!(list[0]["uid"], TTS_UID);
        assert_eq!(list[0]["fleet_managed"], true);
        assert_eq!(list[0]["kind"], "tts");
        assert_eq!(list[0]["has_previous"], false);
        assert!(list[0].get("pcm").is_none());
    }

    #[tokio::test]
    async fn talk_down_speaker_test_plays_the_chime_and_answers_after_the_hangup() {
        let (port, _rtp, uas) = fake_speaker().await;
        let (app, store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;

        let started = std::time::Instant::now();
        let (status, body) = speaker_call(
            &app,
            Method::POST,
            &format!("/api/v1/admin/speakers/{speaker}/test"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(speaker_json(&body), serde_json::json!({ "ok": true }));
        assert!(started.elapsed() >= std::time::Duration::from_secs(2));
        let seen = tokio::time::timeout(std::time::Duration::from_secs(1), uas)
            .await
            .expect("the BYE was sent before the answer")
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
        assert!(!talk_down_busy(&app).await);
        let rows = store
            .list_audit_for_resource("speaker", &speaker.to_string(), 50)
            .await
            .unwrap();
        assert!(rows.iter().any(|r| r.action == "speaker.test"
            && matches!(r.outcome, nexus_store::AuditOutcome::Success)));

        // A speaker that turns the call away.
        let (busy_port, busy_uas) = fake_uas("ACK", |req| {
            if req.starts_with("INVITE") {
                vec![reply(req, "486 Busy Here", "", "")]
            } else {
                vec![]
            }
        })
        .await;
        seed_onvif_camera(&store, 2, None).await;
        let other = assign_speaker(&app, 2, "127.0.0.1", busy_port).await;
        let (status, body) = speaker_call(
            &app,
            Method::POST,
            &format!("/api/v1/admin/speakers/{other}/test"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
        assert_eq!(error_code(&body), "speaker_unreachable");
        assert_eq!(speaker_json(&body)["message"], "speaker answered SIP 486");
        busy_uas.await.unwrap();
    }

    /// Plays the chime through the talk-down endpoint on a real speaker:
    /// `NEXUS_TALKDOWN_HW=192.168.1.66 cargo test -p nexus-engine talkdown_hw -- --ignored --nocapture`
    #[tokio::test]
    #[ignore = "needs a SIP speaker on the LAN: set NEXUS_TALKDOWN_HW=<ip>"]
    async fn talkdown_hw_endpoint_tone() {
        let host = std::env::var("NEXUS_TALKDOWN_HW").expect("set NEXUS_TALKDOWN_HW");
        let (app, _store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), &host, 5060).await;
        let started = std::time::Instant::now();
        let (status, body) = start_talk_down(&app, 1, serde_json::json!({ "mode": "tone" })).await;
        println!(
            "POST talk-down -> {status} {body} after {:?}",
            started.elapsed()
        );
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(talk_down_busy(&app).await, "busy while playing");
        wait_idle(&app, std::time::Duration::from_secs(10)).await;
        println!("speaker {speaker} free again after {:?}", started.elapsed());
    }

    #[cfg(not(feature = "gstreamer-webrtc"))]
    #[tokio::test]
    async fn talk_down_live_is_unsupported_without_webrtc() {
        // A speaker that never hears a request: any INVITE would land here.
        let speaker = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = speaker.local_addr().unwrap().port();
        let (app, _store, _dir, _) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;

        let live = serde_json::json!({ "mode": "live", "sdp_offer": "v=0\r\n", "ice_servers": [] });
        let (status, body) = start_talk_down(&app, 1, live).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(error_code(&body), "talk_down_unsupported");
        assert!(speaker_json(&body)["message"]
            .as_str()
            .unwrap()
            .contains("live audio"));
        let (_, body) =
            speaker_call(&app, Method::GET, "/api/v1/admin/cameras/1/talk-down", None).await;
        assert_eq!(speaker_json(&body)["modes"], serde_json::json!(["tone"]));
        let mut buf = [0u8; 2048];
        let heard = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            speaker.recv(&mut buf),
        )
        .await;
        assert!(heard.is_err(), "a refused live start placed a call");
    }

    /// Start a live session on camera 1, fed by an in-process Opus tone that
    /// stands in for the SFU; drop the returned sender to stop the audio.
    #[cfg(feature = "gstreamer-webrtc")]
    async fn start_live(
        app: &axum::Router,
    ) -> (nexus_pipeline::talkdown_rx::ToneSender, serde_json::Value) {
        let (sender, offer) = nexus_pipeline::talkdown_rx::ToneSender::offer()
            .await
            .unwrap();
        let live = serde_json::json!({ "mode": "live", "sdp_offer": offer, "ice_servers": [] });
        let (status, body) = start_talk_down(app, 1, live).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let started = speaker_json(&body);
        let answer = started["sdp_answer"].as_str().expect("an sdp_answer");
        sender.set_answer(answer).await.unwrap();
        (sender, started)
    }

    /// Wait for a PCMU frame with a sample louder than ±1000.
    #[cfg(feature = "gstreamer-webrtc")]
    async fn hear_audio(rtp: &tokio::net::UdpSocket) {
        let loud = crate::talkdown::g711::ulaw(1000) & 0x7f;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut buf = [0u8; 2048];
        loop {
            let n = tokio::time::timeout_at(deadline, rtp.recv(&mut buf))
                .await
                .expect("audible RTP within 5 s")
                .unwrap();
            assert_eq!(n, 12 + 160);
            assert_eq!(buf[1] & 0x7f, 0, "PCMU");
            if buf[12..n].iter().any(|&b| b & 0x7f < loud) {
                return;
            }
        }
    }

    #[cfg(feature = "gstreamer-webrtc")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn talk_down_live_forwards_the_microphone_until_stopped() {
        let (port, rtp, uas) = fake_speaker().await;
        let (app, store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;

        let (_sender, started) = start_live(&app).await;
        assert_eq!(started["mode"], "live");
        assert_eq!(started["speaker_id"], speaker);
        assert_eq!(started["camera_id"], 1);
        let answer = started["sdp_answer"].as_str().unwrap();
        assert!(answer.contains("a=recvonly"), "{answer}");
        hear_audio(&rtp).await;
        assert!(talk_down_busy(&app).await, "busy while live");

        let stop = "/api/v1/admin/cameras/1/talk-down/stop";
        let (status, body) = speaker_call(&app, Method::POST, stop, None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        let seen = tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .expect("BYE after the stop")
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
        wait_idle(&app, std::time::Duration::from_secs(1)).await;

        let rows = store
            .list_audit_for_resource("camera", "1", 50)
            .await
            .unwrap();
        let row = rows
            .iter()
            .find(|r| r.action == "talk_down.start")
            .expect("talk_down.start audited");
        let after = speaker_json(row.after_json.as_deref().unwrap());
        assert_eq!(after["mode"], "live");
        assert_eq!(after["session_id"], started["session_id"]);
        for r in &rows {
            for text in [&r.before_json, &r.after_json].into_iter().flatten() {
                assert!(
                    !text.contains("sdp_answer") && !text.contains("ice-pwd"),
                    "SDP in the audit row {text}"
                );
            }
        }
    }

    #[cfg(feature = "gstreamer-webrtc")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn talk_down_live_hangs_up_when_the_audio_stops() {
        let (port, rtp, uas) = fake_speaker().await;
        let (app, _store, _dir, _) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;

        let (sender, _) = start_live(&app).await;
        hear_audio(&rtp).await;
        drop(sender);
        let stopped = std::time::Instant::now();
        let seen = tokio::time::timeout(std::time::Duration::from_secs(10), uas)
            .await
            .expect("BYE after the idle limit")
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
        // The test build's idle limit is 2 s, then the 300 ms tail.
        assert!(
            stopped.elapsed() >= std::time::Duration::from_secs(2),
            "BYE {:?} after the audio stopped",
            stopped.elapsed()
        );
        wait_idle(&app, std::time::Duration::from_secs(1)).await;
    }

    #[cfg(feature = "gstreamer-webrtc")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn talk_down_live_offer_failures_hang_up_and_free_the_speaker() {
        let (port, _rtp, uas) = fake_speaker().await;
        let (app, _store, _dir, _) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;

        // No offer at all is the caller's mistake; no call is placed for it.
        let (status, body) = start_talk_down(&app, 1, serde_json::json!({ "mode": "live" })).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

        // Nor for an offer with no audio: it is refused before the speaker rings.
        let no_audio = serde_json::json!({ "mode": "live", "sdp_offer": "v=0\r\n" });
        let (status, body) = start_talk_down(&app, 1, no_audio).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
        assert_eq!(error_code(&body), "talk_down_negotiation_failed");

        // An audio offer the receiver cannot answer hangs up the answered call.
        // The fake speaker stops at its first BYE, so this being the call it
        // saw also shows the no-audio offer placed none.
        let no_ice = "v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\n";
        let no_ice = serde_json::json!({ "mode": "live", "sdp_offer": no_ice });
        let (status, body) = start_talk_down(&app, 1, no_ice).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
        assert_eq!(error_code(&body), "talk_down_negotiation_failed");
        let seen = tokio::time::timeout(std::time::Duration::from_secs(5), uas)
            .await
            .expect("the answered call is hung up")
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE"]);
        wait_idle(&app, std::time::Duration::from_secs(1)).await;
    }

    /// A start abandoned after the speaker answered hangs up with the
    /// retransmitting BYE, not one best-effort datagram: a speaker that loses
    /// the first BYE still hears the call end, and only then is it free.
    #[cfg(feature = "gstreamer-webrtc")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn talk_down_abandoned_after_the_answer_retransmits_its_bye() {
        let sip = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = sip.local_addr().unwrap().port();
        let uas = tokio::spawn(async move {
            let mut seen: Vec<String> = Vec::new();
            let mut buf = vec![0u8; 8192];
            while sip_methods(&seen).iter().filter(|m| **m == "BYE").count() < 2 {
                let (n, from) = sip.recv_from(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                let resp = if req.starts_with("INVITE") {
                    Some(reply(&req, "200 OK", SDP, &answer(9, "0")))
                } else if req.starts_with("BYE") && sip_methods(&seen).contains(&"BYE") {
                    Some(reply(&req, "200 OK", "", ""))
                } else {
                    None
                };
                if let Some(resp) = resp {
                    sip.send_to(resp.as_bytes(), from).await.unwrap();
                }
                seen.push(req);
            }
            seen
        });
        let (app, _store, _dir, _) =
            talkdown_app(TalkdownSessions::default(), "127.0.0.1", port).await;

        let no_ice = "v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\n";
        let no_ice = serde_json::json!({ "mode": "live", "sdp_offer": no_ice });
        let (status, body) = start_talk_down(&app, 1, no_ice).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
        let seen = tokio::time::timeout(std::time::Duration::from_secs(3), uas)
            .await
            .expect("the lost BYE was retransmitted")
            .unwrap();
        assert_eq!(sip_methods(&seen), ["INVITE", "ACK", "BYE", "BYE"]);
        assert_eq!(seen[2], seen[3], "a retransmission of the same BYE");
        wait_idle(&app, std::time::Duration::from_secs(1)).await;
    }

    /// Feeds a 3 s tone through the live path to a real speaker:
    /// `NEXUS_TALKDOWN_HW=192.168.1.66 cargo test -p nexus-engine --features gstreamer-webrtc talkdown_hw_live -- --ignored --nocapture`
    #[cfg(feature = "gstreamer-webrtc")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "needs a SIP speaker on the LAN: set NEXUS_TALKDOWN_HW=<ip>"]
    async fn talkdown_hw_live() {
        let host = std::env::var("NEXUS_TALKDOWN_HW").expect("set NEXUS_TALKDOWN_HW");
        let (app, _store, _dir, speaker) =
            talkdown_app(TalkdownSessions::default(), &host, 5060).await;
        let started = std::time::Instant::now();
        let (sender, body) = start_live(&app).await;
        println!(
            "POST live talk-down -> 200 session {} after {:?}",
            body["session_id"],
            started.elapsed()
        );
        assert!(talk_down_busy(&app).await, "busy while live");
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        // A session that already ended here failed its RTP sends.
        assert!(talk_down_busy(&app).await, "the call ended mid-tone");
        drop(sender);
        let stopped = std::time::Instant::now();
        println!("tone stopped after {:?}", started.elapsed());
        wait_idle(&app, std::time::Duration::from_secs(10)).await;
        println!("speaker {speaker} free again after {:?}", started.elapsed());
        assert!(
            stopped.elapsed() >= std::time::Duration::from_secs(2),
            "hung up on the idle limit"
        );
    }

    async fn get_storage_json(app: axum::Router) -> serde_json::Value {
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/storage")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 256 * 1024).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn storage_responses_report_database_space_without_losing_hot_fields() {
        let (state, _store, _dir, _reg, _bus) = build_test_state(None).await;
        let app = super::router(state);
        let combined = get_storage_json(app.clone()).await;
        assert!(combined["hot"]["database"].is_object(), "{combined}");
        assert!(combined["hot"]["database"]["logical_bytes"]
            .as_u64()
            .is_some());
        assert_eq!(
            combined["hot"]["database"]["same_filesystem_as_clips"],
            true
        );
        assert!(combined["hot"]["clips_dir"].is_string());
        assert!(combined["usb"].is_object());

        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/storage/local")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), 256 * 1024).await.unwrap();
        let local: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(local["database"].is_object(), "{local}");
        assert!(local["fs_free_bytes"].as_u64().is_some());
    }

    /// SPEC-090 — the storage-status read carries the versioned
    /// `recording_delivery` snapshot, and a failed read leaves it `null`
    /// instead of zero-filling it; the rest of the response is unchanged.
    #[tokio::test]
    async fn storage_response_carries_recording_delivery_snapshot_or_null() {
        let (state, store, _dir, _reg, _bus) = build_test_state(None).await;
        let app = super::router(state);

        let body = get_storage_json(app.clone()).await;
        let rd = &body["recording_delivery"];
        assert_eq!(rd["schema_version"], 1, "{body}");
        assert!(rd["sampled_at"].is_string(), "{body}");
        assert_eq!(rd["ordinary"]["ready"]["count"], 0, "{body}");
        assert!(rd["ordinary"]["ready"]["oldest_capture_at"].is_null());
        assert!(rd["ordinary"]["quarantined"].is_object());
        assert!(rd["alert"]["quarantined"].is_null(), "unsupported is null");
        assert_eq!(rd["windows"][0]["window_seconds"], 3600);
        assert_eq!(rd["windows"][1]["window_seconds"], 86400);
        assert!(rd["since_window_end"]["ordinary"].is_object(), "{body}");
        assert!(
            rd["ordinary"]["in_flight"].is_null(),
            "no uploader runs here: cannot tell"
        );
        store.track_transfers(nexus_store::RecordingSource::Ordinary);
        let body = get_storage_json(app.clone()).await;
        let flight = &body["recording_delivery"]["ordinary"]["in_flight"];
        assert_eq!(flight["count"], 0, "{body}");
        assert!(body["recording_delivery"]["alert"]["in_flight"].is_null());
        assert!(body["hot"].is_object() && body["usb"].is_object());

        sqlx::query("DROP TABLE recording_delivery_baseline")
            .execute(store.pool())
            .await
            .unwrap();
        let body = get_storage_json(app).await;
        assert!(body["recording_delivery"].is_null(), "{body}");
        assert!(body["hot"].is_object(), "the rest still answers: {body}");
    }

    // SPEC-204 — the upload selection through the local cold-storage API.

    const COLD_SECRET: &[u8] = b"cold-upload-selection-secret";

    /// A router with the tunnel-installed cloud backend row and a LAN one,
    /// neither in the runtime registry: the tunnel is down.
    async fn cold_selection_app() -> (axum::Router, Arc<Store>, tempfile::TempDir) {
        let (app, store, dir) = build_test_router(Some(COLD_SECRET)).await;
        store
            .upsert_storage_backend("cloud", "azure_blob", r#"{"gateway_url":"https://gw"}"#)
            .await
            .unwrap();
        store
            .upsert_storage_backend("vault", "lan", r#"{"root":"/tmp/vault"}"#)
            .await
            .unwrap();
        (app, store, dir)
    }

    async fn cold_call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<serde_json::Value>,
    ) -> (StatusCode, serde_json::Value) {
        let token = sign_role_jwt(COLD_SECRET, "admin");
        let mut req = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(loopback_peer()));
        let res = app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = to_bytes(res.into_body(), 256 * 1024).await.unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        )
    }

    async fn put_cold(app: &axum::Router, body: serde_json::Value) -> StatusCode {
        cold_call(app, Method::PUT, "/api/v1/admin/storage/cold", Some(body))
            .await
            .0
    }

    async fn metered(app: &axum::Router) {
        let body = serde_json::json!({
            "handle": "cloud", "throttle_bps": 0, "upload_selection": "rule_matches"
        });
        assert_eq!(put_cold(app, body).await, StatusCode::OK);
    }

    // SPEC-249 — the tunnel owns the `cloud` row, as the engine owns `local`.

    async fn backend_kind(store: &Store, handle: &str) -> Option<String> {
        store
            .list_storage_backends()
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.handle == handle)
            .map(|r| r.kind)
    }

    #[tokio::test]
    async fn put_backend_refuses_the_reserved_cloud_handle() {
        let (app, store, dir) = cold_selection_app().await;
        let (status, body) = cold_call(
            &app,
            Method::PUT,
            "/api/v1/admin/storage/backends/cloud",
            Some(serde_json::json!({ "kind": "lan", "config": { "root": dir.path() } })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body["error"].as_str().unwrap().contains("reserved"),
            "{body}"
        );
        assert_eq!(
            backend_kind(&store, "cloud").await.as_deref(),
            Some("azure_blob")
        );
    }

    #[tokio::test]
    async fn delete_backend_refuses_the_reserved_cloud_handle() {
        let (app, store, _dir) = cold_selection_app().await;
        let (status, body) = cold_call(
            &app,
            Method::DELETE,
            "/api/v1/admin/storage/backends/cloud",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body["error"].as_str().unwrap().contains("reserved"),
            "{body}"
        );
        assert_eq!(
            backend_kind(&store, "cloud").await.as_deref(),
            Some("azure_blob")
        );
    }

    #[tokio::test]
    async fn put_backend_refuses_the_reserved_local_handle() {
        let (app, store, dir) = cold_selection_app().await;
        let before = backend_kind(&store, "local").await;
        let (status, body) = cold_call(
            &app,
            Method::PUT,
            "/api/v1/admin/storage/backends/local",
            Some(serde_json::json!({ "kind": "lan", "config": { "root": dir.path() } })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(backend_kind(&store, "local").await, before);
    }

    #[tokio::test]
    async fn put_cold_stores_rule_matches_for_the_cloud_backend() {
        let (app, store, _dir) = cold_selection_app().await;
        metered(&app).await;

        let (status, body) = cold_call(&app, Method::GET, "/api/v1/storage", None).await;
        assert_eq!(status, StatusCode::OK);
        let cold = &body["cold"];
        assert_eq!(cold["upload_selection"], "rule_matches", "{body}");
        assert!(cold["upload_all_since"].is_null(), "{body}");
        assert_eq!(cold["held_count"], 0, "{body}");
        assert_eq!(cold["held_bytes"], 0, "{body}");
        assert_eq!(
            store.read_cold_replica().await.unwrap().upload_selection,
            nexus_store::UploadSelection::RuleMatches
        );
    }

    #[tokio::test]
    async fn put_cold_rejects_rule_matches_for_a_lan_backend() {
        let (app, store, _dir) = cold_selection_app().await;
        let before = store.read_cold_replica().await.unwrap();

        for body in [
            serde_json::json!({ "handle": "vault", "upload_selection": "rule_matches" }),
            serde_json::json!({ "handle": null, "upload_selection": "rule_matches" }),
            serde_json::json!({ "handle": "cloud", "upload_selection": "sometimes" }),
        ] {
            assert_eq!(
                put_cold(&app, body.clone()).await,
                StatusCode::BAD_REQUEST,
                "{body}"
            );
        }

        let after = store.read_cold_replica().await.unwrap();
        assert_eq!(
            after.backend_handle, before.backend_handle,
            "nothing changed"
        );
        assert_eq!(after.upload_selection, nexus_store::UploadSelection::All);
        assert_eq!(after.updated_at, before.updated_at, "nothing written");
    }

    #[tokio::test]
    async fn put_cold_with_a_null_handle_stores_all() {
        let (app, store, _dir) = cold_selection_app().await;
        metered(&app).await;

        let body = serde_json::json!({ "handle": null });
        assert_eq!(put_cold(&app, body).await, StatusCode::OK);
        let row = store.read_cold_replica().await.unwrap();
        assert_eq!(row.upload_selection, nexus_store::UploadSelection::All);
        let floor = row
            .upload_all_since
            .expect("rule_matches -> all stamps the floor");

        let body = serde_json::json!({ "handle": "vault" });
        assert_eq!(put_cold(&app, body).await, StatusCode::OK);
        let row = store.read_cold_replica().await.unwrap();
        assert_eq!(row.backend_handle.as_deref(), Some("vault"));
        assert_eq!(row.upload_selection, nexus_store::UploadSelection::All);
        assert_eq!(
            row.upload_all_since,
            Some(floor),
            "all -> all leaves the stamp"
        );
    }

    /// SPEC-249 — a clip from before the enrollment floor never uploads, so
    /// the storage view does not count it as held.
    #[tokio::test]
    async fn the_storage_view_counts_held_clips_from_the_enrollment_floor() {
        let (app, store, _dir) = cold_selection_app().await;
        metered(&app).await;
        store
            .upsert_camera(&fleet_test_camera(1, "front"))
            .await
            .unwrap();
        let at =
            |h| chrono::TimeZone::with_ymd_and_hms(&chrono::Utc, 2026, 12, 1, h, 0, 0).unwrap();
        for h in [9, 10] {
            let id = store
                .open_clip(&nexus_store::NewClip {
                    camera_id: 1,
                    started_at: at(h),
                    hot_path: format!("cam1/{h}.mp4"),
                    codec: "h264".into(),
                    container: "mp4".into(),
                    hot_handle: "local".into(),
                    frame_width: 960,
                    frame_height: 540,
                })
                .await
                .unwrap();
            let close = nexus_store::ClipClose {
                ended_at: at(h) + chrono::Duration::minutes(1),
                duration_ms: 60_000,
                size_bytes: 1_000,
                hot_path: None,
                sha256: Some("a".repeat(64)),
            };
            store.close_clip(id, &close).await.unwrap();
        }
        // The store stamps `enrolled_at` itself; a keep-history cutoff sets an
        // earlier floor, between the two held clips.
        store
            .set_cloud_enrollment(&nexus_store::cloud::CloudEnrollment {
                core_id: "11111111-2222-3333-4444-555555555555".into(),
                gateway_url: "wss://gateway.test/v1/tunnel".into(),
                cert_pem: "cert".into(),
                private_key_pem: "key".into(),
                ca_chain_pem: "ca".into(),
                entitlement_jwt: "eyJ.fake.jwt".into(),
                signing_key_pem: None,
                signing_kid: None,
                enrolled_at: chrono::Utc::now(),
                attach_replay_after: Some(at(9) + chrono::Duration::minutes(30)),
                server_cert_pem: None,
                server_private_key_pem: None,
                ssh_ca_public_key: None,
            })
            .await
            .unwrap();

        let (status, body) = cold_call(&app, Method::GET, "/api/v1/storage", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["cold"]["held_count"], 1, "{body}");
    }

    #[tokio::test]
    async fn put_cold_without_upload_selection_keeps_it() {
        let (app, store, _dir) = cold_selection_app().await;
        metered(&app).await;

        let body = serde_json::json!({ "handle": "cloud", "throttle_bps": 4096 });
        assert_eq!(put_cold(&app, body).await, StatusCode::OK);
        let row = store.read_cold_replica().await.unwrap();
        assert_eq!(row.throttle_bps, 4096);
        assert_eq!(
            row.upload_selection,
            nexus_store::UploadSelection::RuleMatches
        );
    }

    #[tokio::test]
    async fn put_cold_audits_the_selection_change() {
        let (app, store, _dir) = cold_selection_app().await;
        metered(&app).await;

        let rows = store
            .list_audit_for_resource("admin/storage/cold", "singleton", 1)
            .await
            .unwrap();
        let json = |s: &Option<String>| -> serde_json::Value {
            serde_json::from_str(s.as_deref().expect("audit json")).unwrap()
        };
        assert_eq!(json(&rows[0].before_json)["upload_selection"], "all");
        assert_eq!(
            json(&rows[0].after_json)["upload_selection"],
            "rule_matches"
        );
    }

    const INFERENCE: &str = "/api/v1/admin/server/inference";

    /// SPEC-288 — a core whose pack holds the small detector at 512x288 only.
    async fn size_app() -> (
        axum::Router,
        Arc<Store>,
        (tempfile::TempDir, tempfile::TempDir),
    ) {
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_512x288.onnx"), b"").unwrap();
        let model = nexus_config::ModelConfig {
            pack_path: Some(pack.path().to_path_buf()),
            ..yolo_core(512)
        };
        let (app, store, dir, _reg, _bus) = build_test_router_with_model(None, model).await;
        (app, store, (dir, pack))
    }

    async fn saved_model(store: &Store) -> Option<serde_json::Value> {
        store
            .read_runtime_setting("inference_model_json")
            .await
            .unwrap()
            .flatten()
            .map(|raw| serde_json::from_str(&raw).unwrap())
    }

    /// SPEC-288 — the core-wide size is read and saved, a size alone is
    /// pending until restart, a request without one keeps it, and the audit
    /// entry names it.
    #[tokio::test]
    async fn core_wide_detector_size_is_read_saved_and_kept() {
        let (app, store, _dirs) = size_app().await;
        let (status, body) = cold_call(&app, Method::GET, INFERENCE, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["current"]["size"], "n", "{body}");
        assert!(body["pending"].is_null(), "{body}");

        let small = serde_json::json!({ "size": "s" });
        let (status, body) = cold_call(&app, Method::PUT, INFERENCE, Some(small)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["pending"]["size"], "s");

        let other = serde_json::json!({ "kind": "yolo", "score_threshold": 0.5 });
        let (status, body) = cold_call(&app, Method::PUT, INFERENCE, Some(other)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(saved_model(&store).await.unwrap()["size"], "s");

        let (_, body) = cold_call(&app, Method::GET, INFERENCE, None).await;
        assert_eq!(body["current"]["size"], "n");
        assert_eq!(body["pending"]["size"], "s");

        let rows = store
            .list_audit_for_resource("admin/server/inference", "singleton", 2)
            .await
            .unwrap();
        let first = rows.iter().min_by_key(|r| r.id).unwrap();
        let json = |s: &Option<String>| -> serde_json::Value {
            serde_json::from_str(s.as_deref().expect("audit json")).unwrap()
        };
        assert_eq!(json(&first.before_json)["size"], "n");
        assert_eq!(json(&first.after_json)["size"], "s");
    }

    /// SPEC-288 — a size that differs from the running one is pending even
    /// when every other field matches.
    #[tokio::test]
    async fn core_wide_detector_size_alone_is_pending() {
        let (app, _store, _dirs) = size_app().await;
        let small = serde_json::json!({ "size": "s" });
        cold_call(&app, Method::PUT, INFERENCE, Some(small)).await;
        let (_, body) = cold_call(&app, Method::GET, INFERENCE, None).await;
        assert_eq!(body["pending"]["size"], "s", "{body}");

        let nano = serde_json::json!({ "size": "n" });
        cold_call(&app, Method::PUT, INFERENCE, Some(nano)).await;
        let (_, body) = cold_call(&app, Method::GET, INFERENCE, None).await;
        assert!(body["pending"].is_null(), "{body}");
    }

    /// SPEC-288 — a size this core cannot run is refused with the camera
    /// override's reason, and nothing is saved.
    #[tokio::test]
    async fn core_wide_detector_size_it_cannot_run_is_refused() {
        let (app, store, _dirs) = size_app().await;
        let no_file = serde_json::json!({
            "size": "s", "preset": "1024x576", "input_width": 1024, "input_height": 576,
        });
        let (status, body) = cold_call(&app, Method::PUT, INFERENCE, Some(no_file)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.to_string().contains("yolo26s_1024x576.onnx"), "{body}");

        let wrong_kind = serde_json::json!({ "size": "s", "kind": "yolo_world" });
        let (status, body) = cold_call(&app, Method::PUT, INFERENCE, Some(wrong_kind)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(saved_model(&store).await.is_none());
    }

    /// SPEC-288 — a core that booted small without its file runs nano, and
    /// says so: `current` is what runs, not what was asked for.
    #[tokio::test]
    async fn core_wide_detector_size_reports_the_one_running() {
        let pack = tempfile::tempdir().unwrap();
        let model = nexus_config::ModelConfig {
            pack_path: Some(pack.path().to_path_buf()),
            size: nexus_config::DetectorSize::S,
            ..yolo_core(512)
        };
        let (app, _store, _dir, _reg, _bus) = build_test_router_with_model(None, model).await;
        let (_, body) = cold_call(&app, Method::GET, INFERENCE, None).await;
        assert_eq!(body["current"]["size"], "n", "{body}");

        let other = serde_json::json!({ "score_threshold": 0.5 });
        let (status, body) = cold_call(&app, Method::PUT, INFERENCE, Some(other)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    /// SPEC-290 — a Hailo core says which size a camera must have; elsewhere a
    /// camera may choose, and the field is absent.
    #[tokio::test]
    async fn the_settings_reply_names_the_size_a_hailo_core_needs() {
        let pack = tempfile::tempdir().unwrap();
        std::fs::write(pack.path().join("yolo26s_512x288_hailo.hef"), b"").unwrap();
        let small = nexus_config::ModelConfig {
            pack_path: Some(pack.path().to_path_buf()),
            size: nexus_config::DetectorSize::S,
            ..yolo_core(512)
        };
        for (ep, want) in [
            ("hailo", serde_json::json!("s")),
            ("cpu", serde_json::Value::Null),
        ] {
            let (mut state, _store, _dir, _reg, _bus) = build_test_state(None).await;
            let inference = nexus_config::InferenceConfig {
                backend: nexus_config::InferenceBackendKind::InProcess,
                ep_priority: vec![ep.into()],
                model: small.clone(),
                ..Default::default()
            };
            state.inference_router =
                Arc::new(nexus_inference::InferenceRouter::build(&inference, &[]).expect("router"));
            let app = super::router(state);
            let (status, body) =
                cold_call(&app, Method::GET, "/api/v1/admin/server/all", None).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["inference"]["camera_size"], want, "{ep}: {body}");
        }
    }

    /// SPEC-288 — boot takes the saved model as it is, so a small size saved
    /// without a model pack could never start.
    #[tokio::test]
    async fn core_wide_detector_size_needs_the_saved_model_pack() {
        let (app, store, _dirs) = size_app().await;
        let no_pack = serde_json::json!({ "size": "s", "pack_path": "" });
        let (status, body) = cold_call(&app, Method::PUT, INFERENCE, Some(no_pack)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(saved_model(&store).await.is_none());
    }

    /// SPEC-288 — leaving `yolo` drops a stored small size, so the save is
    /// not refused.
    #[tokio::test]
    async fn changing_the_core_wide_kind_clears_the_detector_size() {
        let (app, store, _dirs) = size_app().await;
        let small = serde_json::json!({ "size": "s" });
        cold_call(&app, Method::PUT, INFERENCE, Some(small)).await;

        let world = serde_json::json!({ "kind": "yolo_world" });
        let (status, body) = cold_call(&app, Method::PUT, INFERENCE, Some(world)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["pending"]["size"], "n");
        // `n` is left out of the stored model.
        assert!(saved_model(&store).await.unwrap().get("size").is_none());
    }
}
