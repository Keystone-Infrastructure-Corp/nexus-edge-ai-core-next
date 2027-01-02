//! M-Cloud Phase 1 — UI-driven cloud enrollment.
//!
//! Two endpoints live here, both gated by [`admin_auth_layer`] AND the
//! per-handler [`AdminContext`] extractor (defense in depth: gate
//! authenticates, extractor authorises):
//!
//! 1. **Status probe** — `GET /v1/admin/cloud/enrollment`. Returns a
//!    redacted view of the local `cloud_enrollment` row so the UI can
//!    decide whether to show "Connect to cloud" (unenrolled) or
//!    "Connected to <gateway> as <core_id>" (enrolled). MUST NOT
//!    return the mTLS private key or the entitlement JWT — those stay
//!    in SQLite and never cross the admin HTTP surface.
//!
//! 2. **Enroll** — `POST /v1/admin/cloud/enroll`. Wraps the same
//!    [`crate::cloud_enroll::perform_enrollment`] helper the
//!    `nexus-engine enroll` CLI uses, so the two paths can never drift.
//!    Phase 1.16: after the row is persisted the handler fires
//!    [`ApiState::cloud_enrollment_changed`] so the tunnel supervisor
//!    parked in its pre-connection wait state hot-activates the WSS
//!    tunnel within seconds — no engine restart required for the
//!    first-time enrollment case. Re-enrolling an already-connected
//!    engine still requires a restart to swap the live cert material
//!    (the tunnel client, trace uploader, and RPC dispatcher are
//!    built once from the artefact and reused for the rest of the
//!    process lifetime).
//!
//! ## DELETE — cloud-initiated detach
//!
//! `DELETE /v1/admin/cloud/enrollment` clears the persisted
//! enrollment row. The cloud console's "Delete core" flow calls this
//! over the existing rpc_call passthrough so the edge stops trying
//! to reconnect after the cloud-side `cores` row is gone. The local
//! engine continues to operate offline (fail-open per
//! REPO_BOUNDARY R6); the operator can re-enroll against a fresh
//! code at any time.
//!
//! Restart-required for an already-connected tunnel: the in-process
//! TunnelClient was built once at boot from the cert/key material
//! and will keep its current WSS session up until the engine
//! restarts. The handler logs a WARN to surface this. The cloud-
//! side revoke (recorded in `revoked_certs` by the api-gateway in
//! the same transaction as the `cores` DELETE) means the gateway
//! will reject any new TLS handshake from this leaf once the
//! current session drops.
//!
//! ## Audit trail
//!
//! `cloud.enroll.put` (POST) and `cloud.enroll.delete` (DELETE)
//! audit rows are written in the same flow as the underlying row
//! mutation. `before`/`after` capture `core_id` + `gateway_url`
//! only — never any PEM, never the entitlement JWT.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::api::{ApiError, ApiState};
use crate::auth::require_role::AdminContext;
use crate::cloud_enroll::{perform_enrollment, remove_plate_data};

/// Redacted view of the local `cloud_enrollment` row. Used by both the
/// status probe and the post-enroll response so the UI can keep a
/// single discriminated-union type.
#[derive(Debug, Clone, Serialize)]
pub struct CloudEnrollmentStatus {
    /// `true` iff a row exists in `cloud_enrollment`.
    pub enrolled: bool,
    /// Cloud-assigned `cores.id`. `None` when `enrolled == false`.
    pub core_id: Option<String>,
    /// `wss://` URL the engine will dial on its next boot. `None` when
    /// `enrolled == false`.
    pub gateway_url: Option<String>,
    /// UTC timestamp of the most recent successful enrollment
    /// round-trip. `None` when `enrolled == false`.
    pub enrolled_at: Option<DateTime<Utc>>,
}

impl CloudEnrollmentStatus {
    fn unenrolled() -> Self {
        Self {
            enrolled: false,
            core_id: None,
            gateway_url: None,
            enrolled_at: None,
        }
    }
}

/// `POST /v1/admin/cloud/enroll` request body.
#[derive(Debug, Deserialize)]
pub struct PostCloudEnrollReq {
    /// Short single-use enrollment code minted from the cloud console
    /// ("Add Core" flow). E.g. `XJ4K-PMQ7-9NAB`. Required.
    pub code: String,
    /// Cloud-console base URL. Must include scheme. E.g.
    /// `https://cloud.example`. Required.
    pub cloud_host: String,
    /// Human-friendly label baked into the CSR's CommonName. Defaults
    /// to the local hostname when omitted.
    #[serde(default)]
    pub label: Option<String>,
    /// Phase 2 · Step 2.9 — when `true`, the local motion-clip
    /// backlog from the past `history_days` will be replayed into
    /// the cloud after the next `serve` boot picks up the new
    /// enrollment. Defaults to `false` so most operators don't end
    /// up with pre-cloud noise in their fresh console.
    #[serde(default)]
    pub keep_history: bool,
    /// Phase 2 · Step 2.9 — how many days of local history to replay
    /// when `keep_history == true`. Capped at 365 server-side.
    #[serde(default = "default_history_days")]
    pub history_days: u32,
}

fn default_history_days() -> u32 {
    30
}

/// `GET /v1/admin/cloud/enrollment` — surfaced verbatim by the
/// `AdminServerPage` "Cloud connection" card and the setup wizard's
/// Cloud step so the UI can render the enrolled / unenrolled state.
///
/// Returns the redacted status view. Never includes the mTLS private
/// key or the entitlement JWT.
pub async fn get_cloud_enrollment(
    State(s): State<ApiState>,
    _admin: AdminContext,
) -> Result<Json<CloudEnrollmentStatus>, ApiError> {
    let row = s
        .store
        .get_cloud_enrollment()
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(match row {
        Some(e) => CloudEnrollmentStatus {
            enrolled: true,
            core_id: Some(e.core_id),
            gateway_url: Some(e.gateway_url),
            enrolled_at: Some(e.enrolled_at),
        },
        None => CloudEnrollmentStatus::unenrolled(),
    }))
}

/// Operator-facing failure for a failed enrollment.
///
/// The cloud's status and error envelope sit in the error's source chain,
/// beneath the fixed `POST /v1/enroll failed` context this path adds, so only
/// the chain-walking form carries a reason a human can act on (BUG-145).
/// Builds the whole `ApiError` rather than just the string so the call site
/// has nothing left to format, and the log and the response body cannot drift.
///
/// The body is verbatim from the cloud and unbounded, so it is capped before
/// it reaches journald or the admin response.
fn enrollment_failure(e: &anyhow::Error) -> ApiError {
    const MAX_DETAIL: usize = 2048;
    let mut detail = format!("{e:#}");
    if detail.chars().count() > MAX_DETAIL {
        detail = detail.chars().take(MAX_DETAIL).collect();
        detail.push_str("… (truncated)");
    }
    tracing::warn!(error = %detail, "cloud enrollment failed");
    ApiError(
        StatusCode::BAD_GATEWAY,
        format!("enrollment failed: {detail}"),
    )
}

/// `POST /v1/admin/cloud/enroll` — runs the same enrollment flow as
/// the `nexus-engine enroll` CLI subcommand and persists the result
/// into the local `cloud_enrollment` row.
///
/// Restart-required: the WSS tunnel is spawned exactly once at boot
/// from the persisted row. The UI surfaces this as a "Restart engine
/// to connect" affordance — same pattern as
/// `/v1/admin/server/inference`.
pub async fn post_cloud_enroll(
    State(s): State<ApiState>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    admin: AdminContext,
    Json(req): Json<PostCloudEnrollReq>,
) -> Result<Json<CloudEnrollmentStatus>, ApiError> {
    // ---- input validation (cheap, run before we touch the network) ----
    let code = req.code.trim();
    if code.is_empty() {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "code must be a non-empty string".into(),
        ));
    }
    let cloud_host = req.cloud_host.trim();
    if cloud_host.is_empty() {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "cloud_host must be a non-empty URL (e.g. https://cloud.example)".into(),
        ));
    }
    // Reject obvious typos before issuing a network call. The
    // enrollment-svc strictly requires HTTPS in prod; allow plain HTTP
    // only for `127.0.0.1` / `localhost` so a dev box pointing at a
    // local mock cloud still works.
    if !(cloud_host.starts_with("https://")
        || cloud_host.starts_with("http://127.0.0.1")
        || cloud_host.starts_with("http://localhost"))
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "cloud_host must start with https:// (or http://127.0.0.1 / http://localhost \
             for local development)"
                .into(),
        ));
    }
    if req.history_days > 365 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!(
                "history_days must be in 1..=365 (got {}); server-side cap mirrors \
                 the CLI's --history-days clamp",
                req.history_days
            ),
        ));
    }

    // ---- before-snapshot for audit (only the non-sensitive fields) ----
    let before_row = s
        .store
        .get_cloud_enrollment()
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let before_audit = before_row.as_ref().map(|e| {
        serde_json::json!({
            "core_id": e.core_id,
            "gateway_url": e.gateway_url,
            "enrolled_at": e.enrolled_at.to_rfc3339(),
        })
    });

    // ---- perform the round-trip ----
    let persisted = perform_enrollment(
        &s.store,
        code,
        cloud_host,
        req.label.as_deref(),
        req.keep_history,
        req.history_days,
        s.talkdown.library(),
        &s.plate_keys,
        &s.plate_lists,
    )
    .await
    .map_err(|e| enrollment_failure(&e))?;

    // ---- audit (fire-and-forget by design — the enrollment is
    //      already persisted, and `audit_admin_action` swallows write
    //      failures internally with a `warn!` so the operator still
    //      sees a 200 OK) ----
    let after_audit = serde_json::json!({
        "core_id": persisted.core_id,
        "gateway_url": persisted.gateway_url,
        "enrolled_at": persisted.enrolled_at.to_rfc3339(),
    });
    let before_audit_str = before_audit.as_ref().map(ToString::to_string);
    let after_audit_str = after_audit.to_string();
    crate::auth::admin_audit::audit_admin_action(
        &s.store,
        Some(&admin.0),
        &headers,
        peer.ip(),
        "cloud.enroll.put",
        "admin/cloud/enrollment",
        Some("singleton"),
        nexus_store::audit::AuditOutcome::Success,
        before_audit_str.as_deref(),
        Some(&after_audit_str),
    )
    .await;

    // Phase 1.16 — wake the tunnel supervisor. If it's currently
    // parked in the pre-connection wait state (no prior
    // enrollment), it will re-probe `cloud_enrollment` and dial the
    // gateway within seconds. If it's already connected to a prior
    // enrollment, the notification is a no-op — re-enrollment of a
    // running engine still requires a restart to swap the live
    // cert/key material baked into the in-process TunnelClient.
    s.cloud_enrollment_changed.notify_one();

    tracing::info!(
        core_id = %persisted.core_id,
        gateway_url = %persisted.gateway_url,
        "admin enrolled this core with the cloud; tunnel supervisor notified, WSS tunnel will activate within seconds",
    );

    Ok(Json(CloudEnrollmentStatus {
        enrolled: true,
        core_id: Some(persisted.core_id),
        gateway_url: Some(persisted.gateway_url),
        enrolled_at: Some(persisted.enrolled_at),
    }))
}

/// `DELETE /v1/admin/cloud/enrollment` — clear the persisted cloud
/// enrollment so the next `serve` boot skips the WSS tunnel. The
/// cloud console reaches this endpoint via the existing `rpc_call`
/// passthrough when the operator deletes the core from the
/// per-core detail page.
///
/// Idempotent: returns 204 whether or not a row was present. An
/// already-connected tunnel is NOT torn down here (the in-process
/// `TunnelClient` keeps its WSS session up until engine restart);
/// the cloud-side cert revoke recorded in `revoked_certs` ensures
/// no new handshake will succeed for this leaf once the current
/// session drops.
pub async fn delete_cloud_enrollment(
    State(s): State<ApiState>,
    headers: HeaderMap,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    admin: AdminContext,
) -> Result<StatusCode, ApiError> {
    let changing = s.plate_keys.changing.lock().await;
    // Capture the non-sensitive snapshot for the audit row before we
    // clear, so the deleted row survives the operation in the audit
    // trail.
    let before_row = s
        .store
        .get_cloud_enrollment()
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let before_audit = before_row.as_ref().map(|e| {
        serde_json::json!({
            "core_id": e.core_id,
            "gateway_url": e.gateway_url,
            "enrolled_at": e.enrolled_at.to_rfc3339(),
        })
    });

    // Before the row goes: a failure then leaves the box enrolled, and the
    // delete can be sent again.
    let took_keys = s.plate_keys.takes_keys();
    let cleared = async {
        remove_plate_data(&s.store, &s.plate_keys, &s.plate_lists).await?;
        s.store.clear_cloud_enrollment().await?;
        anyhow::Ok(())
    }
    .await;
    if let Err(e) = cleared {
        // Still enrolled: the cloud may send the key and the lists again. Not
        // so a box that had already left its org.
        if took_keys {
            s.plate_keys.resume_enrolment();
            s.plate_lists.resume_enrolment();
        }
        return Err(ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("{e:#}"),
        ));
    }
    drop(changing);
    // The org's talk-down library leaves with it; the next org starts at revision 0.
    // Under the library lock, so an in-flight fleet push cannot write it back.
    let sync = match s.talkdown.library() {
        Some(lib) => Some(lib.lock().await),
        None => None,
    };
    s.store
        .reset_talkdown_fleet_library()
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    drop(sync);

    // Audit (best-effort by design — clearing already succeeded).
    let before_audit_str = before_audit.as_ref().map(ToString::to_string);
    crate::auth::admin_audit::audit_admin_action(
        &s.store,
        Some(&admin.0),
        &headers,
        peer.ip(),
        "cloud.enroll.delete",
        "admin/cloud/enrollment",
        Some("singleton"),
        nexus_store::audit::AuditOutcome::Success,
        before_audit_str.as_deref(),
        None,
    )
    .await;

    // Notify the tunnel supervisor — useful if it's parked in the
    // pre-connection wait state (it will re-probe and remain
    // parked). For an already-connected supervisor this is a no-op;
    // the WSS session is held by the in-process TunnelClient and
    // only drops on engine restart.
    s.cloud_enrollment_changed.notify_one();

    if before_row.is_some() {
        tracing::warn!(
            "cloud enrollment cleared by admin; an active WSS tunnel (if any) \
             will keep running until the next engine restart, after which the \
             engine will operate offline and no longer attempt to reconnect",
        );
    } else {
        tracing::info!("cloud enrollment delete requested but no row was present");
    }

    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{ApiError, StatusCode};
    use anyhow::Context as _;
    use axum::body::Body;
    use axum::http::Request;
    use nexus_cloud_client::EnrollmentError;
    use tower::ServiceExt as _;

    /// SPEC-253: sends `request` to an engine that holds a plate key and a
    /// spooled sighting. The key the plate worker and the tunnel share, the
    /// key file and the spool must all be gone after it, and the plate lists
    /// and the suppressed alerts (SPEC-255) with them.
    async fn removes_the_plate_key_and_the_spool(request: Request<Body>, expected: StatusCode) {
        use crate::plate_key::tests::{hmac, seal_public, update};
        let (state, store, dir, _reg, _bus) = crate::api::tests::build_test_state(None).await;
        let keys = Arc::clone(&state.plate_keys);
        keys.install(&update(1, &hmac(1), &seal_public(1))).unwrap();
        store
            .plate_spool_upsert(&crate::plate_uplink::tests::item("s-1", 1))
            .await
            .unwrap();
        crate::plate_uplink::tests::suppress(&store, "e-1").await;
        let lists = Arc::clone(&state.plate_lists);
        crate::plate_list_store::tests::put_file(
            dir.path(),
            crate::plate_list_store::tests::enrolled(1),
            &crate::plate_list_store::tests::list(3, 1),
        );
        lists.begin_enrolment(crate::plate_list_store::tests::enrolled(1));
        assert_eq!(lists.version(), 3);

        let mut request = request;
        let peer = std::net::SocketAddr::from(([127, 0, 0, 1], 8089));
        request.extensions_mut().insert(super::ConnectInfo(peer));
        let res = crate::api::router(state).oneshot(request).await.unwrap();

        assert_eq!(res.status(), expected);
        assert!(keys.current().is_none(), "the key is still in memory");
        assert!(!dir.path().join("plate-key.json").exists());
        assert!(lists.current().is_none(), "the lists are still in memory");
        assert!(!dir.path().join("plate-list.json").exists());
        assert_eq!(store.plate_spool_oldest(10).await.unwrap(), Vec::new());
        let left = crate::plate_uplink::tests::suppressed(&store).await;
        assert_eq!(left, [""; 0]);
    }

    #[tokio::test]
    async fn un_enrolment_removes_the_plate_key_and_the_spool() {
        let request = Request::delete("/api/v1/admin/cloud/enrollment")
            .body(Body::empty())
            .unwrap();
        removes_the_plate_key_and_the_spool(request, StatusCode::NO_CONTENT).await;
    }

    /// SPEC-253: a delete that fails leaves an enrolled box enrolled, and one
    /// that had left its org out of it.
    #[tokio::test]
    async fn a_failed_un_enrolment_changes_nothing() {
        for enrolled in [true, false] {
            let (state, _store, dir, _reg, _bus) = crate::api::tests::build_test_state(None).await;
            let keys = Arc::clone(&state.plate_keys);
            // A folder in the key file's place cannot be deleted as a file.
            std::fs::create_dir(dir.path().join("plate-key.json")).unwrap();
            let mut request = Request::delete("/api/v1/admin/cloud/enrollment")
                .body(Body::empty())
                .unwrap();
            let peer = std::net::SocketAddr::from(([127, 0, 0, 1], 8089));
            request.extensions_mut().insert(super::ConnectInfo(peer));
            let mut call = std::pin::pin!(crate::api::router(state).oneshot(request));
            // It waits for another change to be done, and goes by its outcome.
            let other = keys.changing.lock().await;
            let wait = std::time::Duration::from_millis(500);
            assert!(tokio::time::timeout(wait, &mut call).await.is_err());
            if !enrolled {
                keys.remove().unwrap_err();
            }
            drop(other);
            let res = call.await.unwrap();
            assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(keys.takes_keys(), enrolled);
        }
    }

    /// SPEC-255: a delete that fails for the list file leaves the box enrolled,
    /// and its cloud can send the list again. What could go is gone.
    #[tokio::test]
    async fn a_plate_list_that_cannot_be_deleted_fails_the_un_enrolment() {
        use crate::plate_list_store::tests::{enrolled, held_open, list, message, put_file};
        let (server, _asked, go) = held_open();
        let (mut state, _store, dir, _reg, _bus) = crate::api::tests::build_test_state(None).await;
        let lists = crate::plate_list_store::PlateListStore::trusting(dir.path(), &server);
        state.plate_lists = Arc::clone(&lists);
        put_file(dir.path(), enrolled(1), &list(3, 2));
        lists.begin_enrolment(enrolled(1));
        let file = dir.path().join("plate-list.json");
        std::fs::remove_file(&file).unwrap();
        // A folder in the file's place cannot be deleted as a file.
        std::fs::create_dir(&file).unwrap();
        let mut request = Request::delete("/api/v1/admin/cloud/enrollment")
            .body(Body::empty())
            .unwrap();
        let peer = std::net::SocketAddr::from(([127, 0, 0, 1], 8089));
        request.extensions_mut().insert(super::ConnectInfo(peer));
        let res = crate::api::router(state).oneshot(request).await.unwrap();
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(lists.current().is_none());

        std::fs::remove_dir(&file).unwrap();
        go.notify_one();
        let again = message(format!("{}/4", server.base), &list(4, 2), 4);
        lists.apply(&again).await.unwrap();
        assert_eq!(lists.version(), 4);
    }

    #[tokio::test]
    async fn enrolment_removes_the_plate_key_and_the_spool() {
        let cloud = crate::cloud_enroll::previous_enrollment_tests::cloud(200).await;
        let body = serde_json::json!({ "code": "CODE-1", "cloud_host": cloud.uri() });
        let request = Request::post("/api/v1/admin/cloud/enroll")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        removes_the_plate_key_and_the_spool(request, StatusCode::OK).await;
    }

    /// BUG-145 — the operator has to be told WHY the cloud refused. The
    /// status and error envelope live in the source chain, so a formatter
    /// that prints only the outermost context reduces every refusal to the
    /// same uninformative `POST /v1/enroll failed`.
    #[test]
    fn failure_detail_preserves_the_clouds_rejection_reason() {
        let err = Err::<(), _>(EnrollmentError::BadStatus {
            status: 403,
            body: r#"{"error":"organization_suspended","message":"organization is suspended"}"#
                .to_string(),
        })
        .context("POST /v1/enroll failed")
        .unwrap_err();

        let ApiError(status, message) = super::enrollment_failure(&err);

        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(message.contains("403"), "status missing from {message:?}");
        assert!(
            message.contains("organization_suspended"),
            "cloud reason missing from {message:?}"
        );
    }

    /// A cloud 5xx can carry a multi-kilobyte body (a proxy error page, or a
    /// sqlx error's Display). It reaches journald and the admin response, so
    /// it must be bounded.
    #[test]
    fn failure_detail_caps_an_oversized_cloud_body() {
        let err = Err::<(), _>(EnrollmentError::BadStatus {
            status: 502,
            body: "x".repeat(64 * 1024),
        })
        .context("POST /v1/enroll failed")
        .unwrap_err();

        let ApiError(_, message) = super::enrollment_failure(&err);

        assert!(
            message.len() < 4096,
            "unbounded body: {} bytes",
            message.len()
        );
        assert!(message.ends_with("… (truncated)"));
    }
}
