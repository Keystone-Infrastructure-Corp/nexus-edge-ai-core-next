//! M7 Phase 1 Step 5 — bus subscriber that reloads the
//! `CascadingPolicy` caches when the admin API changes the
//! `delivery_settings` or per-rule `delivery_policy_json`.
//!
//! Subscribes to:
//!   * [`topic::DELIVERY_SETTINGS_CHANGED`] →
//!     [`CascadingPolicy::reload_settings`]
//!   * [`topic::RULE_DELIVERY_POLICY_CHANGED`] →
//!     [`CascadingPolicy::reload_all_rules`]
//!
//! Bus payloads are arbitrary sentinels — the reload always re-reads
//! the store, so a Lagged subscriber that drops an intermediate
//! signal still converges as soon as the next signal arrives.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use futures::StreamExt;
use nexus_bus::{topic, Bus, BusExt};
use nexus_rules::RuleEvaluator;
use nexus_sinks::policy::CascadingPolicy;
use nexus_store::Store;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

/// Spawn the reload task. Returns its `JoinHandle` and a oneshot
/// `Sender` the main shutdown path uses to ask the task to exit.
/// Both subscribers are best-effort: a subscribe failure logs once
/// and the task exits cleanly (manual API actions still update the
/// DB; only the *hot* reload is lost, not the data).
///
/// `alert_clip_gate` mirrors `DeliverySettings.attach_alert_clip`: on
/// every settings change the task re-reads it and stores it so the
/// clip recorder's live gate (M-Alert-Clip) flips without a restart.
/// `evaluator` takes `DeliverySettings.timezone` the same way, for the
/// rules' `now.local_*` fields (SPEC-221).
pub fn spawn(
    bus: Arc<dyn Bus>,
    store: Arc<Store>,
    policy: Arc<CascadingPolicy>,
    alert_clip_gate: Arc<AtomicBool>,
    evaluator: Arc<RuleEvaluator>,
) -> (JoinHandle<()>, oneshot::Sender<()>) {
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        run(bus, store, policy, alert_clip_gate, evaluator, shutdown_rx).await
    });
    (handle, shutdown_tx)
}

async fn run(
    bus: Arc<dyn Bus>,
    store: Arc<Store>,
    policy: Arc<CascadingPolicy>,
    alert_clip_gate: Arc<AtomicBool>,
    evaluator: Arc<RuleEvaluator>,
    shutdown: oneshot::Receiver<()>,
) {
    let mut settings_stream = match bus
        .subscribe::<serde_json::Value>(topic::DELIVERY_SETTINGS_CHANGED)
        .await
    {
        Ok(s) => s,
        Err(e) => {
            error!(
                error = %e,
                "M7 delivery reload: failed to subscribe to delivery.settings.changed; hot reload disabled"
            );
            return;
        }
    };
    let mut rules_stream = match bus
        .subscribe::<serde_json::Value>(topic::RULE_DELIVERY_POLICY_CHANGED)
        .await
    {
        Ok(s) => s,
        Err(e) => {
            error!(
                error = %e,
                "M7 delivery reload: failed to subscribe to rule.delivery_policy.changed; hot reload disabled"
            );
            return;
        }
    };
    info!(
        "M7 delivery reload: subscribed to delivery.settings.changed + rule.delivery_policy.changed"
    );

    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => {
                info!("M7 delivery reload: shutdown requested");
                return;
            }
            msg = settings_stream.next() => {
                match msg {
                    None => {
                        warn!("M7 delivery reload: delivery.settings.changed stream ended");
                        return;
                    }
                    Some(Err(e)) => {
                        // Lagged subscriber — we still reload below
                        // because the next signal is exactly what
                        // we need; nothing to forward, just trace it.
                        warn!(error = %e, "M7 delivery reload: settings stream error");
                    }
                    Some(Ok(_)) => {
                        if let Err(e) = policy.reload_settings(&store).await {
                            warn!(error = %e, "M7 delivery reload: reload_settings failed");
                        }
                        // M-Alert-Clip: refresh the live recorder gate
                        // from the freshly-written delivery settings so
                        // toggling `attach_alert_clip` takes effect
                        // without a restart.
                        match store.delivery_settings_get().await {
                            Ok(ds) => {
                                alert_clip_gate.store(ds.attach_alert_clip, Ordering::Relaxed);
                                evaluator.set_timezone(&ds.timezone);
                            }
                            Err(e) => warn!(
                                error = %e,
                                "M7 delivery reload: delivery_settings_get for alert-clip gate and rule timezone failed"
                            ),
                        }
                    }
                }
            }
            msg = rules_stream.next() => {
                match msg {
                    None => {
                        warn!("M7 delivery reload: rule.delivery_policy.changed stream ended");
                        return;
                    }
                    Some(Err(e)) => {
                        warn!(error = %e, "M7 delivery reload: rules stream error");
                    }
                    Some(Ok(_)) => {
                        if let Err(e) = policy.reload_all_rules(&store).await {
                            warn!(error = %e, "M7 delivery reload: reload_all_rules failed");
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_bus::BroadcastBus;
    use nexus_config::{RuleConfig, RulesConfig, StoreConfig};
    use nexus_types::{BBox, DeliverySettings, TrackedObject};
    use std::time::{Duration, Instant};

    /// SPEC-221 — a timezone saved in the delivery settings reaches the
    /// running rules on `delivery.settings.changed`, without a restart.
    #[tokio::test]
    async fn a_saved_timezone_reaches_the_rules_without_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::open(&StoreConfig {
                url: format!("sqlite:{}?mode=rwc", dir.path().join("d.db").display()),
                seed_from_config: false,
                duckdb_attach: false,
                duckdb_path: dir.path().join("unused.duckdb"),
            })
            .await
            .unwrap(),
        );
        let rule: RuleConfig = serde_json::from_value(serde_json::json!({
            "id": "utc", "name": "local equals UTC",
            "when": "now.local_hour == now.hour", "severity": "low",
            "min_track_age_ms": 0, "consecutive_frames": 1, "cooldown_ms": 0
        }))
        .unwrap();
        let evaluator = Arc::new(RuleEvaluator::new(&RulesConfig::default(), &[rule]).unwrap());
        let bbox = BBox {
            x1: 0.0,
            y1: 0.0,
            x2: 10.0,
            y2: 10.0,
        };
        let person = TrackedObject {
            track_id: 1,
            label: "person".into(),
            confidence: 0.9,
            bbox,
            detection_bbox: Some(bbox),
            age_frames: 5,
            age_ms: 1000,
            attributes: Default::default(),
        };
        let fires = |frame| {
            !evaluator
                .evaluate(
                    1,
                    frame,
                    chrono::Utc::now(),
                    Instant::now(),
                    &"t".into(),
                    100,
                    100,
                    &[],
                    std::slice::from_ref(&person),
                )
                .is_empty()
        };
        assert!(fires(0));

        let bus: Arc<dyn Bus> = Arc::new(BroadcastBus::new(8));
        let policy = Arc::new(CascadingPolicy::hydrate(&store).await.unwrap());
        let (handle, shutdown) = spawn(
            bus.clone(),
            store.clone(),
            policy,
            Arc::new(AtomicBool::new(true)),
            evaluator.clone(),
        );
        store
            .delivery_settings_put(&DeliverySettings {
                timezone: "Etc/GMT+5".into(),
                ..DeliverySettings::default()
            })
            .await
            .unwrap();
        // The task subscribes asynchronously, so signal until it answers.
        let mut frame = 1;
        while fires(frame) {
            assert!(frame < 100, "the timezone never reached the rules");
            bus.publish(topic::DELIVERY_SETTINGS_CHANGED, &serde_json::json!({}))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
            frame += 1;
        }
        let _ = shutdown.send(());
        handle.await.unwrap();
    }
}
