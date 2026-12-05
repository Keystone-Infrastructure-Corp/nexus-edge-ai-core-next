//! A deleted rule's auto-id is never handed out again, so old alert events
//! (`events.rule_id`, no foreign key) cannot attach to a new rule.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;

use nexus_config::{RuleConfig, StoreConfig};
use nexus_store::Store;

fn rule(id: &str) -> RuleConfig {
    serde_json::from_value(serde_json::json!({
        "id": id, "name": id, "when": "true", "severity": "info",
    }))
    .expect("rule json")
}

async fn next_id(store: &Store) -> String {
    let mut tx = store.pool().begin().await.unwrap();
    let id = store.next_rule_id_tx(&mut tx).await.unwrap();
    tx.commit().await.unwrap();
    id
}

#[tokio::test]
async fn deleted_rule_id_is_not_reused() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig {
        url: format!("sqlite:{}?mode=rwc", dir.path().join("nexus.db").display()),
        seed_from_config: false,
        duckdb_attach: false,
        duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
    };
    let store = Store::open(&cfg).await.unwrap();
    // Create through the real path: allocate an id, then insert it.
    for expected in ["rule-1", "rule-2"] {
        let id = next_id(&store).await;
        assert_eq!(id, expected);
        store.upsert_rule(&rule(&id)).await.unwrap();
    }
    store.delete_rule(&"rule-2".to_string()).await.unwrap();
    assert_eq!(next_id(&store).await, "rule-3");
}

#[tokio::test]
async fn history_only_rule_id_raises_the_mark() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig {
        url: format!("sqlite:{}?mode=rwc", dir.path().join("nexus.db").display()),
        seed_from_config: false,
        duckdb_attach: false,
        duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
    };
    let store = Store::open(&cfg).await.unwrap();
    // Upgraded box: no hwm row, one live rule, old events carry higher ids.
    store.upsert_rule(&rule("rule-1")).await.unwrap();
    sqlx::query(
        "INSERT INTO cameras (id, name, url, config_json) VALUES (1, 'c', 'rtsp://x/s', '{}')",
    )
    .execute(store.pool())
    .await
    .unwrap();
    for (n, rid) in ["rule-5", "rule-abc", "rule-10", "rule-9"]
        .iter()
        .enumerate()
    {
        sqlx::query(
            "INSERT INTO events (event_id, camera_id, rule_id, label, severity, frame_id, \
             captured_at, trace_id, payload_json) \
             VALUES (?, 1, ?, 'person', 'high', 1, '2024-01-01T00:00:00Z', 't', '{}')",
        )
        .bind(format!("evt-{n}"))
        .bind(rid)
        .execute(store.pool())
        .await
        .unwrap();
    }
    // Numeric max (10), not lexical ('rule-9'), and 'rule-abc' ignored.
    assert_eq!(next_id(&store).await, "rule-11");
}

#[tokio::test]
async fn audit_only_rule_id_raises_the_mark() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig {
        url: format!("sqlite:{}?mode=rwc", dir.path().join("nexus.db").display()),
        seed_from_config: false,
        duckdb_attach: false,
        duckdb_path: PathBuf::from("/tmp/unused.duckdb"),
    };
    let store = Store::open(&cfg).await.unwrap();
    // Upgraded box: no hwm row, one live rule, a rule deleted before it ever alerted.
    store.upsert_rule(&rule("rule-1")).await.unwrap();
    for rid in ["rule-7", "rule-abc", "rule-3"] {
        sqlx::query(
            "INSERT INTO audit_log (actor_kind, actor_label, action, resource_kind, resource_id, outcome) \
             VALUES ('system', 'system', 'rule.delete', 'rule', ?, 'success')",
        )
        .bind(rid)
        .execute(store.pool())
        .await
        .unwrap();
    }
    assert_eq!(next_id(&store).await, "rule-8");
}
