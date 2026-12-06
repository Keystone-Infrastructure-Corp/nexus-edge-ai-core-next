//! Parse rule expressions in a child process (BUG-385).
//!
//! The `antlr4rust` parser behind `cel-interpreter` panics on some incomplete
//! expressions (`object.label ==`). The release profile sets `panic = "abort"`,
//! so `catch_unwind` cannot contain it and the panic took the engine down.
//! Parsing moves out of process instead, as `ov_prewarm` does for a crash it
//! cannot prevent: [`compile_isolated`] re-runs this binary as `cel-check`, and
//! a parser fault kills only that child.
//!
//! Child protocol: the rule as JSON on stdin; exit 0 accepted, exit 3 rejected
//! with the parser's message on stdout, anything else (abort, signal, panic
//! exit) a parser fault.

use std::io::{Read, Write};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use nexus_config::RuleConfig;
use nexus_rules::{CelEngine, RuleEngine, RulesError};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::Semaphore;

/// Exit status of a child that parsed the input and rejected it.
const EXIT_REJECTED: i32 = 3;
/// A compile is milliseconds; this only stops a stuck child holding a slot.
const DEADLINE: Duration = Duration::from_secs(5);
/// Children alive at once, so a burst of checks cannot fork-bomb the core.
static SLOTS: Semaphore = Semaphore::const_new(4);

const FAULT: &str = "This expression could not be checked (the CEL parser failed on it). \
Check it for an unfinished operator or bracket.";

/// Compile `rule` in a child process. `Err` carries a message for the operator.
pub(crate) async fn compile_isolated(rule: &RuleConfig) -> Result<(), String> {
    #[cfg(test)]
    return compile_in_process(rule);
    #[cfg(not(test))]
    {
        let exe =
            std::env::current_exe().map_err(|e| format!("cannot locate the engine binary: {e}"))?;
        compile_isolated_with(&exe, rule).await
    }
}

/// Unit tests only: `current_exe()` is the test harness, which cannot answer
/// `cel-check`, so router-level tests compile here. A test build unwinds, so
/// `catch_unwind` is sound; the child path is covered by `tests/cel_check_child.rs`
/// (the real binary) and the fake-child tests below.
#[cfg(test)]
fn compile_in_process(rule: &RuleConfig) -> Result<(), String> {
    use std::panic::{catch_unwind, AssertUnwindSafe};
    match catch_unwind(AssertUnwindSafe(|| CelEngine::new().compile(rule))) {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(RulesError::Compile(_, m))) => Err(m),
        Ok(Err(other)) => Err(other.to_string()),
        Err(_) => Err(FAULT.into()),
    }
}

pub(crate) async fn compile_isolated_with(exe: &Path, rule: &RuleConfig) -> Result<(), String> {
    let body = serde_json::to_vec(rule).map_err(|e| format!("cannot encode the rule: {e}"))?;
    // The deadline covers the wait for a slot, the stdin write and the child,
    // so a burst of checks cannot park handlers behind a stuck one.
    match tokio::time::timeout(DEADLINE, run_one(exe, &body)).await {
        Ok(result) => result,
        // Dropping the future kills the child (`kill_on_drop`).
        Err(_) => Err("the CEL check timed out or the engine is busy".into()),
    }
}

async fn run_one(exe: &Path, body: &[u8]) -> Result<(), String> {
    let _slot = SLOTS.acquire().await.map_err(|e| e.to_string())?;
    let mut child = Command::new(exe)
        .arg("cel-check")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("cannot start the CEL check: {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        // A child that died before reading is reported by its exit status below.
        let _ = stdin.write_all(body).await;
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| format!("the CEL check failed: {e}"))?;
    match out.status.code() {
        Some(0) => Ok(()),
        Some(EXIT_REJECTED) => Err(String::from_utf8_lossy(&out.stdout).into_owned()),
        _ => Err(FAULT.into()),
    }
}

/// Expressions a child has accepted. A compile depends only on `when`, so a rule
/// reload spawns children for new expressions only.
fn vetted() -> &'static std::sync::Mutex<std::collections::HashSet<String>> {
    static VETTED: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    VETTED.get_or_init(Default::default)
}

/// Keep the stored rules whose expression compiles, in a child. A rule the child
/// rejects or faults on is left out and logged: it can reach the store from a
/// build that did not validate, and handing it to the evaluator in-process
/// would abort the engine at boot and again on every reload (BUG-385).
pub(crate) async fn vet_rules(rules: Vec<RuleConfig>) -> Vec<RuleConfig> {
    vet_rules_via(rules, None).await
}

async fn vet_rules_via(rules: Vec<RuleConfig>, exe: Option<&Path>) -> Vec<RuleConfig> {
    let mut kept = Vec::with_capacity(rules.len());
    for rule in rules {
        let known = vetted()
            .lock()
            .map(|set| set.contains(&rule.predicate.when))
            .unwrap_or(false);
        let verdict = if known {
            Ok(())
        } else if let Some(exe) = exe {
            compile_isolated_with(exe, &rule).await
        } else {
            compile_isolated(&rule).await
        };
        match verdict {
            Ok(()) => {
                if let Ok(mut set) = vetted().lock() {
                    set.insert(rule.predicate.when.clone());
                }
                kept.push(rule);
            }
            Err(msg) => tracing::error!(
                rule = %rule.id,
                "stored rule skipped: its expression does not compile ({msg}); \
                 fix or delete it, other rules are unaffected"
            ),
        }
    }
    kept
}

/// The `cel-check` child: read a rule from stdin and compile it in this process.
pub(crate) fn run_child() -> anyhow::Result<()> {
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let rule: RuleConfig = serde_json::from_str(&input)?;
    match CelEngine::new().compile(&rule) {
        Ok(_) => Ok(()),
        Err(e) => {
            let msg = match e {
                RulesError::Compile(_, m) => m,
                other => other.to_string(),
            };
            // The message is the protocol, not a log line. `exit` skips
            // destructors, so flush by hand.
            let mut out = std::io::stdout();
            let _ = out.write_all(msg.as_bytes());
            let _ = out.flush();
            std::process::exit(EXIT_REJECTED);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule() -> RuleConfig {
        serde_json::from_value(serde_json::json!({
            "id": "r", "name": "r", "when": "true", "severity": "low",
            "debounce": { "min_track_age_ms": 0, "consecutive_frames": 1, "cooldown_ms": 0 },
            "enabled": true, "sinks": [], "verify": false
        }))
        .unwrap()
    }

    fn script(body: &str) -> tempfile::TempPath {
        use std::os::unix::fs::PermissionsExt;
        let mut f = tempfile::Builder::new().suffix(".sh").tempfile().unwrap();
        std::io::Write::write_all(&mut f, format!("#!/bin/sh\n{body}\n").as_bytes()).unwrap();
        let path = f.into_temp_path();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[tokio::test]
    async fn exit_zero_is_accepted() {
        let exe = script("exit 0");
        assert_eq!(compile_isolated_with(&exe, &rule()).await, Ok(()));
    }

    #[tokio::test]
    async fn exit_three_is_rejected_with_the_childs_message() {
        let exe = script("printf 'bad token'; exit 3");
        assert_eq!(
            compile_isolated_with(&exe, &rule()).await,
            Err("bad token".into())
        );
    }

    #[tokio::test]
    async fn a_child_killed_by_a_signal_is_a_fault_not_an_engine_crash() {
        let exe = script("kill -ABRT $$");
        assert_eq!(
            compile_isolated_with(&exe, &rule()).await,
            Err(FAULT.into())
        );
    }

    #[tokio::test]
    async fn any_other_exit_is_a_fault() {
        let exe = script("exit 101");
        assert_eq!(
            compile_isolated_with(&exe, &rule()).await,
            Err(FAULT.into())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_child_that_never_answers_is_killed_at_the_deadline() {
        let exe = script("sleep 30");
        assert_eq!(
            compile_isolated_with(&exe, &rule()).await,
            Err("the CEL check timed out or the engine is busy".into())
        );
    }

    fn rule_with(id: &str, when: &str) -> RuleConfig {
        let mut r = rule();
        r.id = id.into();
        r.predicate.when = when.into();
        r
    }

    #[tokio::test]
    async fn vetting_drops_a_stored_rule_the_child_rejects_or_faults_on() {
        // BAD-REJECT exits 3, BAD-FAULT aborts the child, anything else passes.
        let exe = script(
            r#"input=$(cat)
case "$input" in
  *BAD-REJECT*) printf nope; exit 3;;
  *BAD-FAULT*) kill -ABRT $$;;
esac
exit 0"#,
        );
        let kept = vet_rules_via(
            vec![
                rule_with("a", "vet-good-a"),
                rule_with("b", "BAD-REJECT"),
                rule_with("c", "BAD-FAULT"),
                rule_with("d", "vet-good-d"),
            ],
            Some(&exe),
        )
        .await;
        let ids: Vec<_> = kept.iter().map(|r| r.id.to_string()).collect();
        assert_eq!(ids, ["a", "d"]);
    }

    #[tokio::test]
    async fn an_accepted_expression_is_not_checked_again() {
        let ok = script("exit 0");
        let first = vec![rule_with("a", "vet-cache-probe")];
        assert_eq!(vet_rules_via(first, Some(&ok)).await.len(), 1);
        // A child that would now fault: the cached verdict must win.
        let fault = script("kill -ABRT $$");
        let again = vec![rule_with("a", "vet-cache-probe")];
        assert_eq!(vet_rules_via(again, Some(&fault)).await.len(), 1);
    }

    /// The release build aborts on a parser panic and tests unwind, so a test
    /// cannot see an in-process compile coming back. Pin the one that is allowed:
    /// `preview` re-compiles an expression `compile_isolated` has just accepted.
    #[test]
    fn only_preview_compiles_in_the_engine_process() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut hits = Vec::new();
        for entry in std::fs::read_dir(&src).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "rs")
                && path.file_name().is_some_and(|n| n != "cel_check.rs")
            {
                let text = std::fs::read_to_string(&path).unwrap();
                let n = text.matches("CelEngine::new()").count();
                if n > 0 {
                    hits.push((path.file_name().unwrap().to_string_lossy().into_owned(), n));
                }
            }
        }
        assert_eq!(
            hits,
            [("api.rs".to_string(), 1)],
            "CelEngine::new() outside cel_check.rs: compile through cel_check instead \
             (BUG-385); api.rs holds preview's recompile"
        );
    }
}
