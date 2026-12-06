//! BUG-385: a malformed rule expression must not be parsed inside the engine.
//!
//! The release profile aborts on panic, so `catch_unwind` cannot contain the
//! `antlr4rust` parser panic. The engine parses in a `cel-check` child instead;
//! these tests pin the child's exit protocol against the real binary:
//! 0 accepted, 3 rejected with the message on stdout, anything else a parser fault.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Write;
use std::process::{Command, Stdio};

const REJECTED: i32 = 3;
/// clap's exit for an unknown subcommand; a fault must be told apart from it.
const USAGE: i32 = 2;

fn rule(when: &str) -> String {
    serde_json::json!({
        "id": "r", "name": "r", "when": when, "severity": "low",
        "debounce": { "min_track_age_ms": 0, "consecutive_frames": 1, "cooldown_ms": 0 },
        "enabled": true, "sinks": [], "verify": false
    })
    .to_string()
}

fn run(body: &str) -> std::process::Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_nexus-engine"))
        .arg("cel-check")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn nexus-engine cel-check");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(body.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn a_valid_expression_is_accepted() {
    let out = run(&rule("object.label == \"person\""));
    assert_eq!(out.status.code(), Some(0));
}

#[test]
fn a_syntax_error_is_rejected_with_the_parser_message() {
    let out = run(&rule("object.label == == 1"));
    assert_eq!(
        out.status.code(),
        Some(REJECTED),
        "stdout: {:?}",
        out.stdout
    );
    assert!(
        !out.stdout.is_empty(),
        "the rejection carries the parser message"
    );
}

#[test]
fn an_input_that_panics_the_parser_kills_only_the_child() {
    // `object.label ==` panics antlr4rust (`unreachable!` in tree.rs); in a
    // release build that is an abort. Either way the child must not report
    // "accepted" or "rejected", and this test process must survive to see it.
    let out = run(&rule("object.label =="));
    let code = out.status.code();
    assert!(
        code != Some(0) && code != Some(REJECTED) && code != Some(USAGE),
        "expected a parser fault, got {code:?}"
    );
}
