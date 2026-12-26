//! Herdr Core (`hc`) change observation via `hc events --terminal <t> --json`.
//!
//! `hc events` streams an initial terminal snapshot followed by JSON-RPC
//! notifications (`{"jsonrpc":"2.0","method":"event","params":{"type":...}}`)
//! plus `heartbeat` notifications. On each relevant event we capture the
//! visible screen via `hc read --lines 0 --json` and emit it on `data_tx` so
//! the screenshot coordinator receives `Trigger::PaneUpdate`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::io::AsyncBufReadExt;
use tokio::sync::broadcast;
use tracing::warn;

use super::cli::{base_command, terminal_read_visible};

/// Extract the fact-change type from the real JSON-RPC notification envelope
/// (`method = "event"`, type in `params.type`) or a legacy flat payload.
fn event_type(v: &serde_json::Value) -> Option<&str> {
    if v.get("method").and_then(serde_json::Value::as_str) == Some("event") {
        return v
            .pointer("/params/type")
            .and_then(serde_json::Value::as_str);
    }
    v.get("kind")
        .or_else(|| v.get("event"))
        .or_else(|| v.get("type"))
        .and_then(serde_json::Value::as_str)
}

/// `hc events` starts with a snapshot line (`terminals`, no JSON-RPC method)
/// rather than an `event` notification.
fn is_initial_snapshot(v: &serde_json::Value) -> bool {
    v.get("jsonrpc").is_none()
        && v.get("method").is_none()
        && v.get("terminals")
            .and_then(serde_json::Value::as_array)
            .is_some()
}

/// Classify an `hc events --json` line: returns `true` when the event signals
/// that the terminal has ended (`finished` / `removed`), `false` otherwise.
pub(crate) fn is_terminal_ended_event(line: &str) -> bool {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
        return false;
    };
    matches!(event_type(&v), Some("finished" | "removed"))
}

/// Whether an `hc events --json` line is worth triggering a viewport refresh.
/// The initial snapshot always refreshes; heartbeats and title updates are
/// skipped so idle or spinner-updating terminals do not churn `hc read`.
pub(crate) fn should_refresh_on_event(line: &str) -> bool {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
        return false;
    };
    if is_initial_snapshot(&v) {
        return true;
    }
    if v.get("method").and_then(serde_json::Value::as_str) == Some("heartbeat") {
        return false;
    }
    !matches!(event_type(&v), Some("heartbeat" | "title"))
}

/// Spawn `hc events --terminal <target> --json` and push refreshed visible
/// screens onto `data_tx` until the terminal ends or `stop_flag` is set.
pub(super) async fn run_herdr_core_observe(
    target: String,
    data_tx: broadcast::Sender<String>,
    stop_flag: Arc<AtomicBool>,
) {
    let mut cmd = base_command();
    cmd.args(["events", "--terminal", &target, "--json"]);
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => {
            warn!("failed to start hc events for terminal {}: {}", target, err);
            return;
        }
    };
    let Some(stdout) = child.stdout.take() else {
        return;
    };
    let mut lines = tokio::io::BufReader::new(stdout).lines();
    loop {
        if stop_flag.load(Ordering::Relaxed) {
            let _ = child.start_kill();
            break;
        }
        match lines.next_line().await {
            Ok(Some(line)) => {
                if is_terminal_ended_event(&line) {
                    break;
                }
                if !should_refresh_on_event(&line) {
                    continue;
                }
                if let Ok(screen) = terminal_read_visible(&target).await
                    && !screen.is_empty()
                {
                    let _ = data_tx.send(screen.replace('\n', "\r\n"));
                }
            }
            Ok(None) => break,
            Err(err) => {
                warn!("hc events read error for {}: {}", target, err);
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_terminal_ended_and_heartbeat_events() {
        assert!(is_terminal_ended_event(
            r#"{"kind":"finished","terminal":"t1"}"#
        ));
        assert!(is_terminal_ended_event(
            r#"{"event":"removed","terminal":"t1"}"#
        ));
        assert!(!is_terminal_ended_event(
            r#"{"kind":"status","status":"working"}"#
        ));
        assert!(!should_refresh_on_event(r#"{"kind":"heartbeat"}"#));
        assert!(should_refresh_on_event(
            r#"{"kind":"status","status":"done"}"#
        ));
        assert!(should_refresh_on_event(r#"{"seq":1,"terminals":[]}"#));
        assert!(!should_refresh_on_event("not json"));
    }

    #[test]
    fn handles_jsonrpc_event_envelopes_and_ignores_title_churn() {
        let snapshot = r#"{"channel":null,"seq":1,"terminals":[]}"#;
        assert!(should_refresh_on_event(snapshot));
        assert!(!is_terminal_ended_event(snapshot));

        let heartbeat = r#"{"jsonrpc":"2.0","method":"heartbeat","params":{"seq":2}}"#;
        assert!(!should_refresh_on_event(heartbeat));
        assert!(!is_terminal_ended_event(heartbeat));

        let title = r#"{"jsonrpc":"2.0","method":"event","params":{"data":{"title":"working"},"seq":3,"terminal":"t2","type":"title"}}"#;
        assert!(!should_refresh_on_event(title));
        assert!(!is_terminal_ended_event(title));

        let status = r#"{"jsonrpc":"2.0","method":"event","params":{"data":{"state":"blocked"},"seq":4,"terminal":"t1","type":"status"}}"#;
        assert!(should_refresh_on_event(status));
        assert!(!is_terminal_ended_event(status));

        let finished = r#"{"jsonrpc":"2.0","method":"event","params":{"data":{"exit_code":0},"seq":5,"terminal":"t1","type":"finished"}}"#;
        assert!(is_terminal_ended_event(finished));

        let removed = r#"{"jsonrpc":"2.0","method":"event","params":{"data":{},"seq":6,"terminal":"t1","type":"removed"}}"#;
        assert!(is_terminal_ended_event(removed));
    }
}
