//! Bounded `hc` (`herdr-core`) CLI wrapper for the adopted-session worker.
//!
//! Control plane is CLI-first (`hc ... --json`). Every call is bounded by a
//! timeout so a wedged core cannot block a tokio thread forever, and
//! `HC_TERMINAL_ID` is stripped so a daemon started inside an `hc` terminal
//! never masquerades as a parent caller.

use std::ffi::OsString;
use std::process::Stdio;

use anyhow::{Context, Result, bail};
use tokio::process::Command;

/// Upper bound for ordinary `hc` control calls (`get`, `read`, `keys`).
pub(crate) const HC_ACTION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Upper bound for `hc send`: `herdr-core` may wait up to `draft_wait` (default
/// 60s) when a human is mid-draft in the adopted terminal.
pub(crate) const HC_SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(70);

pub(crate) fn base_command() -> Command {
    let bin = beam_core::herdr_core::resolve_hc_bin().unwrap_or_else(|| OsString::from("hc"));
    let mut cmd = Command::new(bin);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_remove("HC_TERMINAL_ID")
        .kill_on_drop(true);
    if let Some(dir) = beam_core::herdr_core::linux_xdg_runtime_dir_fallback() {
        cmd.env("XDG_RUNTIME_DIR", dir);
    }
    cmd
}

async fn run_json(cmd: &mut Command, timeout: std::time::Duration, what: &str) -> Result<String> {
    let out = tokio::time::timeout(timeout, cmd.output())
        .await
        .with_context(|| format!("{what} timed out after {}s", timeout.as_secs()))?
        .with_context(|| format!("failed to spawn {what}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let detail = extract_hc_error_message(&stderr);
        bail!("{what} failed ({}): {}", out.status, detail);
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn extract_hc_error_message(stderr: &str) -> String {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(stderr.trim())
        && let Some(msg) = value
            .pointer("/error/message")
            .and_then(serde_json::Value::as_str)
    {
        return msg.to_string();
    }
    stderr.trim().to_string()
}

fn is_not_found_error(status: std::process::ExitStatus, stderr: &str) -> bool {
    if status.code() == Some(3) {
        return true;
    }
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(stderr.trim())
        && value
            .pointer("/error/kind")
            .and_then(serde_json::Value::as_str)
            == Some("not_found")
    {
        return true;
    }
    stderr.contains("not_found") || stderr.contains("no terminal")
}

/// Subset of `hc get <terminal> --json` facts used by the worker.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct HcTerminal {
    pub(crate) address: String,
    pub(crate) state: String,
    pub(crate) status: Option<String>,
    pub(crate) pid: Option<i32>,
    pub(crate) foreground_pid: Option<i32>,
    pub(crate) cwd: Option<String>,
    pub(crate) foreground_cwd: Option<String>,
}

impl HcTerminal {
    pub(crate) fn is_live(&self) -> bool {
        self.state == "live"
    }

    pub(crate) fn effective_pid(&self) -> Option<i32> {
        self.foreground_pid.or(self.pid)
    }
}

/// `hc get --json -- <terminal>` — `Ok(Some(..))` when found, `Ok(None)` on
/// `not_found`, `Err` on transport/parse failure.
pub(crate) async fn terminal_get(target: &str) -> Result<Option<HcTerminal>> {
    let mut cmd = base_command();
    cmd.args(["get", "--json", "--", target]);
    let out = tokio::time::timeout(HC_ACTION_TIMEOUT, cmd.output())
        .await
        .with_context(|| format!("hc get {target} timed out"))?
        .with_context(|| format!("failed to spawn hc get {target}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if is_not_found_error(out.status, &stderr) {
            return Ok(None);
        }
        bail!(
            "hc get {target} failed ({}): {}",
            out.status,
            extract_hc_error_message(&stderr)
        );
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    parse_terminal_get(&stdout).map(Some)
}

pub(crate) fn parse_terminal_get(payload: &str) -> Result<HcTerminal> {
    let value: serde_json::Value =
        serde_json::from_str(payload).context("hc get payload is not JSON")?;
    let address = value
        .get("address")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string();
    let state = value
        .get("state")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("live")
        .to_string();
    let status = value
        .get("status")
        .and_then(|status| {
            status.as_str().map(ToOwned::to_owned).or_else(|| {
                status
                    .get("state")
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned)
            })
        })
        .filter(|s| !s.is_empty());
    let pid = value
        .get("pid")
        .and_then(serde_json::Value::as_i64)
        .and_then(|v| i32::try_from(v).ok());
    let foreground_pid = value
        .pointer("/foreground/pid")
        .and_then(serde_json::Value::as_i64)
        .and_then(|v| i32::try_from(v).ok());
    let cwd = value
        .get("cwd")
        .and_then(serde_json::Value::as_str)
        .map(ToOwned::to_owned);
    let foreground_cwd = value
        .pointer("/foreground/cwd")
        .and_then(serde_json::Value::as_str)
        .map(ToOwned::to_owned);
    Ok(HcTerminal {
        address,
        state,
        status,
        pid,
        foreground_pid,
        cwd,
        foreground_cwd,
    })
}

/// `hc read --lines 0 --json -- <terminal>` — visible screen text.
pub(crate) async fn terminal_read_visible(target: &str) -> Result<String> {
    let mut cmd = base_command();
    cmd.args(["read", "--lines", "0", "--json", "--", target]);
    let payload = run_json(&mut cmd, HC_ACTION_TIMEOUT, "hc read").await?;
    parse_read_visible(&payload)
}

pub(crate) fn parse_read_visible(payload: &str) -> Result<String> {
    let value: serde_json::Value =
        serde_json::from_str(payload).context("hc read payload is not JSON")?;
    let text = value
        .get("text")
        .and_then(serde_json::Value::as_str)
        .context("hc read payload missing text")?;
    Ok(text.to_string())
}

/// `hc send --force --json -- <terminal> <text>` — paste text and submit.
///
/// Uses `--force` because inputs originate from the human user in Feishu
/// rather than an autonomous child agent, so a `blocked` prompt must not
/// silently reject user answers.
pub(crate) async fn terminal_send(target: &str, text: &str) -> Result<()> {
    let mut cmd = base_command();
    cmd.args(["send", "--force", "--json", "--", target, text]);
    let _ = run_json(&mut cmd, HC_SEND_TIMEOUT, "hc send").await?;
    Ok(())
}

/// `hc keys --json -- <terminal> <keys...>` — press named keys.
pub(crate) async fn terminal_keys(target: &str, keys: &[&str]) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let mut cmd = base_command();
    cmd.args(["keys", "--json", "--", target]).args(keys);
    let _ = run_json(&mut cmd, HC_ACTION_TIMEOUT, "hc keys").await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_terminal_get_extracts_live_and_foreground_fields() {
        let payload = r#"{
            "address": "t7",
            "state": "live",
            "status": "blocked",
            "pid": 100,
            "cwd": "/repo",
            "foreground": {"pid": 200, "name": "codex", "argv": ["codex"], "cwd": "/repo/sub"}
        }"#;
        let term = parse_terminal_get(payload).expect("parse terminal");
        assert_eq!(term.address, "t7");
        assert!(term.is_live());
        assert_eq!(term.status.as_deref(), Some("blocked"));
        assert_eq!(term.effective_pid(), Some(200));
        assert_eq!(term.foreground_cwd.as_deref(), Some("/repo/sub"));
    }

    #[test]
    fn parse_terminal_get_extracts_status_object_state() {
        let payload = r#"{
            "address": "t1",
            "state": "live",
            "status": {"app": "codex", "msg": "Waiting for approval", "state": "blocked", "title": "task"},
            "pid": 100,
            "cwd": "/repo",
            "foreground": {"pid": 200, "name": "codex", "argv": ["codex"], "cwd": "/repo"}
        }"#;
        let term = parse_terminal_get(payload).expect("parse terminal");
        assert_eq!(term.status.as_deref(), Some("blocked"));
    }

    #[test]
    fn parse_terminal_get_handles_finished_without_foreground() {
        let payload = r#"{
            "address": "t2",
            "state": "finished",
            "status": null,
            "pid": 42,
            "cwd": "/tmp",
            "foreground": null
        }"#;
        let term = parse_terminal_get(payload).expect("parse finished terminal");
        assert!(!term.is_live());
        assert_eq!(term.status, None);
        assert_eq!(term.effective_pid(), Some(42));
    }

    #[test]
    fn parse_read_visible_extracts_text() {
        let payload = r#"{"complete":true,"how":"screen","text":"hello\nworld"}"#;
        assert_eq!(parse_read_visible(payload).unwrap(), "hello\nworld");
    }

    #[test]
    fn extract_hc_error_message_reads_json_error() {
        let stderr =
            r#"{"error":{"hint":"see hc ls","kind":"not_found","message":"no terminal \"t9\""}}"#;
        assert_eq!(extract_hc_error_message(stderr), "no terminal \"t9\"");
    }
}
