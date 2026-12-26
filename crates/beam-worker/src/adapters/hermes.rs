use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use beam_core::InitConfig;
use serde_json::Value;

use crate::adapter::{
    Adapter, PendingInputOccurrence, PollResult, SpawnSpec, SubmitResult, TurnBinding,
    TurnInputContext, completed_output_for_binding, confirm_submit_loop, normalize_history_text,
    push_pending_input, take_matching_pending_input,
};
use crate::backend::SessionBackend;

const CONTENT_JSON_PREFIX: &str = "\u{0}json:";

#[derive(Debug, Clone, Default)]
pub(crate) struct HermesState;

#[derive(Debug, Clone, Default)]
struct HermesRuntimeState {
    transcript_path: Option<PathBuf>,
    cli_session_id: Option<String>,
    transcript_offset: u64,
    emitted_final_text: Option<String>,
    adopt_mode: bool,
    pending_inputs: VecDeque<PendingInputOccurrence>,
    active_bindings: VecDeque<TurnBinding>,
    emitted_output_sources: HashSet<String>,
}

#[derive(Debug, Clone, Default)]
struct HermesTranscriptSnapshot {
    cli_session_id: Option<String>,
    events: Vec<HermesTranscriptEvent>,
}

#[derive(Debug, Clone)]
struct HermesTranscriptEvent {
    id: u64,
    role: String,
    text: String,
    finish_reason: Option<String>,
    source_key: String,
}

#[derive(Debug, Clone, serde::Deserialize)]
struct HermesMessageRow {
    id: u64,
    session_id: Option<String>,
    role: String,
    content: Value,
    #[serde(rename = "timestamp")]
    _timestamp: Option<u64>,
    finish_reason: Option<String>,
}

static HERMES_RUNTIME: OnceLock<Mutex<HermesRuntimeState>> = OnceLock::new();

fn hermes_runtime() -> &'static Mutex<HermesRuntimeState> {
    HERMES_RUNTIME.get_or_init(|| Mutex::new(HermesRuntimeState::default()))
}

fn reset_hermes_runtime() {
    if let Ok(mut runtime) = hermes_runtime().lock() {
        *runtime = HermesRuntimeState::default();
    }
}

fn runtime_snapshot() -> HermesRuntimeState {
    hermes_runtime()
        .lock()
        .expect("hermes runtime poisoned")
        .clone()
}

fn hermes_home_dir() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".hermes")
}

fn hermes_state_db_path() -> PathBuf {
    hermes_home_dir().join("state.db")
}

fn state_from_init(init: &InitConfig) -> HermesState {
    reset_hermes_runtime();
    if let Ok(mut runtime) = hermes_runtime().lock() {
        runtime.adopt_mode = init.adopted_from.is_some();
    }
    HermesState
}

pub fn create(init: &InitConfig) -> Box<dyn Adapter> {
    Box::new(state_from_init(init))
}

#[async_trait]
impl Adapter for HermesState {
    fn build_spawn_spec(&self, init: &InitConfig) -> SpawnSpec {
        let mut args = Vec::new();
        if init.resume {
            args.push("--resume".to_string());
            args.push(
                init.resume_session_id
                    .clone()
                    .unwrap_or_else(|| init.session_id.clone()),
            );
        }
        args.extend(init.cli_args.clone());
        SpawnSpec {
            bin: init.cli_bin.clone(),
            args,
        }
    }

    async fn write_input(
        &mut self,
        backend: &dyn SessionBackend,
        content: &str,
    ) -> Result<SubmitResult> {
        self.submit_input(backend, content, None).await
    }

    async fn write_input_with_context(
        &mut self,
        backend: &dyn SessionBackend,
        content: &str,
        context: &TurnInputContext,
    ) -> Result<SubmitResult> {
        self.submit_input(backend, content, Some(context)).await
    }

    fn poll(&mut self) -> Result<PollResult> {
        let db_path = hermes_state_db_path();
        let Some(current_offset) = current_hermes_state_offset_opt(&db_path)? else {
            return Ok(PollResult {
                cli_session_id: runtime_snapshot().cli_session_id,
                ..Default::default()
            });
        };

        let mut runtime = hermes_runtime().lock().expect("hermes runtime poisoned");
        if current_offset < runtime.transcript_offset {
            runtime.transcript_offset = 0;
            runtime.emitted_final_text = None;
        }
        if current_offset == runtime.transcript_offset {
            return Ok(PollResult {
                cli_session_id: runtime.cli_session_id.clone(),
                ..Default::default()
            });
        }

        let snapshot = drain_hermes_state_db(&db_path, runtime.transcript_offset)?;
        runtime.transcript_offset = current_offset;
        runtime.transcript_path = Some(db_path.clone());
        if snapshot.cli_session_id.is_some() {
            runtime.cli_session_id = snapshot.cli_session_id.clone();
        }

        let mut result = PollResult {
            cli_session_id: runtime.cli_session_id.clone(),
            ..Default::default()
        };

        let mut legacy_final: Option<String> = None;
        let mut saw_user_event = false;
        for event in snapshot.events {
            if event.role == "user" {
                if !runtime
                    .emitted_output_sources
                    .insert(event.source_key.clone())
                {
                    continue;
                }
                saw_user_event = true;
                let normalized = normalize_history_text(&event.text);
                let binding = match take_matching_pending_input(
                    &mut runtime.pending_inputs,
                    &normalized,
                    event.id,
                ) {
                    Some(occurrence) => TurnBinding::Bound {
                        turn_id: occurrence.turn_id,
                    },
                    None if runtime.adopt_mode => TurnBinding::Local {
                        user_text: Some(event.text),
                    },
                    None => TurnBinding::Unattributed {
                        reason: "hermes user event did not match a submitted turn".to_string(),
                    },
                };
                runtime.active_bindings.push_back(binding);
                continue;
            }
            if event.role != "assistant" || event.finish_reason.as_deref() != Some("stop") {
                continue;
            }
            if runtime.emitted_output_sources.contains(&event.source_key) {
                runtime.active_bindings.pop_front();
                continue;
            }
            let binding = match runtime.active_bindings.pop_front() {
                Some(binding) => Some(binding),
                None if runtime.adopt_mode => Some(TurnBinding::Local { user_text: None }),
                None if !saw_user_event => None,
                None => Some(TurnBinding::Unattributed {
                    reason: "hermes final had no preceding user event".to_string(),
                }),
            };
            if let Some(binding) = binding {
                runtime
                    .emitted_output_sources
                    .insert(event.source_key.clone());
                result.completed_outputs.push(completed_output_for_binding(
                    event.text,
                    binding,
                    event.source_key,
                ));
            } else {
                legacy_final = Some(event.text);
            }
        }

        if let Some(final_text) = legacy_final
            && !final_text.is_empty()
            && runtime.emitted_final_text.as_deref() != Some(final_text.as_str())
        {
            runtime.emitted_final_text = Some(final_text.clone());
            result.final_output = Some(final_text);
            result.final_output_kind = Some(beam_core::FinalOutputKind::Bridge);
        }
        result.prompt_ready = !result.completed_outputs.is_empty() || result.final_output.is_some();

        Ok(result)
    }
}

impl HermesState {
    async fn submit_input(
        &mut self,
        backend: &dyn SessionBackend,
        content: &str,
        context: Option<&TurnInputContext>,
    ) -> Result<SubmitResult> {
        let db_path = hermes_state_db_path();
        let base_offset = current_hermes_state_offset(&db_path)?;

        let confirmed = if let Some(res) = backend.send_message_atomic(content).await {
            res?;
            let _ = crate::adapter::confirm_submit_poll_only(|| {
                hermes_submit_confirmed(&db_path, base_offset, content)
            })
            .await?;
            true
        } else {
            backend.send_text(content).await?;
            tokio::time::sleep(Duration::from_millis(200)).await;
            backend.send_enter().await?;

            confirm_submit_loop(backend, || {
                hermes_submit_confirmed(&db_path, base_offset, content)
            })
            .await?
        };

        if confirmed {
            let cli_session_id = latest_hermes_session_id(&db_path)?;
            let mut runtime = hermes_runtime().lock().expect("hermes runtime poisoned");
            runtime.transcript_path = Some(db_path.clone());
            runtime.cli_session_id = cli_session_id.clone();
            if let Some(context) = context {
                push_pending_input(
                    &mut runtime.pending_inputs,
                    PendingInputOccurrence {
                        turn_id: context.turn_id.clone(),
                        normalized_text: normalize_history_text(content),
                        boundary: Some(base_offset),
                    },
                );
                // Leave the submitted user row for poll so it can bind the
                // following assistant final to this occurrence.
                runtime.transcript_offset = base_offset;
            } else {
                runtime.transcript_offset = current_hermes_state_offset(&db_path)?;
            }
            return Ok(SubmitResult {
                submitted: true,
                cli_session_id,
                ..Default::default()
            });
        }

        let cli_session_id = latest_hermes_session_id(&db_path)?;
        Ok(SubmitResult {
            submitted: false,
            cli_session_id,
            failure_reason: Some("Hermes transcript did not confirm submit".to_string()),
        })
    }
}

fn current_hermes_state_offset_opt(db_path: &Path) -> Result<Option<u64>> {
    if !db_path.exists() {
        return Ok(None);
    }
    current_hermes_state_offset(db_path).map(Some)
}

fn current_hermes_state_offset(db_path: &Path) -> Result<u64> {
    if !db_path.exists() {
        return Ok(0);
    }
    let script = format!(
        r#"
import sqlite3
conn = sqlite3.connect({db_path})
row = conn.execute("SELECT COALESCE(MAX(id), 0) FROM messages").fetchone()
print(row[0] or 0)
"#,
        db_path = json_string(&db_path.display().to_string())
    );
    let proc = Command::new("python3")
        .args(["-c", &script])
        .output()
        .context("failed to query Hermes transcript offset")?;
    if !proc.status.success() {
        bail!("{}", String::from_utf8_lossy(&proc.stderr).trim());
    }
    Ok(String::from_utf8_lossy(&proc.stdout)
        .trim()
        .parse::<u64>()
        .unwrap_or(0))
}

fn latest_hermes_session_id(db_path: &Path) -> Result<Option<String>> {
    if !db_path.exists() {
        return Ok(None);
    }
    let script = format!(
        r#"
import json
import sqlite3
conn = sqlite3.connect({db_path})
row = conn.execute(
    "SELECT session_id FROM messages ORDER BY id DESC LIMIT 1"
).fetchone()
print(json.dumps(row[0], ensure_ascii=False) if row and row[0] is not None else "null")
"#,
        db_path = json_string(&db_path.display().to_string())
    );
    run_python_json(&script)
}

fn drain_hermes_state_db(db_path: &Path, from_offset: u64) -> Result<HermesTranscriptSnapshot> {
    if !db_path.exists() {
        return Ok(HermesTranscriptSnapshot::default());
    }
    let rows = query_hermes_rows(db_path, from_offset)?;
    let mut cli_session_id = None;
    let mut events = Vec::new();

    for row in rows {
        if row.session_id.is_some() {
            cli_session_id = row.session_id.clone();
        }
        let text = hermes_message_text(&row.content).trim().to_string();
        if text.is_empty() {
            continue;
        }
        events.push(HermesTranscriptEvent {
            id: row.id,
            role: row.role,
            text,
            finish_reason: row.finish_reason,
            source_key: format!("hermes:{}:{}", db_path.display(), row.id),
        });
    }

    Ok(HermesTranscriptSnapshot {
        cli_session_id,
        events,
    })
}

fn hermes_submit_confirmed(db_path: &Path, from_offset: u64, expected_text: &str) -> Result<bool> {
    if !db_path.exists() {
        return Ok(false);
    }
    let rows = query_hermes_rows(db_path, from_offset)?;
    let expected = normalize_history_text(expected_text).trim().to_string();
    for row in rows {
        if row.role != "user" {
            continue;
        }
        let text = normalize_history_text(&hermes_message_text(&row.content))
            .trim()
            .to_string();
        if text == expected {
            return Ok(true);
        }
    }
    Ok(false)
}

fn query_hermes_rows(db_path: &Path, from_offset: u64) -> Result<Vec<HermesMessageRow>> {
    let script = format!(
        r#"
import json
import sqlite3
conn = sqlite3.connect({db_path})
conn.row_factory = sqlite3.Row
rows = conn.execute(
    """
    SELECT id, session_id, role, content, timestamp, finish_reason
    FROM messages
    WHERE id > ? AND role IN ('user', 'assistant')
    ORDER BY id
    """,
    ({from_offset},),
).fetchall()
print(json.dumps([dict(r) for r in rows], ensure_ascii=False))
"#,
        db_path = json_string(&db_path.display().to_string()),
        from_offset = from_offset
    );
    run_python_json(&script)
}

fn hermes_message_text(content: &Value) -> String {
    match content {
        Value::Null => String::new(),
        Value::String(text) => decode_hermes_content(text),
        other => stringify_hermes_content(other),
    }
}

fn decode_hermes_content(content: &str) -> String {
    if !content.starts_with(CONTENT_JSON_PREFIX) {
        return content.to_string();
    }
    match serde_json::from_str::<Value>(&content[CONTENT_JSON_PREFIX.len()..]) {
        Ok(value) => stringify_hermes_content(&value),
        Err(_) => content.to_string(),
    }
}

fn stringify_hermes_content(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Array(items) => {
            let mut parts = Vec::new();
            for item in items {
                match item {
                    Value::String(text) => parts.push(text.clone()),
                    Value::Object(map) => {
                        if let Some(text) = map.get("text").and_then(Value::as_str) {
                            parts.push(text.to_string());
                        } else if let Some(text) = map.get("content").and_then(Value::as_str) {
                            parts.push(text.to_string());
                        }
                    }
                    _ => {}
                }
            }
            parts.join("")
        }
        Value::Object(map) => {
            if let Some(text) = map.get("text").and_then(Value::as_str) {
                return text.to_string();
            }
            if let Some(text) = map.get("content").and_then(Value::as_str) {
                return text.to_string();
            }
            String::new()
        }
        _ => String::new(),
    }
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).expect("json string")
}

fn run_python_json<T: serde::de::DeserializeOwned>(script: &str) -> Result<T> {
    let proc = Command::new("python3")
        .args(["-c", script])
        .output()
        .context("failed to run python3")?;
    if !proc.status.success() {
        bail!("{}", String::from_utf8_lossy(&proc.stderr).trim());
    }
    let stdout = String::from_utf8_lossy(&proc.stdout).trim().to_string();
    if stdout.is_empty() {
        bail!("python3 returned empty output");
    }
    Ok(serde_json::from_str(&stdout)?)
}

#[cfg(test)]
#[path = "hermes_tests.rs"]
mod tests;
