use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::Result;
use async_trait::async_trait;
use beam_core::{FinalOutputKind, InitConfig};
use serde_json::Value;

use crate::adapter::{
    Adapter, PendingInputOccurrence, PollResult, SpawnSpec, SubmitResult, TranscriptCursor,
    TurnBinding, TurnInputContext, completed_output_for_binding, drain_jsonl, file_size,
    normalize_history_text, push_pending_input, realpath_cwd, take_matching_pending_input,
    transcript_source_key,
};
use crate::backend::SessionBackend;
use crate::composer::{BOXED_COMPOSER, confirm_typed_submit, sample_draft_fgs};

#[derive(Debug, Clone, Default)]
pub(crate) struct KimiState {
    data_dir: PathBuf,
    working_dir: String,
    transcript_path: Option<PathBuf>,
    cli_session_id: Option<String>,
    cursor: TranscriptCursor,
    adopt_mode: bool,
    pending_inputs: VecDeque<PendingInputOccurrence>,
    active_bindings: VecDeque<TurnBinding>,
    emitted_output_sources: HashSet<String>,
}

fn state_from_init(init: &InitConfig) -> KimiState {
    let home = std::env::var("HOME").unwrap_or_default();
    KimiState {
        data_dir: PathBuf::from(home).join(".kimi-code"),
        working_dir: realpath_cwd(&init.working_dir),
        transcript_path: None,
        cli_session_id: init.cli_session_id.clone(),
        cursor: TranscriptCursor::new(),
        adopt_mode: init.adopted_from.is_some(),
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
    }
}

pub fn create(init: &InitConfig) -> Box<dyn Adapter> {
    Box::new(state_from_init(init))
}

#[async_trait]
impl Adapter for KimiState {
    fn build_spawn_spec(&self, init: &InitConfig) -> SpawnSpec {
        let mut args = Vec::new();
        if init.resume {
            args.push("--session".to_string());
            args.push(
                init.cli_session_id
                    .clone()
                    .or_else(|| init.resume_session_id.clone())
                    .unwrap_or_else(|| init.session_id.clone()),
            );
        }
        if let Some(model) = &init.model
            && !model.is_empty()
        {
            args.push("--model".to_string());
            args.push(model.clone());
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
        let Some(path) = resolve_transcript_path(self) else {
            return Ok(PollResult {
                cli_session_id: self.cli_session_id.clone(),
                ..Default::default()
            });
        };

        let lines = self.cursor.drain_with_offsets(&path)?;
        update_state_for_path(self, &path);

        let mut result = PollResult {
            cli_session_id: self.cli_session_id.clone(),
            ..Default::default()
        };

        let mut step_text = String::new();
        let mut legacy_final: Option<String> = None;
        let mut saw_user_event = false;
        for line in &lines {
            let Ok(value) = serde_json::from_str::<Value>(&line.text) else {
                continue;
            };
            match value.get("type").and_then(Value::as_str) {
                Some("turn.prompt") => {
                    // A new user turn starts; allow an identical legacy reply to
                    // be emitted again.
                    self.cursor.reset_dedupe();
                    let Some(text) = kimi_prompt_text(&value) else {
                        continue;
                    };
                    if text.trim().is_empty() {
                        continue;
                    }
                    saw_user_event = true;
                    let normalized = normalize_history_text(&text);
                    let binding = match take_matching_pending_input(
                        &mut self.pending_inputs,
                        &normalized,
                        line.offset,
                    ) {
                        Some(occurrence) => TurnBinding::Bound {
                            turn_id: occurrence.turn_id,
                        },
                        None if self.adopt_mode => TurnBinding::Local {
                            user_text: Some(text),
                        },
                        None => TurnBinding::Unattributed {
                            reason: "kimi user event did not match a submitted turn".to_string(),
                        },
                    };
                    self.active_bindings.push_back(binding);
                }
                Some("context.append_loop_event") => {
                    let Some(event) = value.get("event") else {
                        continue;
                    };
                    match event.get("type").and_then(Value::as_str) {
                        Some("step.begin") => step_text.clear(),
                        Some("content.part") => {
                            if let Some(text) = event
                                .get("part")
                                .filter(|part| {
                                    part.get("type").and_then(Value::as_str) == Some("text")
                                })
                                .and_then(|part| part.get("text"))
                                .and_then(Value::as_str)
                            {
                                step_text.push_str(text);
                            }
                        }
                        Some("step.end") => {
                            let finish_reason = event
                                .get("finishReason")
                                .and_then(Value::as_str)
                                .unwrap_or_default();
                            let text = step_text.trim().to_string();
                            step_text.clear();
                            if !matches!(finish_reason, "end_turn" | "stop") || text.is_empty() {
                                continue;
                            }
                            let source_key = transcript_source_key(&path, line.offset, &line.text);
                            if self.emitted_output_sources.contains(&source_key) {
                                // A replayed final still belongs to the oldest
                                // queued occurrence; consume it so a following
                                // new turn does not bind to the stale slot.
                                self.active_bindings.pop_front();
                                continue;
                            }
                            let binding = match self.active_bindings.pop_front() {
                                Some(binding) => Some(binding),
                                None if self.adopt_mode => {
                                    Some(TurnBinding::Local { user_text: None })
                                }
                                None if !saw_user_event => None,
                                None => Some(TurnBinding::Unattributed {
                                    reason: "kimi final had no preceding user event".to_string(),
                                }),
                            };
                            if let Some(binding) = binding {
                                self.emitted_output_sources.insert(source_key.clone());
                                result
                                    .completed_outputs
                                    .push(completed_output_for_binding(text, binding, source_key));
                            } else {
                                legacy_final = Some(text);
                            }
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
        }

        if let Some(text) = legacy_final
            && let Some(emitted) = self.cursor.emit_if_new(&text)
        {
            result.final_output = Some(emitted);
            result.final_output_kind = Some(FinalOutputKind::Bridge);
        }
        result.prompt_ready = !result.completed_outputs.is_empty() || result.final_output.is_some();

        Ok(result)
    }
}

impl KimiState {
    async fn submit_input(
        &mut self,
        backend: &dyn SessionBackend,
        content: &str,
        context: Option<&TurnInputContext>,
    ) -> Result<SubmitResult> {
        let base_size = resolve_transcript_path(self)
            .as_ref()
            .map(|path| file_size(path.as_path()))
            .unwrap_or(0);

        let confirmed = if let Some(res) = backend.send_message_atomic(content).await {
            res?;
            let _ = crate::adapter::confirm_submit_poll_only(|| {
                let Some(path) = resolve_transcript_path(self) else {
                    return Ok(false);
                };
                kimi_submit_confirmed(&path, base_size, content)
            })
            .await?;
            true
        } else {
            backend.send_text(content).await?;
            tokio::time::sleep(Duration::from_millis(200)).await;
            let draft_fgs = sample_draft_fgs(
                &backend.capture_viewport().await.unwrap_or_default(),
                BOXED_COMPOSER,
            );
            backend.send_enter().await?;

            confirm_typed_submit(
                backend,
                BOXED_COMPOSER,
                &draft_fgs,
                "enter",
                || {
                    let Some(path) = resolve_transcript_path(self) else {
                        return Ok(false);
                    };
                    kimi_submit_confirmed(&path, base_size, content)
                },
                || backend.send_enter(),
            )
            .await?
        };

        if confirmed {
            if let Some(path) = resolve_transcript_path(self) {
                update_state_for_path(self, &path);
            }
            if let Some(context) = context {
                push_pending_input(
                    &mut self.pending_inputs,
                    PendingInputOccurrence {
                        turn_id: context.turn_id.clone(),
                        normalized_text: normalize_history_text(content),
                        boundary: Some(base_size),
                    },
                );
            }
            return Ok(SubmitResult {
                submitted: true,
                cli_session_id: self.cli_session_id.clone(),
                ..Default::default()
            });
        }
        Ok(SubmitResult {
            submitted: false,
            cli_session_id: self.cli_session_id.clone(),
            failure_reason: Some("Kimi did not accept the input".to_string()),
        })
    }
}

fn kimi_prompt_text(value: &Value) -> Option<String> {
    let input = value.get("input").and_then(Value::as_array)?;
    let text = input
        .iter()
        .filter(|part| part.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|part| part.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    if text.is_empty() { None } else { Some(text) }
}

fn update_state_for_path(state: &mut KimiState, path: &Path) {
    state.transcript_path = Some(path.to_path_buf());
    if state.cli_session_id.is_none() {
        state.cli_session_id = kimi_session_id_from_path(path);
    }
}

fn kimi_session_id_from_path(path: &Path) -> Option<String> {
    // <sessionDir>/agents/main/wire.jsonl -> session_<uuid>
    path.parent()
        .and_then(Path::parent)
        .and_then(Path::parent)
        .and_then(|dir| dir.file_name())
        .and_then(|name| name.to_str())
        .filter(|name| name.starts_with("session_"))
        .map(ToOwned::to_owned)
}

fn resolve_transcript_path(state: &KimiState) -> Option<PathBuf> {
    if let Some(path) = &state.transcript_path
        && path.exists()
    {
        return Some(path.clone());
    }
    latest_kimi_transcript(&state.data_dir, &state.working_dir)
}

fn latest_kimi_transcript(data_dir: &Path, working_dir: &str) -> Option<PathBuf> {
    let mut best: Option<(PathBuf, SystemTime, u64)> = None;
    for (session_dir, session_work_dir) in kimi_session_dirs(data_dir) {
        if !work_dir_matches(&session_work_dir, working_dir) {
            continue;
        }
        let wire = session_dir.join("agents").join("main").join("wire.jsonl");
        let Ok(meta) = wire.metadata() else {
            continue;
        };
        let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        let size = meta.len();
        let replace = match &best {
            None => true,
            Some((_, current_modified, current_size)) => {
                modified > *current_modified
                    || (modified == *current_modified && size > *current_size)
            }
        };
        if replace {
            best = Some((wire, modified, size));
        }
    }
    best.map(|(path, _, _)| path)
}

fn work_dir_matches(candidate: &str, working_dir: &str) -> bool {
    candidate == working_dir || realpath_cwd(candidate) == working_dir
}

/// List `(sessionDir, workDir)` pairs known to kimi-code.
///
/// Primary source is `<data_dir>/session_index.jsonl`; when it is missing or
/// empty, fall back to scanning `sessions/*/[session_*/]state.json`.
fn kimi_session_dirs(data_dir: &Path) -> Vec<(PathBuf, String)> {
    let index_path = data_dir.join("session_index.jsonl");
    let mut out = Vec::new();
    if let Ok(text) = std::fs::read_to_string(&index_path) {
        for line in text.lines() {
            let Ok(value) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            let Some(session_dir) = value.get("sessionDir").and_then(Value::as_str) else {
                continue;
            };
            let work_dir = value
                .get("workDir")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            out.push((PathBuf::from(session_dir), work_dir));
        }
    }
    if !out.is_empty() {
        return out;
    }

    let sessions_root = data_dir.join("sessions");
    let Ok(workspaces) = std::fs::read_dir(&sessions_root) else {
        return out;
    };
    for workspace in workspaces.flatten() {
        let Ok(sessions) = std::fs::read_dir(workspace.path()) else {
            continue;
        };
        for session in sessions.flatten() {
            let state_path = session.path().join("state.json");
            let Ok(text) = std::fs::read_to_string(&state_path) else {
                continue;
            };
            let Ok(value) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            let work_dir = value
                .get("workDir")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            out.push((session.path(), work_dir));
        }
    }
    out
}

fn kimi_submit_confirmed(path: &Path, from_byte: u64, expected_text: &str) -> Result<bool> {
    if !path.exists() {
        return Ok(false);
    }
    let size = file_size(path);
    if size <= from_byte {
        return Ok(false);
    }
    let drain = drain_jsonl(path, from_byte, "")?;
    let expected = normalize_history_text(expected_text);
    for line in &drain.lines {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if value.get("type").and_then(Value::as_str) != Some("turn.prompt") {
            continue;
        }
        let Some(input) = value.get("input").and_then(Value::as_array) else {
            continue;
        };
        let text = input
            .iter()
            .filter(|part| part.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");
        if normalize_history_text(&text) == expected {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
#[path = "kimi_tests.rs"]
mod tests;
