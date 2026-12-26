//! Adapter glue for the opencode CLI.
//!
//! This file is the public entry point for the `opencode` adapter module.
//! Implementation details are split into submodules under `opencode/`:
//! - `types` — data structures and constants
//! - `transcript` — SQLite queries and drain
//! - `source_resolution` — session discovery via PID, logs, directory
//! - `disambiguation` — screen vs transcript scoring

// Module declarations (submodule files live in opencode/).
mod disambiguation;
mod source_resolution;
mod transcript;
mod types;

#[cfg(test)]
#[path = "opencode/tests.rs"]
mod tests;

// Imports used by the adapter glue below.
use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use beam_core::{FinalOutputKind, InitConfig};

use crate::adapter::{
    Adapter, PendingInputOccurrence, PollResult, ResolveOutcome, SpawnSpec, SubmitResult,
    TranscriptSourceCandidate, TurnBinding, TurnInputContext, completed_output_for_binding,
    confirm_submit_loop, normalize_history_text, push_pending_input, take_matching_pending_input,
};
use crate::backend::SessionBackend;

use self::disambiguation::disambiguate_by_screen;
use self::source_resolution::{current_source, wait_for_source};
use self::transcript::{
    current_opencode_session_offset, drain_opencode_session, opencode_submit_confirmed,
};
use self::types::OpenCodeSourceResolution;

// Re-exports for tests (only compiled when testing).
#[cfg(test)]
pub(crate) use self::disambiguation::*;
#[cfg(test)]
pub(crate) use self::source_resolution::*;
#[cfg(test)]
pub(crate) use self::transcript::*;

#[derive(Debug, Clone, Default)]
pub(crate) struct OpenCodeState {
    pub data_dir: PathBuf,
    pub expected_session_id: Option<String>,
    pub working_dir: String,
    pub cli_session_id: Option<String>,
    pub transcript_offset: u64,
    pub emitted_final_text: Option<String>,
    pub pending_inputs: VecDeque<PendingInputOccurrence>,
    pub active_bindings: VecDeque<TurnBinding>,
    pub emitted_output_sources: HashSet<String>,
    /// PID of the adopted CLI process, if any.
    /// When set and alive, directory-based candidate resolution
    /// picks the most recent session instead of raising Ambiguous.
    pub adopted_pid: Option<u32>,
}

fn state_from_init(init: &InitConfig) -> OpenCodeState {
    let home = std::env::var("HOME").unwrap_or_default();
    let data_dir = PathBuf::from(format!("{}/.local/share/opencode", home));
    let expected_session_id = init.cli_session_id.clone();
    let adopted_pid = init
        .adopted_from
        .as_ref()
        .and_then(|a| u32::try_from(a.original_cli_pid).ok());
    OpenCodeState {
        data_dir,
        expected_session_id,
        working_dir: init.working_dir.clone(),
        cli_session_id: init.cli_session_id.clone(),
        transcript_offset: 0,
        emitted_final_text: None,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
        adopted_pid,
    }
}

pub fn create(init: &InitConfig) -> Box<dyn Adapter> {
    Box::new(state_from_init(init))
}

#[async_trait]
impl Adapter for OpenCodeState {
    fn build_spawn_spec(&self, init: &InitConfig) -> SpawnSpec {
        let mut args = Vec::new();
        if let Some(model) = &init.model
            && !model.is_empty()
        {
            args.push("--model".to_string());
            args.push(model.clone());
        }
        if let Some(prompt) = &init.initial_prompt {
            args.push("--prompt".to_string());
            args.push(prompt.clone());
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
        let source = match current_source(self) {
            ResolveOutcome::Found(source) => source,
            ResolveOutcome::Ambiguous { .. } | ResolveOutcome::NotFound { .. } => {
                // Do not auto-bind cli_session_id on ambiguous / not-found.
                return Ok(PollResult {
                    cli_session_id: self.cli_session_id.clone(),
                    ..Default::default()
                });
            }
        };

        let drain = drain_opencode_session(&source, self.transcript_offset)?;
        self.transcript_offset = drain.new_offset;
        if self.cli_session_id.is_none() {
            self.cli_session_id = Some(source.session_id.clone());
        }

        let mut result = PollResult {
            cli_session_id: self.cli_session_id.clone(),
            ..Default::default()
        };

        let adopt_mode = self.adopted_pid.is_some();
        let mut legacy_final: Option<String> = None;
        let mut saw_user_event = false;
        for event in drain.events {
            if event.kind == "user" {
                let source_key = event.uuid.clone();
                if !self.emitted_output_sources.insert(source_key) {
                    continue;
                }
                saw_user_event = true;
                let normalized = normalize_history_text(&event.text);
                let binding = match take_matching_pending_input(
                    &mut self.pending_inputs,
                    &normalized,
                    event.timestamp_ms,
                ) {
                    Some(occurrence) => TurnBinding::Bound {
                        turn_id: occurrence.turn_id,
                    },
                    None if adopt_mode => TurnBinding::Local {
                        user_text: Some(event.text),
                    },
                    None => TurnBinding::Unattributed {
                        reason: "opencode user event did not match a submitted turn".to_string(),
                    },
                };
                self.active_bindings.push_back(binding);
                continue;
            }
            if event.kind != "assistant_final" || event.text.is_empty() {
                continue;
            }
            let source_key = event.uuid.clone();
            if self.emitted_output_sources.contains(&source_key) {
                self.active_bindings.pop_front();
                continue;
            }
            let binding = match self.active_bindings.pop_front() {
                Some(binding) => Some(binding),
                None if adopt_mode => Some(TurnBinding::Local { user_text: None }),
                None if !saw_user_event => None,
                None => Some(TurnBinding::Unattributed {
                    reason: "opencode final had no preceding user event".to_string(),
                }),
            };
            if let Some(binding) = binding {
                self.emitted_output_sources.insert(source_key.clone());
                result.completed_outputs.push(completed_output_for_binding(
                    event.text, binding, source_key,
                ));
            } else {
                legacy_final = Some(event.text);
            }
        }

        if let Some(text) = legacy_final
            && !text.is_empty()
            && self.emitted_final_text.as_deref() != Some(text.as_str())
        {
            self.emitted_final_text = Some(text.clone());
            result.final_output = Some(text);
            result.final_output_kind = Some(FinalOutputKind::Bridge);
        }
        result.prompt_ready = !result.completed_outputs.is_empty() || result.final_output.is_some();

        Ok(result)
    }

    async fn resolve_transcript_source(
        &mut self,
        backend: &dyn SessionBackend,
    ) -> Option<Result<ResolveOutcome<TranscriptSourceCandidate>>> {
        if self.cli_session_id.is_some() {
            return None;
        }
        Some(
            resolve_transcript_source(self, backend)
                .await
                .map(|resolution| {
                    resolution.map(|source| TranscriptSourceCandidate {
                        session_id: source.session_id,
                        db_path: source.db_path,
                    })
                }),
        )
    }

    fn set_transcript_source(&mut self, cli_session_id: &str) -> bool {
        self.expected_session_id = Some(cli_session_id.to_string());
        self.cli_session_id = Some(cli_session_id.to_string());
        true
    }
}

impl OpenCodeState {
    async fn submit_input(
        &mut self,
        backend: &dyn SessionBackend,
        content: &str,
        context: Option<&TurnInputContext>,
    ) -> Result<SubmitResult> {
        let source = match wait_for_source(self).await {
            ResolveOutcome::Found(source) => source,
            ResolveOutcome::Ambiguous { candidates, reason } => {
                // Try screen vs transcript disambiguation before giving up.
                match disambiguate_by_screen(self, backend, &candidates).await {
                    Ok(Some(source)) => source,
                    Ok(None) | Err(_) => {
                        return Ok(SubmitResult {
                            submitted: false,
                            cli_session_id: self.cli_session_id.clone(),
                            failure_reason: Some(reason),
                        });
                    }
                }
            }
            ResolveOutcome::NotFound { reason } => {
                return Ok(SubmitResult {
                    submitted: false,
                    cli_session_id: self.cli_session_id.clone(),
                    failure_reason: Some(reason),
                });
            }
        };
        let base_offset = current_opencode_session_offset(&source)?;
        self.cli_session_id = Some(source.session_id.clone());
        self.expected_session_id = Some(source.session_id.clone());

        let confirmed = if let Some(res) = backend.send_message_atomic(content).await {
            res?;
            let _ = crate::adapter::confirm_submit_poll_only(|| {
                opencode_submit_confirmed(&source, base_offset, content)
            })
            .await?;
            true
        } else {
            backend.send_text(content).await?;
            tokio::time::sleep(Duration::from_millis(200)).await;
            backend.send_enter().await?;
            confirm_submit_loop(backend, || {
                opencode_submit_confirmed(&source, base_offset, content)
            })
            .await?
        };
        if confirmed {
            if let Some(context) = context {
                push_pending_input(
                    &mut self.pending_inputs,
                    PendingInputOccurrence {
                        turn_id: context.turn_id.clone(),
                        normalized_text: normalize_history_text(content),
                        boundary: Some(base_offset),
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
            failure_reason: Some("OpenCode transcript did not confirm submit".to_string()),
        })
    }
}

// ---- init-time transcript resolution ----

/// Resolve transcript source at init/adopt time, with screen disambiguation.
/// Returns candidates for user selection when automatic resolution fails.
pub(crate) async fn resolve_transcript_source(
    state: &OpenCodeState,
    backend: &dyn SessionBackend,
) -> Result<OpenCodeSourceResolution> {
    let resolution = current_source(state);
    match resolution {
        ResolveOutcome::Ambiguous { candidates, reason } => {
            match disambiguate_by_screen(state, backend, &candidates).await {
                Ok(Some(source)) => Ok(ResolveOutcome::Found(source)),
                _ => Ok(ResolveOutcome::Ambiguous { candidates, reason }),
            }
        }
        other => Ok(other),
    }
}
