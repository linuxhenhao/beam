use std::collections::{HashSet, VecDeque};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use beam_core::{FinalOutputKind, InitConfig};
use serde_json::Value;

use crate::adapter::{
    Adapter, PendingInputOccurrence, PollResult, SpawnSpec, SubmitResult, TranscriptCursor,
    TurnBinding, TurnInputContext, completed_output_for_binding, confirm_submit_loop, file_size,
    normalize_history_text, push_pending_input, take_matching_pending_input, transcript_source_key,
};
use crate::backend::SessionBackend;

const HISTORY_LOOKBACK: u64 = 65536;

#[derive(Debug, Clone, Default)]
pub(crate) struct CoCoState {
    history_path: PathBuf,
    cli_session_id: Option<String>,
    cursor: TranscriptCursor,
    adopt_mode: bool,
    pending_inputs: VecDeque<PendingInputOccurrence>,
    active_bindings: VecDeque<TurnBinding>,
    emitted_output_sources: HashSet<String>,
}

fn state_from_init(init: &InitConfig) -> CoCoState {
    let home = std::env::var("HOME").unwrap_or_default();
    let history_path = PathBuf::from(format!("{}/.cache/coco/history.jsonl", home));
    CoCoState {
        history_path,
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
impl Adapter for CoCoState {
    fn build_spawn_spec(&self, init: &InitConfig) -> SpawnSpec {
        let mut args = Vec::new();
        if init.resume {
            args.push("--resume".to_string());
            args.push(
                init.resume_session_id
                    .clone()
                    .unwrap_or_else(|| init.session_id.clone()),
            );
        } else {
            args.push("--session-id".to_string());
            args.push(init.session_id.clone());
        }
        if let Some(model) = &init.model
            && !model.is_empty()
        {
            args.push("--config".to_string());
            args.push(format!("model.name={}", model));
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
        let path = self.history_path.clone();
        let lines = self.cursor.drain_with_offsets(&path)?;

        let mut result = PollResult {
            cli_session_id: self.cli_session_id.clone(),
            ..Default::default()
        };

        let mut legacy_final: Option<String> = None;
        let mut saw_user_event = false;
        for line in &lines {
            let Ok(value) = serde_json::from_str::<Value>(&line.text) else {
                continue;
            };
            let Some(mode) = value.get("mode").and_then(Value::as_str) else {
                continue;
            };
            match mode {
                "user" => {
                    let Some(text) = value
                        .get("content")
                        .and_then(Value::as_str)
                        .filter(|text| !text.trim().is_empty())
                    else {
                        continue;
                    };
                    let source_key = coco_source_key(&path, line.offset, &line.text);
                    if !self.emitted_output_sources.insert(source_key) {
                        continue;
                    }
                    saw_user_event = true;
                    let normalized = normalize_history_text(text);
                    let binding = match take_matching_pending_input(
                        &mut self.pending_inputs,
                        &normalized,
                        line.offset,
                    ) {
                        Some(occurrence) => TurnBinding::Bound {
                            turn_id: occurrence.turn_id,
                        },
                        None if self.adopt_mode => TurnBinding::Local {
                            user_text: Some(text.to_string()),
                        },
                        None => TurnBinding::Unattributed {
                            reason: "coco user event did not match a submitted turn".to_string(),
                        },
                    };
                    self.active_bindings.push_back(binding);
                }
                "assistant" => {
                    if value
                        .get("message")
                        .and_then(|v| v.get("message"))
                        .and_then(|v| v.get("response_meta"))
                        .and_then(|v| v.get("finish_reason"))
                        .and_then(Value::as_str)
                        != Some("stop")
                    {
                        continue;
                    }
                    let Some(text) = value
                        .get("content")
                        .and_then(Value::as_str)
                        .filter(|text| !text.trim().is_empty())
                    else {
                        continue;
                    };
                    let source_key = coco_source_key(&path, line.offset, &line.text);
                    if self.emitted_output_sources.contains(&source_key) {
                        self.active_bindings.pop_front();
                        continue;
                    }
                    let binding = match self.active_bindings.pop_front() {
                        Some(binding) => Some(binding),
                        None if self.adopt_mode => Some(TurnBinding::Local { user_text: None }),
                        None if !saw_user_event => None,
                        None => Some(TurnBinding::Unattributed {
                            reason: "coco final had no preceding user event".to_string(),
                        }),
                    };
                    if let Some(binding) = binding {
                        self.emitted_output_sources.insert(source_key.clone());
                        result.completed_outputs.push(completed_output_for_binding(
                            text.to_string(),
                            binding,
                            source_key,
                        ));
                    } else {
                        legacy_final = Some(text.to_string());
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

impl CoCoState {
    async fn submit_input(
        &mut self,
        backend: &dyn SessionBackend,
        content: &str,
        context: Option<&TurnInputContext>,
    ) -> Result<SubmitResult> {
        let base_byte = file_size(&self.history_path);

        let mut confirm = || -> Result<bool> {
            match coco_history_match(&self.history_path, base_byte, content)? {
                Some(session_id) => {
                    self.cli_session_id = Some(session_id);
                    Ok(true)
                }
                None => Ok(false),
            }
        };
        let confirmed = if let Some(res) = backend.send_message_atomic(content).await {
            res?;
            let _ = crate::adapter::confirm_submit_poll_only(&mut confirm).await?;
            true
        } else {
            backend.paste_text(content).await?;
            tokio::time::sleep(Duration::from_millis(500)).await;
            backend.send_enter().await?;

            let mut ok = confirm_submit_loop(backend, &mut confirm).await?;
            if !ok {
                ok = confirm()?;
            }
            ok
        };
        if confirmed {
            if let Some(context) = context {
                push_pending_input(
                    &mut self.pending_inputs,
                    PendingInputOccurrence {
                        turn_id: context.turn_id.clone(),
                        normalized_text: normalize_history_text(content),
                        boundary: Some(base_byte),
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
            failure_reason: Some("CoCo history did not confirm submit".to_string()),
        })
    }
}

fn coco_source_key(path: &Path, offset: u64, raw: &str) -> String {
    format!("{}@{}", transcript_source_key(path, offset, raw), offset)
}

fn coco_history_match(
    history_path: &Path,
    from_byte: u64,
    expected_text: &str,
) -> Result<Option<String>> {
    if !history_path.exists() {
        return Ok(None);
    }
    let size = file_size(history_path);
    if size <= from_byte {
        return Ok(None);
    }
    let start = from_byte.saturating_sub(HISTORY_LOOKBACK);
    let mut file = File::open(history_path)?;
    file.seek(SeekFrom::Start(start))?;
    let mut text = String::new();
    file.read_to_string(&mut text)?;
    let prefix = &expected_text.chars().take(40).collect::<String>();
    for line in text.lines() {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if value.get("mode").and_then(Value::as_str) != Some("user") {
            continue;
        }
        let Some(actual) = value.get("content").and_then(Value::as_str) else {
            continue;
        };
        if actual.starts_with(prefix) {
            return Ok(value
                .get("session_id")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned));
        }
    }
    Ok(None)
}

#[cfg(test)]
#[allow(clippy::await_holding_lock)]
mod tests {
    use super::*;
    use crate::adapter::test_support::{home_test_lock, set_home, temp_home, test_init};
    use crate::adapter::{OutputAttribution, PendingInputOccurrence, TurnInputContext};
    use std::fs::{self, create_dir_all};

    fn coco_init() -> InitConfig {
        InitConfig {
            session_id: "session-coco".to_string(),
            cli_bin: "/bin/coco".to_string(),
            prompt: "prompt".to_string(),
            cli_session_id: Some("cli-session".to_string()),
            ..test_init("coco")
        }
    }

    fn write_history(path: &Path, lines: &[&str]) {
        if let Some(parent) = path.parent() {
            create_dir_all(parent).unwrap();
        }
        fs::write(path, lines.join("\n") + "\n").unwrap();
    }

    #[test]
    fn poll_emits_only_stop_final_output_and_dedupes_repeats() {
        let _lock = home_test_lock()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let home = temp_home("beam-coco-test");
        let _guard = set_home(&home);
        let init = coco_init();
        let mut state = state_from_init(&init);
        write_history(
            &state.history_path,
            &[
                r#"{"mode":"assistant","message":{"message":{"response_meta":{"finish_reason":"length"}}},"content":"ignore"}"#,
                r#"{"mode":"assistant","message":{"message":{"response_meta":{"finish_reason":"stop"}}},"content":"done"}"#,
            ],
        );

        let first = state.poll().unwrap();
        assert_eq!(first.final_output.as_deref(), Some("done"));
        assert_eq!(first.final_output_kind, Some(FinalOutputKind::Bridge));
        assert!(first.prompt_ready);

        let second = state.poll().unwrap();
        assert!(second.final_output.is_none());
        assert!(!second.prompt_ready);
    }

    #[test]
    fn poll_recovers_after_truncation_and_re_emits_final_output() {
        let _lock = home_test_lock()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let home = temp_home("beam-coco-truncate-test");
        let _guard = set_home(&home);
        let init = coco_init();
        let mut state = state_from_init(&init);
        state.pending_inputs.push_back(PendingInputOccurrence {
            turn_id: "turn-a".to_string(),
            normalized_text: normalize_history_text("noise"),
            boundary: Some(0),
        });
        write_history(
            &state.history_path,
            &[
                r#"{"mode":"user","content":"noise"}"#,
                r#"{"mode":"assistant","message":{"message":{"response_meta":{"finish_reason":"stop"}}},"content":"first"}"#,
            ],
        );

        let first = state.poll().unwrap();
        assert_eq!(first.completed_outputs.len(), 1);
        assert_eq!(first.completed_outputs[0].content, "first");
        assert!(matches!(
            &first.completed_outputs[0].attribution,
            OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-a"
        ));

        write_history(
            &state.history_path,
            &[
                r#"{"mode":"assistant","message":{"message":{"response_meta":{"finish_reason":"stop"}}},"content":"first"}"#,
            ],
        );
        let second = state.poll().unwrap();
        assert_eq!(second.final_output.as_deref(), Some("first"));
    }

    #[test]
    fn queued_identical_inputs_bind_in_occurrence_order() {
        let _lock = home_test_lock()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let home = temp_home("beam-coco-attribution");
        let _guard = set_home(&home);
        let init = coco_init();
        let mut state = state_from_init(&init);
        write_history(
            &state.history_path,
            &[
                r#"{"mode":"user","content":"same ask"}"#,
                r#"{"mode":"assistant","message":{"message":{"response_meta":{"finish_reason":"stop"}}},"content":"same answer"}"#,
                r#"{"mode":"user","content":"same ask"}"#,
                r#"{"mode":"assistant","message":{"message":{"response_meta":{"finish_reason":"stop"}}},"content":"same answer"}"#,
            ],
        );
        state.pending_inputs = VecDeque::from([
            PendingInputOccurrence {
                turn_id: "turn-a".to_string(),
                normalized_text: normalize_history_text("same ask"),
                boundary: Some(0),
            },
            PendingInputOccurrence {
                turn_id: "turn-b".to_string(),
                normalized_text: normalize_history_text("same ask"),
                boundary: Some(0),
            },
        ]);

        let result = state.poll().unwrap();
        assert_eq!(result.completed_outputs.len(), 2);
        assert_eq!(result.completed_outputs[0].content, "same answer");
        assert_eq!(result.completed_outputs[1].content, "same answer");
        assert!(matches!(
            &result.completed_outputs[0].attribution,
            OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-a"
        ));
        assert!(matches!(
            &result.completed_outputs[1].attribution,
            OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-b"
        ));
    }

    #[test]
    fn replayed_final_source_is_suppressed() {
        let _lock = home_test_lock()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let home = temp_home("beam-coco-replay");
        let _guard = set_home(&home);
        let init = coco_init();
        let mut state = state_from_init(&init);
        write_history(
            &state.history_path,
            &[
                r#"{"mode":"user","content":"ask"}"#,
                r#"{"mode":"assistant","message":{"message":{"response_meta":{"finish_reason":"stop"}}},"content":"answer"}"#,
            ],
        );
        state.pending_inputs.push_back(PendingInputOccurrence {
            turn_id: "turn-a".to_string(),
            normalized_text: normalize_history_text("ask"),
            boundary: Some(0),
        });

        assert_eq!(state.poll().unwrap().completed_outputs.len(), 1);
        state.cursor.skip_to(0);
        assert!(state.poll().unwrap().completed_outputs.is_empty());
    }

    #[test]
    fn adopt_unmatched_user_event_stays_local() {
        let _lock = home_test_lock()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let home = temp_home("beam-coco-adopt");
        let _guard = set_home(&home);
        let init = InitConfig {
            adopted_from: Some(beam_core::AdoptedFrom {
                backend_kind: Default::default(),
                tmux_target: None,
                zellij_session: None,
                zellij_pane_id: None,
                herdr_workspace_id: None,
                herdr_pane_id: None,
                herdr_core_terminal: None,
                original_cli_pid: 1,
                session_id: None,
                cli_id: Some("coco".to_string()),
                cwd: ".".to_string(),
                pane_cols: None,
                pane_rows: None,
            }),
            ..coco_init()
        };
        let mut state = state_from_init(&init);
        write_history(
            &state.history_path,
            &[
                r#"{"mode":"user","content":"local ask"}"#,
                r#"{"mode":"assistant","message":{"message":{"response_meta":{"finish_reason":"stop"}}},"content":"local answer"}"#,
            ],
        );

        let result = state.poll().unwrap();
        assert_eq!(result.completed_outputs.len(), 1);
        assert!(matches!(
            &result.completed_outputs[0].attribution,
            OutputAttribution::Local { .. }
        ));
        assert_eq!(
            result.completed_outputs[0].user_text.as_deref(),
            Some("local ask")
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn context_write_records_pending_occurrence() {
        let _lock = home_test_lock()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let home = temp_home("beam-coco-context");
        let _guard = set_home(&home);
        let init = coco_init();
        let mut state = state_from_init(&init);
        write_history(&state.history_path, &[]);
        let backend = CocoSubmitBackend {
            history_path: state.history_path.clone(),
        };
        let context = TurnInputContext {
            turn_id: "turn-a".to_string(),
            context_path: None,
        };

        let submit = state
            .write_input_with_context(&backend, "hello coco", &context)
            .await
            .expect("context write");
        assert!(submit.submitted);
        assert_eq!(state.pending_inputs.len(), 1);
        assert_eq!(state.pending_inputs[0].turn_id, "turn-a");

        let submit = state
            .write_input(&backend, "hello coco")
            .await
            .expect("legacy write");
        assert!(submit.submitted);
        assert_eq!(state.pending_inputs.len(), 1);
    }

    struct CocoSubmitBackend {
        history_path: PathBuf,
    }

    #[async_trait::async_trait]
    impl crate::backend::SessionBackend for CocoSubmitBackend {
        async fn spawn(
            &self,
            _bin: &str,
            _args: &[String],
            _opts: crate::backend::SpawnOpts,
        ) -> Result<()> {
            Ok(())
        }
        async fn send_text(&self, _text: &str) -> Result<()> {
            Ok(())
        }
        async fn send_enter(&self) -> Result<()> {
            use std::io::Write as _;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.history_path)?;
            writeln!(
                file,
                "{{\"mode\":\"user\",\"content\":\"hello coco\",\"session_id\":\"cli-session\"}}"
            )?;
            Ok(())
        }
        async fn send_special_keys(&self, _keys: &[String]) -> Result<()> {
            Ok(())
        }
        async fn paste_text(&self, _text: &str) -> Result<()> {
            Ok(())
        }
        async fn write_raw(&self, _text: &str) -> Result<()> {
            Ok(())
        }
        async fn raw_input(&self, _text: &str) -> Result<()> {
            Ok(())
        }
        async fn capture_viewport(&self) -> Result<String> {
            Ok(String::new())
        }
        async fn capture_current_screen(&self) -> Result<String> {
            self.capture_viewport().await
        }
        async fn is_alive(&self) -> Result<bool> {
            Ok(true)
        }
        async fn child_pid(&self) -> Result<Option<u32>> {
            Ok(None)
        }
        async fn kill(&self) -> Result<()> {
            Ok(())
        }
        async fn destroy_session(&self) -> Result<()> {
            Ok(())
        }
        async fn cursor_position(&self) -> Result<Option<(u16, u16)>> {
            Ok(None)
        }
        fn subscribe(&self) -> tokio::sync::broadcast::Receiver<String> {
            let (tx, rx) = tokio::sync::broadcast::channel(1);
            drop(tx);
            rx
        }
    }
}
