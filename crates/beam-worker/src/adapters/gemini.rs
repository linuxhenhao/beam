use std::collections::{HashSet, VecDeque};
use std::fmt::Write as _;
use std::fs::read_dir;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result};
use async_trait::async_trait;
use beam_core::{FinalOutputKind, InitConfig};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::adapter::{
    Adapter, PendingInputOccurrence, PollResult, SpawnSpec, SubmitResult, TurnBinding,
    TurnInputContext, completed_output_for_binding, confirm_submit_loop, normalize_history_text,
    push_pending_input, take_matching_pending_input,
};
use crate::backend::SessionBackend;

#[derive(Debug, Clone, Default)]
struct GeminiRuntimeState {
    transcript_path: Option<PathBuf>,
    cli_session_id: Option<String>,
    transcript_offset: u64,
    emitted_final_text: Option<String>,
    adopt_mode: bool,
    pending_inputs: VecDeque<PendingInputOccurrence>,
    active_bindings: VecDeque<TurnBinding>,
    emitted_output_sources: HashSet<String>,
}

static GEMINI_RUNTIME: OnceLock<Mutex<GeminiRuntimeState>> = OnceLock::new();

fn gemini_runtime() -> &'static Mutex<GeminiRuntimeState> {
    GEMINI_RUNTIME.get_or_init(|| Mutex::new(GeminiRuntimeState::default()))
}

fn reset_gemini_runtime() {
    if let Ok(mut runtime) = gemini_runtime().lock() {
        *runtime = GeminiRuntimeState::default();
    }
}

fn gemini_home_dir() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".gemini")
}

fn gemini_tmp_root() -> PathBuf {
    gemini_home_dir().join("tmp")
}

#[derive(Debug, Clone, Default)]
pub(crate) struct GeminiState;

fn state_from_init(init: &InitConfig) -> GeminiState {
    reset_gemini_runtime();
    if let Ok(mut runtime) = gemini_runtime().lock() {
        runtime.adopt_mode = init.adopted_from.is_some();
    }
    GeminiState
}

pub fn create(init: &InitConfig) -> Box<dyn Adapter> {
    Box::new(state_from_init(init))
}

#[async_trait]
impl Adapter for GeminiState {
    fn build_spawn_spec(&self, init: &InitConfig) -> SpawnSpec {
        let mut args = Vec::new();
        if let Some(model) = &init.model
            && !model.is_empty()
        {
            args.push("--model".to_string());
            args.push(model.clone());
        }
        if let Some(prompt) = &init.initial_prompt {
            args.push("-i".to_string());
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
        let Some(path) = current_gemini_transcript_path().or_else(latest_gemini_transcript_path)
        else {
            return Ok(PollResult {
                cli_session_id: runtime_snapshot().cli_session_id,
                ..Default::default()
            });
        };

        let size = file_size(&path);
        let mut runtime = gemini_runtime().lock().expect("gemini runtime poisoned");
        if size == runtime.transcript_offset {
            return Ok(PollResult {
                cli_session_id: runtime.cli_session_id.clone(),
                ..Default::default()
            });
        }
        if size < runtime.transcript_offset {
            runtime.transcript_offset = 0;
            runtime.emitted_final_text = None;
        }

        let transcript = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read Gemini transcript {}", path.display()))?;
        let snapshot = parse_gemini_transcript(&transcript)?;
        runtime.transcript_offset = size;
        runtime.transcript_path = Some(path.clone());
        if snapshot.cli_session_id.is_some() {
            runtime.cli_session_id = snapshot.cli_session_id.clone();
        } else if runtime.cli_session_id.is_none() {
            runtime.cli_session_id = session_id_from_path(&path);
        }

        let mut result = PollResult {
            cli_session_id: runtime.cli_session_id.clone(),
            ..Default::default()
        };

        let mut legacy_final: Option<String> = None;
        let mut saw_user_event = false;
        for event in snapshot.events {
            let source_key = gemini_source_key(&path, event.index, &event.text);
            if event.is_user {
                if !runtime.emitted_output_sources.insert(source_key) {
                    continue;
                }
                saw_user_event = true;
                let normalized = normalize_history_text(&event.text);
                let binding = match take_matching_pending_input(
                    &mut runtime.pending_inputs,
                    &normalized,
                    event.index as u64,
                ) {
                    Some(occurrence) => TurnBinding::Bound {
                        turn_id: occurrence.turn_id,
                    },
                    None if runtime.adopt_mode => TurnBinding::Local {
                        user_text: Some(event.text),
                    },
                    None => TurnBinding::Unattributed {
                        reason: "gemini user event did not match a submitted turn".to_string(),
                    },
                };
                runtime.active_bindings.push_back(binding);
                continue;
            }
            if !event.is_assistant || event.text.trim().is_empty() {
                continue;
            }
            if runtime.emitted_output_sources.contains(&source_key) {
                runtime.active_bindings.pop_front();
                continue;
            }
            let binding = match runtime.active_bindings.pop_front() {
                Some(binding) => Some(binding),
                None if runtime.adopt_mode => Some(TurnBinding::Local { user_text: None }),
                None if !saw_user_event => None,
                None => Some(TurnBinding::Unattributed {
                    reason: "gemini final had no preceding user event".to_string(),
                }),
            };
            if let Some(binding) = binding {
                runtime.emitted_output_sources.insert(source_key.clone());
                result.completed_outputs.push(completed_output_for_binding(
                    event.text, binding, source_key,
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
            result.final_output_kind = Some(FinalOutputKind::Bridge);
        }
        result.prompt_ready = !result.completed_outputs.is_empty() || result.final_output.is_some();

        Ok(result)
    }
}

impl GeminiState {
    async fn submit_input(
        &mut self,
        backend: &dyn SessionBackend,
        content: &str,
        context: Option<&TurnInputContext>,
    ) -> Result<SubmitResult> {
        let base_path = current_gemini_transcript_path().or_else(latest_gemini_transcript_path);
        let base_size = base_path
            .as_ref()
            .map(|path| file_size(path.as_path()))
            .unwrap_or_default();
        let base_count = base_path
            .as_ref()
            .map(|path| gemini_message_count(path).unwrap_or(0))
            .unwrap_or(0);
        let baseline_sources = base_path
            .as_ref()
            .map(|path| gemini_existing_source_keys(path))
            .unwrap_or_default();

        let mut confirm = || -> Result<bool> {
            let Some(path) =
                current_gemini_transcript_path().or_else(latest_gemini_transcript_path)
            else {
                return Ok(false);
            };
            gemini_submit_confirmed(&path, base_size, content)
        };
        let confirmed = if let Some(res) = backend.send_message_atomic(content).await {
            res?;
            let _ = crate::adapter::confirm_submit_poll_only(&mut confirm).await?;
            true
        } else {
            backend.send_text(content).await?;
            tokio::time::sleep(Duration::from_millis(200)).await;
            backend.send_enter().await?;
            let mut ok = confirm_submit_loop(backend, &mut confirm).await?;
            if !ok {
                ok = confirm()?;
            }
            ok
        };

        if confirmed {
            if let Some(context) = context {
                let mut runtime = gemini_runtime().lock().expect("gemini runtime poisoned");
                runtime.emitted_output_sources.extend(baseline_sources);
                push_pending_input(
                    &mut runtime.pending_inputs,
                    PendingInputOccurrence {
                        turn_id: context.turn_id.clone(),
                        normalized_text: normalize_history_text(content),
                        boundary: Some(base_count),
                    },
                );
                // Reprocess the rewritten transcript from the start; baseline
                // source keys suppress the pre-existing messages.
                runtime.transcript_offset = 0;
            }
            if let Some(path) =
                current_gemini_transcript_path().or_else(latest_gemini_transcript_path)
            {
                if context.is_none() {
                    update_runtime_for_path(&path);
                } else {
                    let mut runtime = gemini_runtime().lock().expect("gemini runtime poisoned");
                    runtime.transcript_path = Some(path);
                }
            }
            return Ok(SubmitResult {
                submitted: true,
                cli_session_id: runtime_snapshot().cli_session_id,
                ..Default::default()
            });
        }

        Ok(SubmitResult {
            submitted: false,
            cli_session_id: runtime_snapshot().cli_session_id,
            failure_reason: Some("Gemini transcript did not confirm submit".to_string()),
        })
    }
}

#[derive(Debug, Clone, Default)]
struct GeminiTranscriptSnapshot {
    cli_session_id: Option<String>,
    events: Vec<GeminiTranscriptEvent>,
}

#[derive(Debug, Clone)]
struct GeminiTranscriptEvent {
    index: usize,
    is_user: bool,
    is_assistant: bool,
    text: String,
}

fn parse_gemini_transcript(raw: &str) -> Result<GeminiTranscriptSnapshot> {
    let value: Value = serde_json::from_str(raw)
        .with_context(|| "failed to parse Gemini transcript JSON".to_string())?;
    let mut cli_session_id = session_id_from_value(&value);
    let messages = gemini_message_values(&value);
    let mut events = Vec::new();

    for (index, message) in messages.into_iter().enumerate() {
        if let Some(message_session_id) = session_id_from_value(message) {
            cli_session_id = Some(message_session_id);
        }
        let Some(text) = gemini_message_text(message) else {
            continue;
        };
        if text.trim().is_empty() {
            continue;
        }
        events.push(GeminiTranscriptEvent {
            index,
            is_user: is_gemini_user_message(message),
            is_assistant: is_gemini_assistant_message(message),
            text,
        });
    }

    Ok(GeminiTranscriptSnapshot {
        cli_session_id,
        events,
    })
}

fn gemini_source_key(path: &Path, index: usize, text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    let mut hex = String::with_capacity(16);
    for byte in digest.iter().take(8) {
        let _ = write!(hex, "{byte:02x}");
    }
    format!("gemini:{}:{index}:{hex}", path.display())
}

fn gemini_message_count(path: &Path) -> Result<u64> {
    let raw = std::fs::read_to_string(path)?;
    let value: Value = serde_json::from_str(&raw)?;
    Ok(gemini_message_values(&value).len() as u64)
}

fn gemini_existing_source_keys(path: &Path) -> Vec<String> {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    let Ok(snapshot) = parse_gemini_transcript(&raw) else {
        return Vec::new();
    };
    snapshot
        .events
        .into_iter()
        .map(|event| gemini_source_key(path, event.index, &event.text))
        .collect()
}

fn session_id_from_value(value: &Value) -> Option<String> {
    if let Some(session_id) = value.get("sessionId").and_then(Value::as_str) {
        return Some(session_id.to_string());
    }
    if let Some(session_id) = value.get("session_id").and_then(Value::as_str) {
        return Some(session_id.to_string());
    }
    if let Some(session_id) = value.get("conversationId").and_then(Value::as_str) {
        return Some(session_id.to_string());
    }
    if let Some(session_id) = value.get("conversation_id").and_then(Value::as_str) {
        return Some(session_id.to_string());
    }
    if let Some(session_id) = value.get("id").and_then(Value::as_str) {
        return Some(session_id.to_string());
    }
    None
}

fn gemini_message_values(value: &Value) -> Vec<&Value> {
    if let Some(messages) = value.get("context").and_then(Value::as_array) {
        return messages.iter().collect();
    }
    if let Some(messages) = value.get("messages").and_then(Value::as_array) {
        return messages.iter().collect();
    }
    if let Some(messages) = value.pointer("/data/messages").and_then(Value::as_array) {
        return messages.iter().collect();
    }
    if let Some(messages) = value.as_array() {
        return messages.iter().collect();
    }
    if let Some(messages) = value.get("history").and_then(Value::as_array) {
        return messages.iter().collect();
    }
    Vec::new()
}

fn is_gemini_assistant_message(message: &Value) -> bool {
    let role = message
        .get("role")
        .or_else(|| message.get("author"))
        .or_else(|| message.get("sender"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();
    matches!(
        role.as_str(),
        "assistant" | "model" | "assistant_final" | "ai" | "bot"
    )
}

fn is_gemini_user_message(message: &Value) -> bool {
    let role = message
        .get("role")
        .or_else(|| message.get("author"))
        .or_else(|| message.get("sender"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();
    matches!(role.as_str(), "user" | "human" | "prompt")
}

fn gemini_message_text(value: &Value) -> Option<String> {
    let mut text = value
        .get("text")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .or_else(|| {
            value
                .get("display")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })
        .or_else(|| {
            value
                .get("result")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })
        .or_else(|| {
            value
                .get("content")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })
        .or_else(|| {
            value
                .get("answer")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })
        .or_else(|| value.get("message").and_then(gemini_message_text));

    if text.is_none()
        && let Some(parts) = value.get("parts").and_then(Value::as_array)
    {
        let mut out = String::new();
        for part in parts {
            if let Some(piece) = gemini_message_text(part) {
                out.push_str(&piece);
            } else if let Some(piece) = part.as_str() {
                out.push_str(piece);
            }
        }
        if !out.is_empty() {
            text = Some(out);
        }
    }

    if text.is_none()
        && let Some(content) = value.get("content")
        && let Some(piece) = gemini_message_text(content)
    {
        text = Some(piece);
    }

    text
}

fn gemini_submit_confirmed(path: &Path, from_byte: u64, expected_text: &str) -> Result<bool> {
    if !path.exists() {
        return Ok(false);
    }
    let size = file_size(path);
    if size <= from_byte {
        return Ok(false);
    }
    let transcript = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read Gemini transcript {}", path.display()))?;
    let value: Value = serde_json::from_str(&transcript)
        .with_context(|| "failed to parse Gemini transcript JSON".to_string())?;
    let expected = normalize_history_text(expected_text);
    for message in gemini_message_values(&value) {
        if !is_gemini_user_message(message) {
            continue;
        }
        if let Some(text) = gemini_message_text(message)
            && normalize_history_text(&text) == expected
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn latest_gemini_transcript_path() -> Option<PathBuf> {
    let root = gemini_tmp_root();
    let mut best: Option<(PathBuf, SystemTime, u64)> = None;
    walk_gemini_transcripts(&root, &mut |path| {
        let Ok(meta) = path.metadata() else {
            return;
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
            best = Some((path.to_path_buf(), modified, size));
        }
    });
    best.map(|(path, _, _)| path)
}

fn current_gemini_transcript_path() -> Option<PathBuf> {
    gemini_runtime()
        .lock()
        .ok()
        .and_then(|runtime| runtime.transcript_path.clone())
        .filter(|path| path.exists())
}

fn update_runtime_for_path(path: &Path) {
    if let Ok(mut runtime) = gemini_runtime().lock() {
        runtime.transcript_path = Some(path.to_path_buf());
        runtime.transcript_offset = file_size(path);
        if runtime.cli_session_id.is_none() {
            runtime.cli_session_id = session_id_from_path(path);
        }
    }
}

fn runtime_snapshot() -> GeminiRuntimeState {
    gemini_runtime()
        .lock()
        .map(|runtime| runtime.clone())
        .unwrap_or_default()
}

fn session_id_from_path(path: &Path) -> Option<String> {
    path.file_stem()
        .and_then(|stem| stem.to_str())
        .map(ToOwned::to_owned)
}

fn walk_gemini_transcripts(dir: &Path, visit: &mut dyn FnMut(&Path)) {
    let Ok(entries) = read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_dir() {
            walk_gemini_transcripts(&path, visit);
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with("session-") && name.ends_with(".json") {
            visit(&path);
        }
    }
}

fn file_size(path: &Path) -> u64 {
    std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0)
}

#[cfg(test)]
#[allow(clippy::await_holding_lock)]
mod tests {
    use super::*;
    use crate::adapter::test_support::{home_test_lock, set_home, temp_home, test_init};
    use async_trait::async_trait;
    use std::fs;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct RecordingBackend {
        transcript_path: PathBuf,
        buffer: Arc<Mutex<String>>,
        calls: Arc<Mutex<Vec<String>>>,
        append_on_enter: bool,
        final_text: Option<String>,
    }

    impl RecordingBackend {
        fn new(
            transcript_path: PathBuf,
            append_on_enter: bool,
            final_text: Option<String>,
        ) -> Self {
            Self {
                transcript_path,
                buffer: Arc::new(Mutex::new(String::new())),
                calls: Arc::new(Mutex::new(Vec::new())),
                append_on_enter,
                final_text,
            }
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl SessionBackend for RecordingBackend {
        async fn spawn(
            &self,
            _bin: &str,
            _args: &[String],
            _opts: crate::backend::SpawnOpts,
        ) -> Result<()> {
            Ok(())
        }

        async fn send_text(&self, text: &str) -> Result<()> {
            self.calls.lock().unwrap().push(format!("text:{text}"));
            self.buffer.lock().unwrap().push_str(text);
            Ok(())
        }

        async fn send_enter(&self) -> Result<()> {
            self.calls.lock().unwrap().push("enter".to_string());
            if self.append_on_enter {
                let content = {
                    let mut buffer = self.buffer.lock().unwrap();
                    let content = buffer.clone();
                    buffer.clear();
                    content
                };
                if !content.is_empty() {
                    let transcript = serde_json::json!({
                        "context": [
                            {"role": "user", "parts": [{"text": content}]},
                            {"role": "model", "parts": [{"text": self.final_text.clone().unwrap_or_else(|| "Gemini reply".to_string())}]},
                        ]
                    });
                    fs::write(
                        &self.transcript_path,
                        serde_json::to_vec_pretty(&transcript)?,
                    )
                    .context("failed to append Gemini transcript")?;
                }
            }
            Ok(())
        }

        async fn send_special_keys(&self, _keys: &[String]) -> Result<()> {
            Ok(())
        }

        async fn paste_text(&self, text: &str) -> Result<()> {
            self.send_text(text).await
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
            Ok(String::new())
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
            let (_tx, rx) = tokio::sync::broadcast::channel(1);
            rx
        }
    }

    fn session_path(home: &Path) -> PathBuf {
        home.join(".gemini")
            .join("tmp")
            .join("project-1")
            .join("chats")
            .join("session-abc.json")
    }

    fn write_session(path: &Path, value: &Value) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
    }

    fn seed_pending(turn_id: &str, text: &str) {
        gemini_runtime()
            .lock()
            .expect("gemini runtime")
            .pending_inputs
            .push_back(PendingInputOccurrence {
                turn_id: turn_id.to_string(),
                normalized_text: normalize_history_text(text),
                boundary: Some(0),
            });
    }

    #[test]
    fn poll_reads_final_output_from_gemini_session() {
        let _lock = home_test_lock().lock().expect("home lock");
        let home = temp_home("beam-gemini");
        let _guard = set_home(&home);
        let transcript = session_path(&home);
        let value = serde_json::json!({
            "context": [
                {"role": "user", "parts": [{"text": "hello"}]},
                {"role": "model", "parts": [{"text": "Gemini final reply"}]},
            ]
        });
        write_session(&transcript, &value);
        let mut state = state_from_init(&test_init("gemini"));
        seed_pending("turn-a", "hello");

        let result = state.poll().expect("poll");
        assert_eq!(result.completed_outputs.len(), 1);
        assert_eq!(result.completed_outputs[0].content, "Gemini final reply");
        assert!(matches!(
            &result.completed_outputs[0].attribution,
            crate::adapter::OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-a"
        ));
        assert!(result.prompt_ready);
    }

    #[test]
    fn queued_identical_inputs_bind_in_occurrence_order() {
        let _lock = home_test_lock().lock().expect("home lock");
        let home = temp_home("beam-gemini-order");
        let _guard = set_home(&home);
        let transcript = session_path(&home);
        write_session(
            &transcript,
            &serde_json::json!({
                "context": [
                    {"role": "user", "parts": [{"text": "same ask"}]},
                    {"role": "model", "parts": [{"text": "same answer"}]},
                    {"role": "user", "parts": [{"text": "same ask"}]},
                    {"role": "model", "parts": [{"text": "same answer"}]},
                ]
            }),
        );
        let mut state = state_from_init(&test_init("gemini"));
        seed_pending("turn-a", "same ask");
        seed_pending("turn-b", "same ask");

        let result = state.poll().expect("poll");
        assert_eq!(result.completed_outputs.len(), 2);
        assert_eq!(result.completed_outputs[0].content, "same answer");
        assert_eq!(result.completed_outputs[1].content, "same answer");
        assert!(matches!(
            &result.completed_outputs[0].attribution,
            crate::adapter::OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-a"
        ));
        assert!(matches!(
            &result.completed_outputs[1].attribution,
            crate::adapter::OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-b"
        ));
    }

    #[test]
    fn replayed_message_source_is_suppressed() {
        let _lock = home_test_lock().lock().expect("home lock");
        let home = temp_home("beam-gemini-replay");
        let _guard = set_home(&home);
        let transcript = session_path(&home);
        write_session(
            &transcript,
            &serde_json::json!({
                "context": [
                    {"role": "user", "parts": [{"text": "ask"}]},
                    {"role": "model", "parts": [{"text": "answer"}]},
                ]
            }),
        );
        let mut state = state_from_init(&test_init("gemini"));
        seed_pending("turn-a", "ask");

        assert_eq!(state.poll().expect("first poll").completed_outputs.len(), 1);
        gemini_runtime()
            .lock()
            .expect("gemini runtime")
            .transcript_offset = 0;
        assert!(
            state
                .poll()
                .expect("replay poll")
                .completed_outputs
                .is_empty()
        );
    }

    #[test]
    fn adopted_unmatched_user_event_stays_local() {
        let _lock = home_test_lock().lock().expect("home lock");
        let home = temp_home("beam-gemini-adopt");
        let _guard = set_home(&home);
        let transcript = session_path(&home);
        write_session(
            &transcript,
            &serde_json::json!({
                "context": [
                    {"role": "user", "parts": [{"text": "local ask"}]},
                    {"role": "model", "parts": [{"text": "local answer"}]},
                ]
            }),
        );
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
                cli_id: Some("gemini".to_string()),
                cwd: ".".to_string(),
                pane_cols: None,
                pane_rows: None,
            }),
            ..test_init("gemini")
        };
        let mut state = state_from_init(&init);

        let result = state.poll().expect("poll");
        assert_eq!(result.completed_outputs.len(), 1);
        assert!(matches!(
            &result.completed_outputs[0].attribution,
            crate::adapter::OutputAttribution::Local { .. }
        ));
        assert_eq!(
            result.completed_outputs[0].user_text.as_deref(),
            Some("local ask")
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn context_write_binds_following_assistant_final() {
        let _lock = home_test_lock().lock().expect("home lock");
        let home = temp_home("beam-gemini-context");
        let _guard = set_home(&home);
        let transcript = session_path(&home);
        write_session(&transcript, &serde_json::json!({ "context": [] }));
        let mut state = state_from_init(&test_init("gemini"));
        let backend = RecordingBackend::new(
            transcript.clone(),
            true,
            Some("Gemini bound reply".to_string()),
        );
        let context = TurnInputContext {
            turn_id: "turn-a".to_string(),
            context_path: None,
        };

        let submit = state
            .write_input_with_context(&backend, "hello gemini", &context)
            .await
            .expect("context write");
        assert!(submit.submitted);
        assert_eq!(
            gemini_runtime()
                .lock()
                .expect("gemini runtime")
                .pending_inputs
                .len(),
            1
        );

        let poll = state.poll().expect("poll");
        assert_eq!(poll.completed_outputs.len(), 1);
        assert_eq!(poll.completed_outputs[0].content, "Gemini bound reply");
        assert!(matches!(
            &poll.completed_outputs[0].attribution,
            crate::adapter::OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-a"
        ));

        let submit = state
            .write_input(&backend, "legacy gemini")
            .await
            .expect("legacy write");
        assert!(submit.submitted);
        assert!(
            gemini_runtime()
                .lock()
                .expect("gemini runtime")
                .pending_inputs
                .is_empty()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn write_input_confirms_submit_when_transcript_records_prompt() {
        let _lock = home_test_lock().lock().expect("home lock");
        let home = temp_home("beam-gemini");
        let _guard = set_home(&home);
        let transcript = session_path(&home);
        write_session(&transcript, &serde_json::json!({ "context": [] }));
        let mut state = state_from_init(&test_init("gemini"));
        let backend = RecordingBackend::new(
            transcript.clone(),
            true,
            Some("Gemini final reply".to_string()),
        );

        let result = state
            .write_input(&backend, "hello gemini")
            .await
            .expect("write input");
        assert!(result.submitted);
        assert!(backend.calls().iter().any(|call| call == "enter"));
        assert_eq!(result.failure_reason, None);
    }
}
