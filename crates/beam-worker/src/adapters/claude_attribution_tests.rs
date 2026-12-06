use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::adapter::{OutputAttribution, PendingInputOccurrence, TurnInputContext};

use super::*;

fn state_for(path: &Path, adopt: bool) -> ClaudeState {
    ClaudeState {
        data_dir: PathBuf::new(),
        session_jsonl: path.to_path_buf(),
        cli_pid: None,
        cli_cwd: ".".to_string(),
        cli_session_id: Some("sid".to_string()),
        cursor: TranscriptCursor::new(),
        adopt_mode: adopt,
        resume_mode: false,
        adopt_restored_from_metadata: false,
        adopt_preamble_emitted: true,
        pending_inputs: VecDeque::new(),
        active: None,
        emitted_output_sources: HashSet::new(),
    }
}

fn pending(turn_id: &str, text: &str) -> PendingInputOccurrence {
    PendingInputOccurrence {
        turn_id: turn_id.to_string(),
        normalized_text: crate::adapter::normalize_history_text(text),
        boundary: Some(0),
    }
}

#[test]
fn resume_mode_skips_history_until_new_input() {
    use std::io::Write;
    let path = std::env::temp_dir().join(format!(
        "beam-claude-resume-history-{}.jsonl",
        uuid::Uuid::new_v4()
    ));
    std::fs::write(
        &path,
        concat!(
            "{\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"old ask\"}]}}\n",
            "{\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"old answer\"}]}}\n"
        ),
    )
    .unwrap();
    let mut state = state_for(&path, false);
    state.resume_mode = true;
    assert!(state.poll().unwrap().completed_outputs.is_empty());

    let boundary = crate::adapter::file_size(&path);
    state.pending_inputs.push_back(PendingInputOccurrence {
        turn_id: "turn-new".to_string(),
        normalized_text: "new ask".to_string(),
        boundary: Some(boundary),
    });
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(
        concat!(
            "{\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"new ask\"}]}}\n",
            "{\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"new answer\"}]}}\n"
        )
        .as_bytes(),
    )
    .unwrap();
    let _ = state.poll().unwrap();
    age_active_final(&mut state);
    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 1);
    assert_eq!(result.completed_outputs[0].content, "new answer");
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-new"
    ));
    let _ = std::fs::remove_file(path);
}

fn age_active_final(state: &mut ClaudeState) {
    let active = state.active.as_mut().expect("active turn");
    active.pending_since = Some(Instant::now() - Duration::from_millis(1300));
}

#[test]
fn emits_stable_assistant_text() {
    let path =
        std::env::temp_dir().join(format!("beam-claude-stable-{}.jsonl", uuid::Uuid::new_v4()));
    std::fs::write(
        &path,
        "{\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"ready\"}]}}\n",
    )
    .unwrap();
    let mut state = state_for(&path, false);
    let first = state.poll().unwrap();
    assert!(first.completed_outputs.is_empty());
    assert!(!first.prompt_ready);
    age_active_final(&mut state);
    let second = state.poll().unwrap();
    assert_eq!(second.completed_outputs.len(), 1);
    assert_eq!(second.completed_outputs[0].content, "ready");
    assert!(second.prompt_ready);
    let _ = std::fs::remove_file(path);
}

#[test]
fn queued_identical_inputs_bind_in_occurrence_order() {
    let path = std::env::temp_dir().join(format!(
        "beam-claude-identical-{}.jsonl",
        uuid::Uuid::new_v4()
    ));
    let mut state = state_for(&path, false);
    state.pending_inputs =
        VecDeque::from([pending("turn-a", "same ask"), pending("turn-b", "same ask")]);
    std::fs::write(
        &path,
        concat!(
            "{\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"same ask\"}]}}\n",
            "{\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"same answer\"}]}}\n",
            "{\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"same ask\"}]}}\n",
            "{\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"same answer\"}]}}\n",
        ),
    )
    .unwrap();

    let first = state.poll().unwrap();
    assert_eq!(first.completed_outputs.len(), 1);
    assert_eq!(first.completed_outputs[0].content, "same answer");
    assert!(matches!(
        &first.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-a"
    ));

    age_active_final(&mut state);
    let second = state.poll().unwrap();
    assert_eq!(second.completed_outputs.len(), 1);
    assert_eq!(second.completed_outputs[0].content, "same answer");
    assert!(matches!(
        &second.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-b"
    ));
    let _ = std::fs::remove_file(path);
}

#[test]
fn replayed_source_is_suppressed() {
    let path =
        std::env::temp_dir().join(format!("beam-claude-replay-{}.jsonl", uuid::Uuid::new_v4()));
    let mut state = state_for(&path, false);
    state.pending_inputs = VecDeque::from([pending("turn-a", "ask")]);
    std::fs::write(
        &path,
        concat!(
            "{\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"ask\"}]}}\n",
            "{\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"answer\"}]}}\n",
        ),
    )
    .unwrap();

    assert!(state.poll().unwrap().completed_outputs.is_empty());
    age_active_final(&mut state);
    assert_eq!(state.poll().unwrap().completed_outputs.len(), 1);

    state.cursor.skip_to(0);
    assert!(state.poll().unwrap().completed_outputs.is_empty());
    age_active_final(&mut state);
    assert!(
        state.poll().unwrap().completed_outputs.is_empty(),
        "the same transcript source must not be emitted twice"
    );
    let _ = std::fs::remove_file(path);
}

#[test]
fn adopted_mode_binds_remote_and_keeps_local_outputs_local() {
    let path = std::env::temp_dir().join(format!(
        "beam-claude-adopt-bound-{}.jsonl",
        uuid::Uuid::new_v4()
    ));
    let mut state = state_for(&path, true);
    state.pending_inputs = VecDeque::from([pending("turn-remote", "remote ask")]);
    std::fs::write(
        &path,
        concat!(
            "{\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"remote ask\"}]}}\n",
            "{\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"remote answer\"}]}}\n",
            "{\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"local ask\"}]}}\n",
            "{\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"local answer\"}]}}\n",
        ),
    )
    .unwrap();

    let first = state.poll().unwrap();
    assert_eq!(first.completed_outputs.len(), 1);
    assert!(matches!(
        &first.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-remote"
    ));

    age_active_final(&mut state);
    let second = state.poll().unwrap();
    assert_eq!(second.completed_outputs.len(), 1);
    assert!(matches!(
        &second.completed_outputs[0].attribution,
        OutputAttribution::Local { .. }
    ));
    assert_eq!(
        second.completed_outputs[0].user_text.as_deref(),
        Some("local ask")
    );
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn context_write_records_pending_occurrence() {
    let path = std::env::temp_dir().join(format!(
        "beam-claude-context-{}.jsonl",
        uuid::Uuid::new_v4()
    ));
    let mut state = state_for(&path, false);
    let backend = ClaudeSubmitBackend {
        session_jsonl: path.clone(),
    };
    let context = TurnInputContext {
        turn_id: "turn-a".to_string(),
        context_path: None,
    };

    let submit = state
        .write_input_with_context(&backend, "hello claude", &context)
        .await
        .expect("context write");
    assert!(submit.submitted);
    assert_eq!(state.pending_inputs.len(), 1);
    assert_eq!(state.pending_inputs[0].turn_id, "turn-a");

    let submit = state
        .write_input(&backend, "hello claude")
        .await
        .expect("legacy write");
    assert!(submit.submitted);
    assert_eq!(state.pending_inputs.len(), 1);
    let _ = std::fs::remove_file(path);
}

struct ClaudeSubmitBackend {
    session_jsonl: PathBuf,
}

#[async_trait::async_trait]
impl crate::backend::SessionBackend for ClaudeSubmitBackend {
    async fn spawn(
        &self,
        _bin: &str,
        _args: &[String],
        _opts: crate::backend::SpawnOpts,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    async fn send_text(&self, _text: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn send_enter(&self) -> anyhow::Result<()> {
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.session_jsonl)?;
        writeln!(
            file,
            "{{\"message\":{{\"role\":\"user\",\"content\":[{{\"type\":\"text\",\"text\":\"hello claude\"}}]}},\"operation\":\"enqueue\"}}"
        )?;
        Ok(())
    }
    async fn send_special_keys(&self, _keys: &[String]) -> anyhow::Result<()> {
        Ok(())
    }
    async fn paste_text(&self, _text: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn write_raw(&self, _text: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn raw_input(&self, _text: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn capture_viewport(&self) -> anyhow::Result<String> {
        Ok(String::new())
    }
    async fn capture_current_screen(&self) -> anyhow::Result<String> {
        self.capture_viewport().await
    }
    async fn is_alive(&self) -> anyhow::Result<bool> {
        Ok(true)
    }
    async fn child_pid(&self) -> anyhow::Result<Option<u32>> {
        Ok(None)
    }
    async fn kill(&self) -> anyhow::Result<()> {
        Ok(())
    }
    async fn destroy_session(&self) -> anyhow::Result<()> {
        Ok(())
    }
    async fn cursor_position(&self) -> anyhow::Result<Option<(u16, u16)>> {
        Ok(None)
    }
    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<String> {
        let (tx, rx) = tokio::sync::broadcast::channel(1);
        drop(tx);
        rx
    }
}
