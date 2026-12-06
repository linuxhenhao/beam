#[cfg(test)]
use super::*;
use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};

use crate::adapter::OutputAttribution;
use beam_core::FinalOutputKind;
use beam_core::TurnOrigin;

fn temp_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("beam-codex-{}-{}", name, uuid::Uuid::new_v4()))
}

#[test]
fn rollout_path_extracts_session_id() {
    let path = "/tmp/rollout-20260603-019c6e27-e55b-73d1-87d8-4e01f1f75043.jsonl";
    assert_eq!(
        codex_session_id_from_rollout_path(path).as_deref(),
        Some("019c6e27-e55b-73d1-87d8-4e01f1f75043")
    );
}

#[test]
fn history_match_finds_submitted_text() {
    let path = temp_path("history.jsonl");
    std::fs::write(
        &path,
        concat!(
            "{\"text\":\"older\",\"session_id\":\"s0\"}\n",
            "{\"text\":\"hello\\nworld\",\"session_id\":\"s1\"}\n"
        ),
    )
    .unwrap();
    let found = codex_history_match(&path, &HistoryBoundary::Byte(0), "hello\r\nworld").unwrap();
    assert_eq!(found.as_deref(), Some("s1"));
    let _ = std::fs::remove_file(path);
}

#[test]
fn history_match_supports_json_document() {
    let path = temp_path("history.json");
    std::fs::write(&path, r#"[{"sessionId":"s0","message":"hello\nworld"}]"#).unwrap();
    let boundary = capture_history_boundary(&path).unwrap();
    std::fs::write(
            &path,
            r#"[{"sessionId":"s0","message":"hello\nworld"},{"sessionId":"s1","message":"hello\nworld"}]"#,
        )
        .unwrap();
    let found = codex_history_match(&path, &boundary, "hello\r\nworld").unwrap();
    assert_eq!(found.as_deref(), Some("s1"));
    let _ = std::fs::remove_file(path);
}

#[test]
fn history_match_ignores_stale_json_document_entry() {
    let path = temp_path("history.json");
    std::fs::write(&path, r#"[{"sessionId":"s0","message":"continue"}]"#).unwrap();
    let boundary = capture_history_boundary(&path).unwrap();
    let found = codex_history_match(&path, &boundary, "continue").unwrap();
    assert_eq!(found, None);
    let _ = std::fs::remove_file(path);
}

#[test]
fn missing_json_history_uses_an_empty_document_boundary() {
    let path = temp_path("history").with_extension("json");
    let boundary = capture_history_boundary(&path).unwrap();
    std::fs::write(&path, r#"[{"sessionId":"s1","message":"hello"}]"#).unwrap();
    let found = codex_history_match(&path, &boundary, "hello").unwrap();
    assert_eq!(found.as_deref(), Some("s1"));
    let _ = std::fs::remove_file(path);
}

#[test]
fn traex_uses_its_rollout_home() {
    let (history_path, home_dir) = traex_paths(Path::new("/home/tester"));
    assert_eq!(
        history_path,
        PathBuf::from("/home/tester/.trae/cli/history.jsonl")
    );
    assert_eq!(home_dir, PathBuf::from("/home/tester/.traex/cli"));
}

#[test]
fn traex_history_confirm_reads_jsonl_appends() {
    // Traex appends one JSON object per submit, so the confirm match must read
    // the JSONL delta after the captured boundary (not a whole JSON document).
    let path = temp_path("traex-history").with_extension("jsonl");
    std::fs::write(&path, "{\"text\":\"first\",\"session_id\":\"s1\"}\n").unwrap();
    let boundary = capture_history_boundary(&path).expect("boundary");

    // Nothing new yet: no match, and no accidental fallback to older entries.
    assert_eq!(
        codex_history_match(&path, &boundary, "second").unwrap(),
        None
    );

    std::fs::write(
        &path,
        concat!(
            "{\"text\":\"first\",\"session_id\":\"s1\"}\n",
            "{\"text\":\"second\",\"session_id\":\"019c6e27-e55b-73d1-87d8-4e01f1f75043\"}\n"
        ),
    )
    .unwrap();
    assert_eq!(
        codex_history_match(&path, &boundary, "second").unwrap(),
        Some("019c6e27-e55b-73d1-87d8-4e01f1f75043".to_string())
    );
    let _ = std::fs::remove_file(path);
}

#[test]
fn single_entry_jsonl_history_still_uses_byte_boundary() {
    // A fresh `.jsonl` history with exactly one line parses as a single JSON
    // value; reading it as a document would make the next submit unconfirmed.
    let path = temp_path("traex-single-entry").with_extension("jsonl");
    std::fs::write(&path, "{\"text\":\"first\",\"session_id\":\"s1\"}\n").unwrap();
    let boundary = capture_history_boundary(&path).expect("boundary");
    assert!(
        matches!(boundary, HistoryBoundary::Byte(_)),
        "jsonl history must use a byte boundary, got {boundary:?}"
    );
    std::fs::write(
        &path,
        concat!(
            "{\"text\":\"first\",\"session_id\":\"s1\"}\n",
            "{\"text\":\"second\",\"session_id\":\"s2\"}\n"
        ),
    )
    .unwrap();
    assert_eq!(
        codex_history_match(&path, &boundary, "second").unwrap(),
        Some("s2".to_string())
    );
    let _ = std::fs::remove_file(path);
}

/// Traex TUI stand-in: shows an idle composer and appends the accepted submit
/// to its JSONL history, exactly like the real CLI does on Enter.
struct TraexSubmitBackend {
    history_path: PathBuf,
    record_submit: bool,
}

#[async_trait::async_trait]
impl crate::backend::SessionBackend for TraexSubmitBackend {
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
        if !self.record_submit {
            return Ok(());
        }
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.history_path)?;
        writeln!(
            file,
            "{{\"text\":\"hello traex\",\"session_id\":\"019c6e27-e55b-73d1-87d8-4e01f1f75043\"}}"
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
        Ok("› \n  deepseek-v4-flash\n".to_string())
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

#[tokio::test]
async fn traex_write_input_confirms_from_jsonl_history() {
    let home = temp_path("traex-home");
    let history_path = home.join(".trae/cli/history.jsonl");
    std::fs::create_dir_all(history_path.parent().expect("history parent"))
        .expect("create traex history dir");
    let init = crate::adapter::test_support::test_init("traex");
    let mut state = create_state_with_paths(&init, history_path.clone(), home.join(".traex/cli"));
    let backend = TraexSubmitBackend {
        history_path: history_path.clone(),
        record_submit: true,
    };

    let submit = state
        .write_input(&backend, "hello traex")
        .await
        .expect("write_input");

    assert!(
        submit.submitted,
        "a submit present in the traex JSONL history must be confirmed: {:?}",
        submit.failure_reason
    );
    assert_eq!(
        submit.cli_session_id.as_deref(),
        Some("019c6e27-e55b-73d1-87d8-4e01f1f75043")
    );
    assert_eq!(
        state.cli_session_id.as_deref(),
        submit.cli_session_id.as_deref()
    );
    assert!(
        submit.failure_reason.is_none(),
        "a confirmed submit must not report a failure: {:?}",
        submit.failure_reason
    );
    let _ = std::fs::remove_dir_all(home);
}

#[tokio::test]
async fn traex_write_input_still_reports_failure_without_a_history_entry() {
    // The failure hint stays for input that really was not submitted: if the
    // history never records the text, the turn must not look accepted.
    let home = temp_path("traex-home-unconfirmed");
    let history_path = home.join(".trae/cli/history.jsonl");
    std::fs::create_dir_all(history_path.parent().expect("history parent"))
        .expect("create traex history dir");
    let init = crate::adapter::test_support::test_init("traex");
    let mut state = create_state_with_paths(&init, history_path.clone(), home.join(".traex/cli"));
    let backend = TraexSubmitBackend {
        history_path,
        record_submit: false,
    };

    let submit = state
        .write_input(&backend, "hello traex")
        .await
        .expect("write_input");

    assert!(!submit.submitted);
    let reason = submit.failure_reason.unwrap_or_default();
    assert!(
        reason.contains("Traex did not accept the input"),
        "unexpected failure reason: {reason}"
    );
    let _ = std::fs::remove_dir_all(home);
}

#[tokio::test]
async fn context_write_records_pending_occurrence_only_once() {
    let home = temp_path("traex-context-home");
    let history_path = home.join(".trae/cli/history.jsonl");
    std::fs::create_dir_all(history_path.parent().expect("history parent"))
        .expect("create traex history dir");
    let init = crate::adapter::test_support::test_init("traex");
    let mut state = create_state_with_paths(&init, history_path.clone(), home.join(".traex/cli"));
    let backend = TraexSubmitBackend {
        history_path,
        record_submit: true,
    };
    let context = TurnInputContext {
        turn_id: "turn-a".to_string(),
        origin: TurnOrigin::Lark,
        context_path: None,
    };

    let submit = state
        .write_input_with_context(&backend, "hello traex", &context)
        .await
        .expect("context write");
    assert!(submit.submitted);
    assert_eq!(state.pending_inputs.len(), 1);
    assert_eq!(state.pending_inputs[0].turn_id, "turn-a");

    // Legacy writes keep working but do not claim a turn binding.
    let submit = state
        .write_input(&backend, "hello traex")
        .await
        .expect("legacy write");
    assert!(submit.submitted);
    assert_eq!(state.pending_inputs.len(), 1);
    let _ = std::fs::remove_dir_all(home);
}

#[test]
fn latest_session_uses_beam_session_marker() {
    let path = temp_path("latest-history.jsonl");
    std::fs::write(
        &path,
        concat!(
            "{\"text\":\"no marker\",\"session_id\":\"s0\"}\n",
            "{\"text\":\"session beam-123 marker\",\"session_id\":\"s1\"}\n"
        ),
    )
    .unwrap();
    let found = latest_codex_session_for_beam_session(&path, "beam-123");
    assert_eq!(found.as_deref(), Some("s1"));
    let _ = std::fs::remove_file(path);
}

#[test]
fn latest_session_supports_json_document_history() {
    let path = temp_path("latest-history.json");
    std::fs::write(
            &path,
            r#"{"entries":[{"sessionId":"s0","message":"no marker"},{"sessionId":"s1","message":"session beam-123 marker"}]}"#,
        )
        .unwrap();
    let found = latest_codex_session_for_beam_session(&path, "beam-123");
    assert_eq!(found.as_deref(), Some("s1"));
    let _ = std::fs::remove_file(path);
}

#[test]
fn emits_final_output_from_rollout() {
    let path = temp_path("rollout.jsonl");
    std::fs::write(
            &path,
            concat!(
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"analysis\",\"content\":[{\"type\":\"output_text\",\"text\":\"ignore\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"done\"}]}}\n"
            ),
        )
        .unwrap();
    let mut state = CodexState {
        label: "Codex",
        home_dir: PathBuf::new(),
        history_path: PathBuf::new(),
        rollout_path: Some(path.clone()),
        cli_pid: None,
        cli_session_id: Some("sid".to_string()),
        cursor: TranscriptCursor::new(),
        adopt_mode: false,
        adopt_restored_from_metadata: false,
        adopt_preamble_emitted: false,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
    };
    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 1);
    assert_eq!(result.completed_outputs[0].content, "done");
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        OutputAttribution::Unattributed { .. }
    ));
    assert!(result.prompt_ready);
    let _ = std::fs::remove_file(path);
}

#[test]
fn adopt_emits_preamble_once_and_absorbs_history() {
    let path = temp_path("codex-adopt-rollout.jsonl");
    std::fs::write(
            &path,
            concat!(
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"ask\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer\"}]}}\n"
            ),
        )
        .unwrap();
    let mut state = CodexState {
        label: "Codex",
        home_dir: PathBuf::new(),
        history_path: PathBuf::new(),
        rollout_path: Some(path.clone()),
        cli_pid: None,
        cli_session_id: Some("sid".to_string()),
        cursor: TranscriptCursor::new(),
        adopt_mode: true,
        adopt_restored_from_metadata: false,
        adopt_preamble_emitted: false,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
    };
    let first = state.poll().unwrap();
    assert_eq!(
        first.adopt_preamble,
        Some(("ask".to_string(), "answer".to_string()))
    );
    assert!(first.completed_outputs.is_empty());
    let second = state.poll().unwrap();
    assert!(second.adopt_preamble.is_none());
    assert!(second.completed_outputs.is_empty());
    let _ = std::fs::remove_file(path);
}

#[test]
fn adopt_emits_local_turn_when_user_text_is_not_from_daemon() {
    let path = temp_path("codex-adopt-local-rollout.jsonl");
    std::fs::write(
            &path,
            concat!(
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"local ask\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"local answer\"}]}}\n"
            ),
        )
        .unwrap();
    let mut state = CodexState {
        label: "Codex",
        home_dir: PathBuf::new(),
        history_path: PathBuf::new(),
        rollout_path: Some(path.clone()),
        cli_pid: None,
        cli_session_id: Some("sid".to_string()),
        cursor: TranscriptCursor::new(),
        adopt_mode: true,
        adopt_restored_from_metadata: false,
        adopt_preamble_emitted: true,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
    };
    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 1);
    assert_eq!(result.completed_outputs[0].content, "local answer");
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        OutputAttribution::Local { .. }
    ));
    assert_eq!(
        result.completed_outputs[0].kind,
        Some(FinalOutputKind::LocalTurn)
    );
    assert_eq!(
        result.completed_outputs[0].user_text.as_deref(),
        Some("local ask")
    );
    let _ = std::fs::remove_file(path);
}

#[test]
fn adopt_keeps_remote_turn_as_bridge_output() {
    let path = temp_path("codex-adopt-remote-rollout.jsonl");
    std::fs::write(
            &path,
            concat!(
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"remote ask\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"remote answer\"}]}}\n"
            ),
        )
        .unwrap();
    let mut state = CodexState {
        label: "Codex",
        home_dir: PathBuf::new(),
        history_path: PathBuf::new(),
        rollout_path: Some(path.clone()),
        cli_pid: None,
        cli_session_id: Some("sid".to_string()),
        cursor: TranscriptCursor::new(),
        adopt_mode: true,
        adopt_restored_from_metadata: false,
        adopt_preamble_emitted: true,
        pending_inputs: VecDeque::from([PendingInputOccurrence {
            turn_id: "turn-remote".to_string(),
            normalized_text: crate::adapter::normalize_history_text("remote ask"),
            boundary: None,
        }]),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
    };
    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 1);
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-remote"
    ));
    assert_eq!(result.completed_outputs[0].kind, None);
    let _ = std::fs::remove_file(path);
}

#[test]
fn adopt_restored_absorbs_history_without_preamble() {
    let path = temp_path("codex-adopt-restored-rollout.jsonl");
    std::fs::write(
            &path,
            concat!(
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"ask\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer\"}]}}\n"
            ),
        )
        .unwrap();
    let mut state = CodexState {
        label: "Codex",
        home_dir: PathBuf::new(),
        history_path: PathBuf::new(),
        rollout_path: Some(path.clone()),
        cli_pid: None,
        cli_session_id: Some("sid".to_string()),
        cursor: TranscriptCursor::new(),
        adopt_mode: true,
        adopt_restored_from_metadata: true,
        adopt_preamble_emitted: false,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
    };
    let first = state.poll().unwrap();
    assert!(first.adopt_preamble.is_none());
    assert!(first.completed_outputs.is_empty());
    let second = state.poll().unwrap();
    assert!(second.adopt_preamble.is_none());
    assert!(second.completed_outputs.is_empty());
    let _ = std::fs::remove_file(path);
}

#[test]
fn bridge_queue_final_answer_detection_across_turns() {
    let path = temp_path("codex-bridge-queue.jsonl");
    let mut state = CodexState {
        label: "Codex",
        home_dir: PathBuf::new(),
        history_path: PathBuf::new(),
        rollout_path: Some(path.clone()),
        cli_pid: None,
        cli_session_id: Some("sid".to_string()),
        cursor: TranscriptCursor::new(),
        adopt_mode: false,
        adopt_restored_from_metadata: false,
        adopt_preamble_emitted: false,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
    };

    let empty = state.poll().unwrap();
    assert!(empty.completed_outputs.is_empty());

    std::fs::write(
            &path,
            concat!(
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"turn1\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"analysis\",\"content\":[{\"type\":\"output_text\",\"text\":\"thinking\"}]}}\n",
            ),
        )
        .unwrap();

    let partial = state.poll().unwrap();
    assert!(partial.completed_outputs.is_empty());

    std::fs::write(
            &path,
            concat!(
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"turn1\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"analysis\",\"content\":[{\"type\":\"output_text\",\"text\":\"thinking\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"turn1 result\"}]}}\n",
            ),
        )
        .unwrap();

    let done = state.poll().unwrap();
    assert_eq!(done.completed_outputs.len(), 1);
    assert_eq!(done.completed_outputs[0].content, "turn1 result");
    assert!(done.prompt_ready);

    std::fs::write(
            &path,
            concat!(
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"turn1\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"analysis\",\"content\":[{\"type\":\"output_text\",\"text\":\"thinking\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"turn1 result\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"turn2\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"turn2 result\"}]}}\n",
            ),
        )
        .unwrap();

    let second_turn = state.poll().unwrap();
    assert_eq!(second_turn.completed_outputs.len(), 1);
    assert_eq!(second_turn.completed_outputs[0].content, "turn2 result");
    assert!(second_turn.prompt_ready);

    let _ = std::fs::remove_file(path);
}

fn managed_state(path: &Path) -> CodexState {
    CodexState {
        label: "Codex",
        home_dir: PathBuf::new(),
        history_path: PathBuf::new(),
        rollout_path: Some(path.to_path_buf()),
        cli_pid: None,
        cli_session_id: Some("sid".to_string()),
        cursor: TranscriptCursor::new(),
        adopt_mode: false,
        adopt_restored_from_metadata: false,
        adopt_preamble_emitted: false,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
    }
}

fn adopt_state(path: &Path) -> CodexState {
    CodexState {
        adopt_mode: true,
        adopt_preamble_emitted: true,
        ..managed_state(path)
    }
}

fn pending(turn_id: &str, text: &str, boundary: Option<u64>) -> PendingInputOccurrence {
    PendingInputOccurrence {
        turn_id: turn_id.to_string(),
        normalized_text: crate::adapter::normalize_history_text(text),
        boundary,
    }
}

#[test]
fn queued_identical_inputs_bind_both_finals_in_one_drain() {
    let path = temp_path("codex-two-identical-turns.jsonl");
    let mut state = managed_state(&path);
    state.pending_inputs = VecDeque::from([
        pending("turn-a", "same ask", Some(0)),
        pending("turn-b", "same ask", Some(0)),
    ]);
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"same ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"same answer\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"same ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"same answer\"}]}}\n",
        ),
    )
    .unwrap();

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
    let _ = std::fs::remove_file(path);
}

#[test]
fn queued_b_input_before_a_final_does_not_steal_a_output() {
    let path = temp_path("codex-queued-steer.jsonl");
    let mut state = managed_state(&path);
    state.pending_inputs = VecDeque::from([
        pending("turn-a", "ask a", Some(0)),
        pending("turn-b", "ask b", Some(0)),
    ]);
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"ask a\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"ask b\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer a\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer b\"}]}}\n",
        ),
    )
    .unwrap();

    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 2);
    assert_eq!(result.completed_outputs[0].content, "answer a");
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-a"
    ));
    assert_eq!(result.completed_outputs[1].content, "answer b");
    assert!(matches!(
        &result.completed_outputs[1].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-b"
    ));
    let _ = std::fs::remove_file(path);
}

#[test]
fn replayed_transcript_source_is_suppressed() {
    let path = temp_path("codex-replay.jsonl");
    let mut state = managed_state(&path);
    state.pending_inputs = VecDeque::from([pending("turn-a", "ask", Some(0))]);
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer\"}]}}\n",
        ),
    )
    .unwrap();
    assert_eq!(state.poll().unwrap().completed_outputs.len(), 1);

    // Force a re-read of the same transcript occurrence, with a new turn
    // appended after it.
    state
        .pending_inputs
        .push_back(pending("turn-b", "ask b", Some(0)));
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"ask b\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer b\"}]}}\n",
        ),
    )
    .unwrap();
    state.cursor.skip_to(0);
    let replay = state.poll().unwrap();
    assert_eq!(
        replay.completed_outputs.len(),
        1,
        "the replayed A final must be suppressed while B still emits"
    );
    assert_eq!(replay.completed_outputs[0].content, "answer b");
    assert!(matches!(
        &replay.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-b"
    ));
    let _ = std::fs::remove_file(path);
}

#[test]
fn adopted_mode_binds_remote_and_keeps_local_outputs_local() {
    let path = temp_path("codex-adopt-bound-local.jsonl");
    let mut state = adopt_state(&path);
    state.pending_inputs = VecDeque::from([pending("turn-remote", "remote ask", Some(0))]);
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"remote ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"remote answer\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"local ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"local answer\"}]}}\n",
        ),
    )
    .unwrap();

    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 2);
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-remote"
    ));
    assert!(matches!(
        &result.completed_outputs[1].attribution,
        OutputAttribution::Local { .. }
    ));
    assert_eq!(
        result.completed_outputs[1].user_text.as_deref(),
        Some("local ask")
    );
    let _ = std::fs::remove_file(path);
}

// ── pid-based strong anchoring ──────────────────────────────────

#[test]
#[cfg(unix)]
fn pid_anchoring_resolves_rollout_and_session_id_from_fd_dir() {
    let tmp = temp_path("pid-anchor");
    // Create mock ~/.codex/sessions/xxx/rollout-...-uuid.jsonl
    let sessions_dir = tmp.join(".codex").join("sessions").join("abc123");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let rollout_path =
        sessions_dir.join("rollout-20260603-019c6e27-e55b-73d1-87d8-4e01f1f75043.jsonl");
    std::fs::write(&rollout_path, "{}").unwrap();

    // Create mock fd dir with a symlink pointing to the rollout
    let fd_dir = tmp.join("fake-fd");
    std::fs::create_dir_all(&fd_dir).unwrap();
    std::os::unix::fs::symlink(&rollout_path, fd_dir.join("3")).unwrap();

    let result = find_codex_rollout_by_fd_dir(&fd_dir, &tmp.join(".codex").join("sessions"));
    assert!(
        matches!(result, ResolveOutcome::Found(_)),
        "pid anchoring should find the rollout"
    );
    let (_found_path, session_id) = match result {
        ResolveOutcome::Found(v) => v,
        other => panic!("expected Found, got {:?}", other),
    };
    assert_eq!(
        session_id, "019c6e27-e55b-73d1-87d8-4e01f1f75043",
        "session_id should be extracted from rollout filename"
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
#[cfg(unix)]
fn pid_anchoring_supports_traex_sessions_root() {
    let tmp = temp_path("traex-pid-anchor");
    let sessions_dir = tmp
        .join(".traex")
        .join("cli")
        .join("sessions")
        .join("2026")
        .join("06")
        .join("11");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let rollout_path =
        sessions_dir.join("rollout-2026-06-11T10-00-00-8db7d911-96f3-4764-a310-e42ae4cb626f.jsonl");
    std::fs::write(&rollout_path, "{}").unwrap();

    let fd_dir = tmp.join("fake-fd");
    std::fs::create_dir_all(&fd_dir).unwrap();
    std::os::unix::fs::symlink(&rollout_path, fd_dir.join("3")).unwrap();

    let result =
        find_codex_rollout_by_fd_dir(&fd_dir, &tmp.join(".traex").join("cli").join("sessions"));
    let (_found_path, session_id) = match result {
        ResolveOutcome::Found(v) => v,
        other => panic!("expected Found, got {:?}", other),
    };
    assert_eq!(session_id, "8db7d911-96f3-4764-a310-e42ae4cb626f");

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn poll_with_rollout_resolved_by_pid_emits_preamble_without_cwd_fallback() {
    // Simulates what happens AFTER find_codex_rollout_by_pid resolves
    // the path: state has rollout_path and cli_session_id set from pid,
    // and adopt mode works without any cwd-based fallback.
    let path = temp_path("codex-pid-resolved.jsonl");
    std::fs::write(
            &path,
            concat!(
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"adopted ask\"}]}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"adopted answer\"}]}}\n"
            ),
        )
        .unwrap();
    let mut state = CodexState {
        label: "Codex",
        home_dir: PathBuf::new(),
        history_path: PathBuf::new(),
        rollout_path: Some(path.clone()),
        cli_pid: Some(12345),
        // cli_session_id resolved from pid — NOT from cwd/latest fallback
        cli_session_id: Some("pid-resolved-sid".to_string()),
        cursor: TranscriptCursor::new(),
        adopt_mode: true,
        adopt_restored_from_metadata: false,
        adopt_preamble_emitted: false,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
    };
    let result = state.poll().unwrap();
    assert_eq!(
        result.adopt_preamble,
        Some(("adopted ask".to_string(), "adopted answer".to_string())),
        "preamble should be emitted from pid-resolved rollout"
    );
    assert_eq!(
        result.cli_session_id.as_deref(),
        Some("pid-resolved-sid"),
        "cli_session_id should come from pid resolution"
    );
    assert!(result.completed_outputs.is_empty());
    let _ = std::fs::remove_file(path);
}

#[test]
fn pid_anchoring_session_id_from_rollout_path() {
    // Verify codex_session_id_from_rollout_path works with
    // the filename pattern that find_codex_rollout_by_pid discovers
    let path = "/home/user/.codex/sessions/proj/rollout-20260603-019c6e27-e55b-73d1-87d8-4e01f1f75043.jsonl";
    assert_eq!(
        codex_session_id_from_rollout_path(path).as_deref(),
        Some("019c6e27-e55b-73d1-87d8-4e01f1f75043")
    );
}
