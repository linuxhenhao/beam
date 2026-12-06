use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};

use super::*;
use crate::adapter::OutputAttribution;

fn temp_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "beam-codex-submit-{}-{}",
        name,
        uuid::Uuid::new_v4()
    ))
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
        resume_mode: false,
        adopt_restored_from_metadata: false,
        adopt_preamble_emitted: false,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
        unconfirmed_submit: None,
        saw_final_answer_phase: false,
    }
}

fn pending(turn_id: &str, text: &str, boundary: Option<u64>) -> PendingInputOccurrence {
    PendingInputOccurrence {
        turn_id: turn_id.to_string(),
        normalized_text: crate::adapter::normalize_history_text(text),
        boundary,
    }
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
        reason.contains("Traex submit was not confirmed"),
        "unexpected failure reason: {reason}"
    );
    let _ = std::fs::remove_dir_all(home);
}

/// First-prompt bootstrap: Enter clears the visible draft several seconds
/// before codex appends the submit to `history.jsonl`. The worker must not
/// report "did not accept the input" for that window, and the turn must still
/// be registered for transcript attribution.
struct LaggingHistoryBackend {
    draft: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait::async_trait]
impl crate::backend::SessionBackend for LaggingHistoryBackend {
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
        self.draft.store(false, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    async fn send_special_keys(&self, _keys: &[String]) -> anyhow::Result<()> {
        Ok(())
    }
    async fn paste_text(&self, _text: &str) -> anyhow::Result<()> {
        self.draft.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    async fn write_raw(&self, _text: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn raw_input(&self, _text: &str) -> anyhow::Result<()> {
        Ok(())
    }
    async fn capture_viewport(&self) -> anyhow::Result<String> {
        if self.draft.load(std::sync::atomic::Ordering::SeqCst) {
            Ok("› hello traex\n  deepseek-v4-flash\n".to_string())
        } else {
            Ok("› \n  deepseek-v4-flash\n".to_string())
        }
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
async fn composer_accepted_submit_is_not_reported_as_failure_when_history_lags() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    let home = temp_path("codex-lagging-history");
    let history_path = home.join("history.jsonl");
    let init = crate::adapter::test_support::test_init("codex");
    let mut state = create_state_with_paths(&init, history_path, home.join("home"));
    let backend = LaggingHistoryBackend {
        draft: Arc::new(AtomicBool::new(false)),
    };
    let context = TurnInputContext {
        turn_id: "turn-bootstrap".to_string(),
        context_path: None,
    };

    let submit = state
        .write_input_with_context(&backend, "hello codex", &context)
        .await
        .expect("write_input_with_context");

    assert!(
        submit.submitted,
        "a composer-cleared submit must not be reported as a failure: {:?}",
        submit.failure_reason
    );
    assert!(
        submit.failure_reason.is_none(),
        "no failure reason for an accepted submit: {:?}",
        submit.failure_reason
    );
    assert_eq!(state.pending_inputs.len(), 1);
    assert_eq!(state.pending_inputs[0].turn_id, "turn-bootstrap");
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

#[tokio::test]
async fn deferred_recheck_confirms_a_late_history_append() {
    let history_path = temp_path("codex-recheck").with_extension("jsonl");
    std::fs::write(
        &history_path,
        "{\"text\":\"older\",\"session_id\":\"s0\"}\n",
    )
    .unwrap();
    let init = crate::adapter::test_support::test_init("codex");
    let mut state = create_state_with_paths(&init, history_path.clone(), temp_path("home"));
    let boundary = capture_history_boundary(&history_path).unwrap();
    state
        .pending_inputs
        .push_back(pending("turn-late", "late ask", Some(0)));
    state.unconfirmed_submit = Some(UnconfirmedSubmit {
        turn_id: "turn-late".to_string(),
        content: "late ask".to_string(),
        history_boundary: boundary,
        transcript_confirmed: false,
    });

    // Codex appends the submit several seconds after the composer accepted it.
    std::fs::write(
        &history_path,
        concat!(
            "{\"text\":\"older\",\"session_id\":\"s0\"}\n",
            "{\"text\":\"late ask\",\"session_id\":\"s1\"}\n"
        ),
    )
    .unwrap();

    let found = state
        .recheck_submit("late ask", "turn-late")
        .await
        .expect("recheck");
    assert_eq!(
        found,
        crate::adapter::SubmitRecheck::Confirmed {
            cli_session_id: Some("s1".to_string())
        }
    );
    assert_eq!(state.cli_session_id.as_deref(), Some("s1"));
    assert_eq!(
        state.pending_inputs.len(),
        1,
        "a confirmed late submit keeps its attribution occurrence"
    );
    let _ = std::fs::remove_file(history_path);
}

#[tokio::test]
async fn deferred_recheck_drops_pending_input_when_history_never_arrives() {
    let history_path = temp_path("codex-recheck-missing").with_extension("jsonl");
    std::fs::write(
        &history_path,
        "{\"text\":\"older\",\"session_id\":\"s0\"}\n",
    )
    .unwrap();
    let init = crate::adapter::test_support::test_init("codex");
    let mut state = create_state_with_paths(&init, history_path.clone(), temp_path("home"));
    let boundary = capture_history_boundary(&history_path).unwrap();
    state
        .pending_inputs
        .push_back(pending("turn-missing", "never arrived", Some(0)));
    state.unconfirmed_submit = Some(UnconfirmedSubmit {
        turn_id: "turn-missing".to_string(),
        content: "never arrived".to_string(),
        history_boundary: boundary,
        transcript_confirmed: false,
    });

    let found = state
        .recheck_submit("never arrived", "turn-missing")
        .await
        .expect("recheck");
    assert_eq!(found, crate::adapter::SubmitRecheck::Unconfirmed);
    assert!(
        state.pending_inputs.is_empty(),
        "an input that never reached the CLI must not keep a stale binding"
    );
    let _ = std::fs::remove_file(history_path);
}

#[tokio::test]
async fn deferred_recheck_accepts_transcript_proof_without_history() {
    let history_path = temp_path("codex-recheck-transcript").with_extension("jsonl");
    std::fs::write(
        &history_path,
        "{\"text\":\"older\",\"session_id\":\"s0\"}\n",
    )
    .unwrap();
    let init = crate::adapter::test_support::test_init("codex");
    let mut state = create_state_with_paths(&init, history_path.clone(), temp_path("home"));
    let boundary = capture_history_boundary(&history_path).unwrap();
    state.unconfirmed_submit = Some(UnconfirmedSubmit {
        turn_id: "turn-proof".to_string(),
        content: "transcript ask".to_string(),
        history_boundary: boundary,
        transcript_confirmed: true,
    });

    let found = state
        .recheck_submit("transcript ask", "turn-proof")
        .await
        .expect("recheck");
    assert_eq!(
        found,
        crate::adapter::SubmitRecheck::Confirmed {
            cli_session_id: None
        },
        "the rollout user record alone proves the CLI consumed the input"
    );
    assert!(state.pending_inputs.is_empty());
    let _ = std::fs::remove_file(history_path);
}

#[test]
fn task_complete_emits_when_the_rollout_has_no_final_answer_phase() {
    // Newer Codex versions (observed >= 0.146) dropped
    // `phase: "final_answer"`; `task_complete` is then the only safe terminal.
    let path = temp_path("codex-task-complete.jsonl");
    let mut state = managed_state(&path);
    state.pending_inputs = VecDeque::from([pending("turn-tc", "ask", Some(0))]);
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"ask\"}]}}\n",
            "{\"type\":\"event_msg\",\"payload\":{\"type\":\"task_complete\",\"last_agent_message\":\"done\",\"turn_id\":\"native-1\"}}\n",
        ),
    )
    .unwrap();

    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 1);
    assert_eq!(result.completed_outputs[0].content, "done");
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-tc"
    ));
    assert!(result.prompt_ready);
    let _ = std::fs::remove_file(path);
}

#[test]
fn task_complete_does_not_duplicate_a_final_answer_item() {
    // With the legacy phase tag both representations of the answer are
    // present; the assistant item stays authoritative and task_complete is
    // ignored, so the turn emits exactly once.
    let path = temp_path("codex-task-complete-dedup.jsonl");
    let mut state = managed_state(&path);
    state.pending_inputs = VecDeque::from([pending("turn-tc", "ask", Some(0))]);
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"done\"}]}}\n",
            "{\"type\":\"event_msg\",\"payload\":{\"type\":\"task_complete\",\"last_agent_message\":\"done\",\"turn_id\":\"native-1\"}}\n",
        ),
    )
    .unwrap();

    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 1);
    assert_eq!(result.completed_outputs[0].content, "done");
    let _ = std::fs::remove_file(path);
}

#[test]
fn history_session_id_is_owned_only_by_an_open_rollout() {
    let mut owned = HashSet::new();
    owned.insert("abc".to_string());
    let owned = Some(owned);
    assert!(codex_history_sid_is_owned("ABC", &owned));
    assert!(!codex_history_sid_is_owned("foreign", &owned));
    assert!(!codex_history_sid_is_owned("abc", &None));
    assert!(!codex_history_sid_is_owned("abc", &Some(HashSet::new())));
}

#[test]
#[cfg(unix)]
fn rollout_sid_set_reads_every_open_rollout_of_a_pid_fd_dir() {
    let tmp = temp_path("rollout-sid-set");
    let sessions_dir = tmp.join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let first = sessions_dir.join("rollout-20260603-019c6e27-e55b-73d1-87d8-4e01f1f75043.jsonl");
    let second = sessions_dir.join("rollout-20260603-01a24a88-14bc-79f3-851e-74780d1b2bad.jsonl");
    let unrelated = tmp.join("notes.jsonl");
    std::fs::write(&first, "{}").unwrap();
    std::fs::write(&second, "{}").unwrap();
    std::fs::write(&unrelated, "{}").unwrap();
    let fd_dir = tmp.join("fd");
    std::fs::create_dir_all(&fd_dir).unwrap();
    std::os::unix::fs::symlink(&first, fd_dir.join("3")).unwrap();
    std::os::unix::fs::symlink(&second, fd_dir.join("4")).unwrap();
    std::os::unix::fs::symlink(&unrelated, fd_dir.join("5")).unwrap();

    let set = codex_rollout_sid_set_by_fd_dir(&fd_dir, &sessions_dir).expect("fd set");
    assert!(set.contains("019c6e27-e55b-73d1-87d8-4e01f1f75043"));
    assert!(set.contains("01a24a88-14bc-79f3-851e-74780d1b2bad"));
    assert_eq!(set.len(), 2);
    let _ = std::fs::remove_dir_all(tmp);
}

#[test]
fn managed_poll_skips_initial_context_user_event() {
    // Codex records its AGENTS/environment bootstrap as a role=user message.
    // Treating that as a turn queues an unattributed binding ahead of the real
    // one, so the first final answer is bound to the bootstrap and dropped.
    let path = temp_path("codex-initial-context.jsonl");
    let mut state = managed_state(&path);
    state.pending_inputs = VecDeque::from([pending("turn-real", "real ask", Some(0))]);
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"# AGENTS.md instructions\\n\\n<environment_context>…\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"real ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"real answer\"}]}}\n",
        ),
    )
    .unwrap();

    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 1);
    assert_eq!(result.completed_outputs[0].content, "real answer");
    assert!(
        matches!(
            &result.completed_outputs[0].attribution,
            OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-real"
        ),
        "first answer must bind to the real turn, not the bootstrap context: {:?}",
        result.completed_outputs[0].attribution
    );
    assert!(state.active_bindings.is_empty());
    let _ = std::fs::remove_file(path);
}
