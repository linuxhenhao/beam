#![allow(clippy::await_holding_lock)]
#[cfg(test)]
use super::*;
use crate::adapter::test_support::{home_test_lock, set_home, temp_home, test_init};
use crate::adapter::{OutputAttribution, PendingInputOccurrence};
use async_trait::async_trait;
use std::fs::{self, create_dir_all};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

fn init_for(working_dir: &str) -> InitConfig {
    InitConfig {
        working_dir: working_dir.to_string(),
        ..test_init("kimi")
    }
}

fn session_dir(home: &Path, session_id: &str) -> PathBuf {
    home.join(".kimi-code")
        .join("sessions")
        .join("wd_test_deadbeefcafe")
        .join(session_id)
}

fn wire_path(home: &Path, session_id: &str) -> PathBuf {
    session_dir(home, session_id)
        .join("agents")
        .join("main")
        .join("wire.jsonl")
}

fn write_session_index(home: &Path, session_id: &str, work_dir: &str) {
    let session_dir = session_dir(home, session_id);
    create_dir_all(&session_dir).unwrap();
    let index = home.join(".kimi-code").join("session_index.jsonl");
    let line = serde_json::json!({
        "sessionId": session_id,
        "sessionDir": session_dir.display().to_string(),
        "workDir": work_dir,
    });
    let mut content = fs::read_to_string(&index).unwrap_or_default();
    content.push_str(&format!("{}\n", line));
    fs::write(index, content).unwrap();
}

fn append_wire(path: &Path, lines: &[String]) {
    if let Some(parent) = path.parent() {
        create_dir_all(parent).unwrap();
    }
    let mut content = fs::read_to_string(path).unwrap_or_default();
    for line in lines {
        content.push_str(line);
        content.push('\n');
    }
    fs::write(path, content).unwrap();
}

fn turn_prompt_line(text: &str) -> String {
    serde_json::json!({
        "type": "turn.prompt",
        "input": [{"type": "text", "text": text}],
        "origin": {"kind": "user"},
        "time": 1,
    })
    .to_string()
}

fn step_begin_line() -> String {
    serde_json::json!({
        "type": "context.append_loop_event",
        "event": {"type": "step.begin", "uuid": "u", "turnId": "0", "step": 1},
        "time": 2,
    })
    .to_string()
}

fn text_part_line(text: &str) -> String {
    serde_json::json!({
        "type": "context.append_loop_event",
        "event": {
            "type": "content.part",
            "uuid": "u2",
            "turnId": "0",
            "step": 1,
            "part": {"type": "text", "text": text},
        },
        "time": 3,
    })
    .to_string()
}

fn step_end_line(finish_reason: &str) -> String {
    serde_json::json!({
        "type": "context.append_loop_event",
        "event": {
            "type": "step.end",
            "uuid": "u",
            "turnId": "0",
            "step": 1,
            "finishReason": finish_reason,
        },
        "time": 4,
    })
    .to_string()
}

#[derive(Clone, Default)]
struct RecordingBackend {
    wire_path: PathBuf,
    buffer: Arc<Mutex<String>>,
    append_on_enter: bool,
    calls: Arc<Mutex<Vec<String>>>,
}

impl RecordingBackend {
    fn new(wire_path: PathBuf, append_on_enter: bool) -> Self {
        Self {
            wire_path,
            buffer: Arc::new(Mutex::new(String::new())),
            append_on_enter,
            calls: Arc::new(Mutex::new(Vec::new())),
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
                append_wire(&self.wire_path, &[turn_prompt_line(&content)]);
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
        let (tx, rx) = tokio::sync::broadcast::channel(1);
        drop(tx);
        rx
    }
}

#[test]
fn build_spawn_spec_does_not_inject_yolo() {
    let init = init_for("/tmp");
    let spec = KimiState::default().build_spawn_spec(&init);
    assert_eq!(spec.bin, "kimi");
    assert!(!spec.args.iter().any(|arg| arg == "--yolo"));
    assert!(!spec.args.iter().any(|arg| arg == "--session"));
}

#[test]
fn build_spawn_spec_passes_cli_args_through() {
    let init = InitConfig {
        cli_args: vec!["--yolo".to_string()],
        ..init_for("/tmp")
    };
    let spec = KimiState::default().build_spawn_spec(&init);
    assert_eq!(spec.args, vec!["--yolo"]);
}

#[test]
fn build_spawn_spec_respects_model_and_resume() {
    let init = InitConfig {
        resume: true,
        cli_session_id: Some("session_abc".to_string()),
        model: Some("kimi-code/k3".to_string()),
        cli_args: vec!["--yolo".to_string()],
        ..init_for("/tmp")
    };
    let spec = KimiState::default().build_spawn_spec(&init);
    let session_pos = spec.args.iter().position(|arg| arg == "--session").unwrap();
    assert_eq!(spec.args[session_pos + 1], "session_abc");
    let model_pos = spec.args.iter().position(|arg| arg == "--model").unwrap();
    assert_eq!(spec.args[model_pos + 1], "kimi-code/k3");
    assert!(spec.args.iter().any(|arg| arg == "--yolo"));
}

#[test]
fn poll_emits_final_text_after_end_turn_and_dedupes() {
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let home = temp_home("beam-kimi-poll");
    let _guard = set_home(&home);
    let working_dir = "/tmp/beam-kimi-work";
    write_session_index(&home, "session_aaa", working_dir);
    let wire = wire_path(&home, "session_aaa");
    append_wire(
        &wire,
        &[
            turn_prompt_line("hello kimi"),
            step_begin_line(),
            text_part_line("Kimi final reply"),
            step_end_line("end_turn"),
        ],
    );
    let mut state = state_from_init(&init_for(working_dir));
    state.pending_inputs.push_back(PendingInputOccurrence {
        turn_id: "turn-a".to_string(),
        normalized_text: normalize_history_text("hello kimi"),
        boundary: Some(0),
    });

    let first = state.poll().expect("poll");
    assert_eq!(first.completed_outputs.len(), 1);
    assert_eq!(first.completed_outputs[0].content, "Kimi final reply");
    assert!(matches!(
        &first.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-a"
    ));
    assert!(first.prompt_ready);
    assert_eq!(first.cli_session_id.as_deref(), Some("session_aaa"));

    let second = state.poll().expect("poll again");
    assert!(second.completed_outputs.is_empty());
    assert!(!second.prompt_ready);
}

#[test]
fn poll_ignores_intermediate_tool_use_text() {
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let home = temp_home("beam-kimi-tooluse");
    let _guard = set_home(&home);
    let working_dir = "/tmp/beam-kimi-work";
    write_session_index(&home, "session_bbb", working_dir);
    let wire = wire_path(&home, "session_bbb");
    append_wire(
        &wire,
        &[
            step_begin_line(),
            text_part_line("progress note"),
            step_end_line("tool_use"),
        ],
    );
    let mut state = state_from_init(&init_for(working_dir));

    let result = state.poll().expect("poll");
    assert!(result.final_output.is_none());
    assert!(!result.prompt_ready);
}

#[test]
fn poll_recovers_after_truncation_and_re_emits() {
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let home = temp_home("beam-kimi-truncate");
    let _guard = set_home(&home);
    let working_dir = "/tmp/beam-kimi-work";
    write_session_index(&home, "session_ccc", working_dir);
    let wire = wire_path(&home, "session_ccc");
    append_wire(
        &wire,
        &[
            step_begin_line(),
            step_begin_line(),
            text_part_line("first reply"),
            step_end_line("end_turn"),
        ],
    );
    let mut state = state_from_init(&init_for(working_dir));
    let first = state.poll().expect("poll");
    assert_eq!(first.final_output.as_deref(), Some("first reply"));

    // Simulate transcript truncation (shorter than before): the same reply
    // text must be emitted again.
    fs::write(&wire, "").unwrap();
    append_wire(
        &wire,
        &[
            step_begin_line(),
            text_part_line("first reply"),
            step_end_line("end_turn"),
        ],
    );
    let second = state.poll().expect("poll after truncation");
    assert_eq!(second.final_output.as_deref(), Some("first reply"));
}

#[test]
fn queued_identical_inputs_bind_in_occurrence_order() {
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let home = temp_home("beam-kimi-attribution");
    let _guard = set_home(&home);
    let working_dir = "/tmp/beam-kimi-work";
    write_session_index(&home, "session_attr", working_dir);
    let wire = wire_path(&home, "session_attr");
    append_wire(
        &wire,
        &[
            turn_prompt_line("same ask"),
            step_begin_line(),
            text_part_line("same answer"),
            step_end_line("end_turn"),
            turn_prompt_line("same ask"),
            step_begin_line(),
            text_part_line("same answer"),
            step_end_line("end_turn"),
        ],
    );
    let mut state = state_from_init(&init_for(working_dir));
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

    let result = state.poll().expect("poll");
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
    let home = temp_home("beam-kimi-replay");
    let _guard = set_home(&home);
    let working_dir = "/tmp/beam-kimi-work";
    write_session_index(&home, "session_replay", working_dir);
    let wire = wire_path(&home, "session_replay");
    append_wire(
        &wire,
        &[
            turn_prompt_line("ask"),
            step_begin_line(),
            text_part_line("answer"),
            step_end_line("end_turn"),
        ],
    );
    let mut state = state_from_init(&init_for(working_dir));
    state.pending_inputs.push_back(PendingInputOccurrence {
        turn_id: "turn-a".to_string(),
        normalized_text: normalize_history_text("ask"),
        boundary: Some(0),
    });

    assert_eq!(state.poll().expect("first poll").completed_outputs.len(), 1);
    state.cursor.skip_to(0);
    assert!(
        state
            .poll()
            .expect("replay poll")
            .completed_outputs
            .is_empty()
    );
}

#[test]
fn adopt_unmatched_user_event_stays_local() {
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let home = temp_home("beam-kimi-adopt");
    let _guard = set_home(&home);
    let working_dir = "/tmp/beam-kimi-work";
    write_session_index(&home, "session_adopt", working_dir);
    let wire = wire_path(&home, "session_adopt");
    append_wire(
        &wire,
        &[
            turn_prompt_line("local ask"),
            step_begin_line(),
            text_part_line("local answer"),
            step_end_line("end_turn"),
        ],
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
            cli_id: Some("kimi".to_string()),
            cwd: working_dir.to_string(),
            pane_cols: None,
            pane_rows: None,
        }),
        ..init_for(working_dir)
    };
    let mut state = state_from_init(&init);

    let result = state.poll().expect("poll");
    assert_eq!(result.completed_outputs.len(), 1);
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
}

#[tokio::test(flavor = "current_thread")]
async fn context_write_records_pending_occurrence_with_boundary() {
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let home = temp_home("beam-kimi-context");
    let _guard = set_home(&home);
    let working_dir = "/tmp/beam-kimi-work";
    write_session_index(&home, "session_ctx", working_dir);
    let wire = wire_path(&home, "session_ctx");
    append_wire(&wire, &[]);
    let mut state = state_from_init(&init_for(working_dir));
    let backend = RecordingBackend::new(wire.clone(), true);
    let context = TurnInputContext {
        turn_id: "turn-a".to_string(),
        context_path: None,
    };

    let submit = state
        .write_input_with_context(&backend, "hello kimi", &context)
        .await
        .expect("context write");
    assert!(submit.submitted);
    assert_eq!(state.pending_inputs.len(), 1);
    assert_eq!(state.pending_inputs[0].turn_id, "turn-a");
    assert_eq!(state.pending_inputs[0].boundary, Some(0));

    let submit = state
        .write_input(&backend, "hello kimi")
        .await
        .expect("legacy write");
    assert!(submit.submitted);
    assert_eq!(state.pending_inputs.len(), 1);
}

#[test]
fn poll_picks_latest_session_matching_work_dir() {
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let home = temp_home("beam-kimi-resolve");
    let _guard = set_home(&home);
    let working_dir = "/tmp/beam-kimi-work";
    write_session_index(&home, "session_old", working_dir);
    let old_wire = wire_path(&home, "session_old");
    append_wire(
        &old_wire,
        &[
            step_begin_line(),
            text_part_line("old"),
            step_end_line("end_turn"),
        ],
    );
    // A session from another working directory must be ignored even if newer.
    let other_wire = wire_path(&home, "session_other");
    append_wire(&other_wire, &[text_part_line("foreign")]);
    write_session_index(&home, "session_other", "/tmp/beam-kimi-other");
    let mut state = state_from_init(&init_for(working_dir));

    let result = state.poll().expect("poll");
    assert_eq!(result.final_output.as_deref(), Some("old"));
    assert_eq!(result.cli_session_id.as_deref(), Some("session_old"));
}

#[tokio::test(flavor = "current_thread")]
async fn write_input_confirms_submit_when_prompt_recorded() {
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let home = temp_home("beam-kimi-submit");
    let _guard = set_home(&home);
    let working_dir = "/tmp/beam-kimi-work";
    write_session_index(&home, "session_ddd", working_dir);
    let wire = wire_path(&home, "session_ddd");
    append_wire(&wire, &[]);
    let mut state = state_from_init(&init_for(working_dir));
    let backend = RecordingBackend::new(wire.clone(), true);

    let result = state
        .write_input(&backend, "hello kimi")
        .await
        .expect("write input");
    assert!(result.submitted);
    assert_eq!(result.failure_reason, None);
    assert_eq!(result.cli_session_id.as_deref(), Some("session_ddd"));
    assert!(backend.calls().iter().any(|call| call == "enter"));
}

#[tokio::test(flavor = "current_thread")]
async fn write_input_fails_when_transcript_does_not_confirm() {
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let home = temp_home("beam-kimi-nosubmit");
    let _guard = set_home(&home);
    let working_dir = "/tmp/beam-kimi-work";
    write_session_index(&home, "session_eee", working_dir);
    let wire = wire_path(&home, "session_eee");
    append_wire(&wire, &[]);
    let mut state = state_from_init(&init_for(working_dir));
    let backend = RecordingBackend::new(wire.clone(), false);

    let result = state
        .write_input(&backend, "hello kimi")
        .await
        .expect("write input");
    assert!(!result.submitted);
    assert!(
        result
            .failure_reason
            .as_deref()
            .unwrap_or("")
            .contains("did not accept")
    );
}

// -----------------------------------------------------------------------
// Live test: drive a real `kimi` CLI through the zellij backend.
//
// Requires a locally installed and authenticated `kimi` (kimi-code CLI)
// and `zellij` on PATH, plus network access to the configured Kimi LLM
// provider. Uses the real HOME so kimi-code session data and credentials
// resolve as usual; the test cleans up the zellij session, the temporary
// working directory, and the kimi-code session data it creates.
//
// Run manually with:
//   cargo test -p beam-worker live_kimi -- --ignored --nocapture
// -----------------------------------------------------------------------

fn has_command(name: &str) -> bool {
    std::process::Command::new("which")
        .arg(name)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

struct LiveGuard {
    zellij_session: String,
    working_dir: PathBuf,
    kimi_session_root: Option<PathBuf>,
}

impl Drop for LiveGuard {
    fn drop(&mut self) {
        let _ = std::process::Command::new("zellij")
            .args(["delete-session", &self.zellij_session, "-f"])
            .output();
        let _ = fs::remove_dir_all(&self.working_dir);
        if let Some(root) = &self.kimi_session_root {
            let _ = fs::remove_dir_all(root);
            // Drop the dangling session_index.jsonl entries for the
            // temporary working directory.
            let index = root
                .parent()
                .map(|sessions| sessions.join("session_index.jsonl"));
            if let Some(index) = index
                && let Ok(text) = fs::read_to_string(&index)
            {
                let working_dir = self.working_dir.display().to_string();
                let kept = text
                    .lines()
                    .filter(|line| !line.contains(&working_dir))
                    .collect::<Vec<_>>()
                    .join("\n");
                let _ = fs::write(
                    &index,
                    if kept.is_empty() {
                        kept
                    } else {
                        format!("{kept}\n")
                    },
                );
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "live test: requires locally installed and authenticated `kimi` and `zellij`"]
async fn live_kimi_submit_and_poll_final_output() {
    if !has_command("kimi") {
        eprintln!("skipping live test: `kimi` not found in PATH");
        return;
    }
    if !has_command("zellij") {
        eprintln!("skipping live test: `zellij` not found in PATH");
        return;
    }

    let short = &Uuid::new_v4().to_string()[..8];
    let working_dir = std::env::temp_dir().join(format!("beam-kimi-live-{short}"));
    create_dir_all(&working_dir).expect("create live working dir");
    let zellij_session = format!("beam-kimi-live-{short}");
    let mut guard = LiveGuard {
        zellij_session: zellij_session.clone(),
        working_dir: working_dir.clone(),
        kimi_session_root: None,
    };

    let init = InitConfig {
        working_dir: working_dir.display().to_string(),
        prompt: String::new(),
        ..init_for(&working_dir.display().to_string())
    };
    let mut state = state_from_init(&init);
    let spec = state.build_spawn_spec(&init);
    assert!(!spec.args.iter().any(|arg| arg == "--yolo"));

    // The adapter must not inject --yolo itself; the real value comes from
    // `bots.json` (`CLI_SPECS.default_cli_args`). Pass it explicitly here
    // because zellij rejects a layout whose `args` block is empty.
    let init = InitConfig {
        cli_args: vec!["--yolo".to_string()],
        ..init
    };
    let spec = state.build_spawn_spec(&init);
    assert!(spec.args.iter().any(|arg| arg == "--yolo"));

    let backend = crate::backend::ZellijBackend::new(zellij_session);
    backend
        .spawn(
            &spec.bin,
            &spec.args,
            crate::backend::SpawnOpts {
                cwd: init.working_dir.clone(),
                cols: 120,
                rows: 40,
                env: vec![],
            },
        )
        .await
        .expect("spawn kimi through zellij backend");

    // Wait for the TUI welcome screen before typing.
    let mut ready = false;
    let mut last_viewport = String::new();
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        last_viewport = backend.capture_viewport().await.unwrap_or_default();
        if last_viewport.contains("Welcome to Kimi Code") {
            ready = true;
            break;
        }
        // First run in a new directory: kimi asks whether to trust the
        // folder before showing its composer. Answer it like a user would.
        if last_viewport.contains("Trust this folder?") {
            println!("answering kimi's first-run trust prompt");
            let _ = backend.send_enter().await;
        }
    }
    if !ready {
        for row in crate::worker_runtime::screenshot_ansi::parse_ansi_screen(&last_viewport)
            .iter()
            .rev()
            .take(20)
            .rev()
        {
            let text: String = row.iter().map(|cell| cell.ch).collect();
            println!("ROW {:?}", text);
        }
    }
    assert!(
        ready,
        "kimi TUI did not reach the welcome screen within 60s"
    );

    // The structural composer detection must also see the real kimi box.
    let mut composer_row = None;
    for _ in 0..30 {
        let viewport = backend.capture_viewport().await.unwrap_or_default();
        if crate::composer::screen_has_composer(&viewport, BOXED_COMPOSER) {
            composer_row = Some(viewport);
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let viewport = composer_row.expect("structural detection never matched the live kimi box");
    let glyph = viewport
        .chars()
        .find(|ch| crate::composer::is_prompt_glyph(*ch))
        .expect("live kimi box has no prompt glyph");
    println!(
        "live kimi prompt glyph = {glyph:?} (U+{:04X})",
        glyph as u32
    );

    let submit = state
        .write_input(&backend, "reply with exactly: BEAM_KIMI_OK")
        .await
        .expect("write input to live kimi");
    assert!(
        submit.submitted,
        "live submit was not confirmed: {:?}",
        submit.failure_reason
    );
    assert!(submit.cli_session_id.is_some());

    let mut final_output = None;
    for _ in 0..180 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let result = state.poll().expect("poll live kimi");
        if result.final_output.is_some() {
            final_output = result.final_output;
            break;
        }
    }
    let final_output = final_output.expect("kimi did not produce a final output within 180s");
    assert!(
        final_output.contains("BEAM_KIMI_OK"),
        "unexpected final output: {final_output}"
    );

    // Point the guard at the kimi-code session data created for the
    // temporary working directory so it gets cleaned up as well.
    if let Some(path) = &state.transcript_path {
        // <data>/sessions/<wd>/session_*/agents/main/wire.jsonl
        guard.kimi_session_root = path
            .parent()
            .and_then(Path::parent)
            .and_then(Path::parent)
            .and_then(Path::parent)
            .map(Path::to_path_buf);
    }
}
