#![allow(clippy::await_holding_lock)]
#[cfg(test)]
use super::*;
use crate::adapter::test_support::{home_test_lock, set_home, temp_home, test_init};
use async_trait::async_trait;
use std::fs;
use std::sync::{Arc, Mutex};

fn hermes_db_path(home: &Path) -> PathBuf {
    home.join(".hermes").join("state.db")
}

fn seed_pending(turn_id: &str, text: &str) {
    hermes_runtime()
        .lock()
        .expect("hermes runtime")
        .pending_inputs
        .push_back(PendingInputOccurrence {
            turn_id: turn_id.to_string(),
            normalized_text: normalize_history_text(text),
            boundary: Some(0),
        });
}

fn write_db(db_path: &Path, rows: &[(&str, &str, &str, Option<&str>, u64)]) {
    if let Some(parent) = db_path.parent() {
        fs::create_dir_all(parent).expect("create hermes dir");
    }
    let mut script = String::from(
        r#"
import sqlite3
conn = sqlite3.connect(__DB_PATH__)
conn.executescript("""
CREATE TABLE messages (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT,
  role TEXT,
  content TEXT,
  timestamp INTEGER,
  finish_reason TEXT
);
""")
"#,
    );
    for row in rows {
        let (session_id, role, content, finish_reason, timestamp) = row;
        let finish_reason = finish_reason
            .map(json_string)
            .unwrap_or_else(|| "None".to_string());
        let content = json_string(content);
        script.push_str(&format!(
                r#"
conn.execute(
    "INSERT INTO messages (session_id, role, content, timestamp, finish_reason) VALUES (?, ?, ?, ?, ?)",
    ({session_id}, {role}, {content}, {timestamp}, {finish_reason}),
)
"#,
                session_id = json_string(session_id),
                role = json_string(role),
                content = content,
                timestamp = timestamp,
                finish_reason = finish_reason,
            ));
    }
    script.push_str("conn.commit()\n");
    script = script.replace("__DB_PATH__", &json_string(&db_path.display().to_string()));
    let status = Command::new("python3")
        .args(["-c", &script])
        .status()
        .expect("python3 available");
    assert!(status.success(), "failed to create hermes sqlite db");
}

fn append_row(
    db_path: &Path,
    session_id: &str,
    role: &str,
    content: &str,
    timestamp: u64,
    finish_reason: Option<&str>,
) {
    let mut script = String::from(
        r#"
import sqlite3
conn = sqlite3.connect(__DB_PATH__)
conn.execute(
    "INSERT INTO messages (session_id, role, content, timestamp, finish_reason) VALUES (?, ?, ?, ?, ?)",
    (__SESSION_ID__, __ROLE__, __CONTENT__, __TIMESTAMP__, __FINISH_REASON__),
)
conn.commit()
"#,
    );
    script = script.replace("__DB_PATH__", &json_string(&db_path.display().to_string()));
    script = script.replace("__SESSION_ID__", &json_string(session_id));
    script = script.replace("__ROLE__", &json_string(role));
    script = script.replace("__CONTENT__", &json_string(content));
    script = script.replace("__TIMESTAMP__", &timestamp.to_string());
    script = script.replace(
        "__FINISH_REASON__",
        &finish_reason
            .map(json_string)
            .unwrap_or_else(|| "None".to_string()),
    );
    let status = Command::new("python3")
        .args(["-c", &script])
        .status()
        .expect("python3 available");
    assert!(status.success(), "failed to append hermes row");
}

#[derive(Clone, Default)]
struct RecordingBackend {
    db_path: PathBuf,
    buffer: Arc<Mutex<String>>,
    append_on_enter: bool,
    next_timestamp: Arc<Mutex<u64>>,
    calls: Arc<Mutex<Vec<String>>>,
}

impl RecordingBackend {
    fn new(db_path: PathBuf, append_on_enter: bool, start_timestamp: u64) -> Self {
        Self {
            db_path,
            buffer: Arc::new(Mutex::new(String::new())),
            append_on_enter,
            next_timestamp: Arc::new(Mutex::new(start_timestamp)),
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
                let mut next_timestamp = self.next_timestamp.lock().unwrap();
                let timestamp = *next_timestamp + 1;
                *next_timestamp = timestamp;
                append_row(
                    &self.db_path,
                    "session-hermes",
                    "user",
                    &content,
                    timestamp,
                    None,
                );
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

fn hermes_init() -> InitConfig {
    InitConfig {
        session_id: "sid".to_string(),
        working_dir: ".".to_string(),
        cli_args: vec!["--test-flag".to_string()],
        cli_session_id: Some("cli-session-1".to_string()),
        initial_prompt: Some("hello".to_string()),
        ..test_init("hermes")
    }
}

#[test]
fn poll_reads_final_output_from_state_db() {
    let home = temp_home("beam-hermes");
    let db_path = hermes_db_path(&home);
    write_db(
        &db_path,
        &[
            ("session-hermes", "user", "hello", None, 1000),
            (
                "session-hermes",
                "assistant",
                "\u{0}json:[{\"text\":\"Hermes final reply\"}]",
                Some("stop"),
                1200,
            ),
        ],
    );
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let _guard = set_home(&home);
    let mut state = state_from_init(&hermes_init());
    seed_pending("turn-a", "hello");

    let result = state.poll().expect("poll");
    assert_eq!(result.completed_outputs.len(), 1);
    assert_eq!(result.completed_outputs[0].content, "Hermes final reply");
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        crate::adapter::OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-a"
    ));
    assert!(result.prompt_ready);

    let second = state.poll().expect("poll again");
    assert!(second.completed_outputs.is_empty());
    assert_eq!(second.final_output_kind, None);
}

#[test]
fn queued_identical_inputs_bind_in_occurrence_order() {
    let home = temp_home("beam-hermes-order");
    let db_path = hermes_db_path(&home);
    write_db(
        &db_path,
        &[
            ("session-hermes", "user", "same ask", None, 1000),
            (
                "session-hermes",
                "assistant",
                "same answer",
                Some("stop"),
                1100,
            ),
            ("session-hermes", "user", "same ask", None, 1200),
            (
                "session-hermes",
                "assistant",
                "same answer",
                Some("stop"),
                1300,
            ),
        ],
    );
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let _guard = set_home(&home);
    let mut state = state_from_init(&hermes_init());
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
fn replayed_final_source_is_suppressed() {
    let home = temp_home("beam-hermes-replay");
    let db_path = hermes_db_path(&home);
    write_db(
        &db_path,
        &[
            ("session-hermes", "user", "ask", None, 1000),
            ("session-hermes", "assistant", "answer", Some("stop"), 1100),
        ],
    );
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let _guard = set_home(&home);
    let mut state = state_from_init(&hermes_init());
    seed_pending("turn-a", "ask");

    assert_eq!(state.poll().expect("first poll").completed_outputs.len(), 1);
    hermes_runtime()
        .lock()
        .expect("hermes runtime")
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
    let home = temp_home("beam-hermes-adopt");
    let db_path = hermes_db_path(&home);
    write_db(
        &db_path,
        &[
            ("session-hermes", "user", "local ask", None, 1000),
            (
                "session-hermes",
                "assistant",
                "local answer",
                Some("stop"),
                1100,
            ),
        ],
    );
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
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
            cli_id: Some("hermes".to_string()),
            cwd: ".".to_string(),
            pane_cols: None,
            pane_rows: None,
        }),
        ..hermes_init()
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
    let home = temp_home("beam-hermes-context");
    let db_path = hermes_db_path(&home);
    write_db(&db_path, &[]);
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let _guard = set_home(&home);
    let mut state = state_from_init(&hermes_init());
    let backend = RecordingBackend::new(db_path.clone(), true, 2000);
    let context = TurnInputContext {
        turn_id: "turn-a".to_string(),
        context_path: None,
    };

    let submit = state
        .write_input_with_context(&backend, "hello hermes", &context)
        .await
        .expect("context write");
    assert!(submit.submitted);
    assert_eq!(
        hermes_runtime()
            .lock()
            .expect("hermes runtime")
            .pending_inputs
            .len(),
        1
    );
    assert_eq!(
        hermes_runtime()
            .lock()
            .expect("hermes runtime")
            .transcript_offset,
        0
    );

    append_row(
        &db_path,
        "session-hermes",
        "assistant",
        "Hermes bound reply",
        3000,
        Some("stop"),
    );
    let poll = state.poll().expect("poll");
    assert_eq!(poll.completed_outputs.len(), 1);
    assert_eq!(poll.completed_outputs[0].content, "Hermes bound reply");
    assert!(matches!(
        &poll.completed_outputs[0].attribution,
        crate::adapter::OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-a"
    ));

    let submit = state
        .write_input(&backend, "hello hermes")
        .await
        .expect("legacy write");
    assert!(submit.submitted);
    assert_eq!(
        hermes_runtime()
            .lock()
            .expect("hermes runtime")
            .pending_inputs
            .len(),
        0
    );
}

#[tokio::test(flavor = "current_thread")]
async fn write_input_confirms_submit_from_state_db() {
    let home = temp_home("beam-hermes");
    let db_path = hermes_db_path(&home);
    write_db(
        &db_path,
        &[("session-hermes", "assistant", "ready", Some("stop"), 1000)],
    );
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let _guard = set_home(&home);
    let mut state = state_from_init(&hermes_init());
    let backend = RecordingBackend::new(db_path.clone(), true, 2000);

    let result = state
        .write_input(&backend, "hello hermes")
        .await
        .expect("write input");
    assert!(result.submitted);
    assert_eq!(result.failure_reason, None);
    assert!(backend.calls().iter().any(|call| call == "enter"));
    assert_eq!(result.cli_session_id.as_deref(), Some("session-hermes"));
}

#[tokio::test(flavor = "current_thread")]
async fn write_input_fails_when_state_db_does_not_confirm() {
    let home = temp_home("beam-hermes");
    let db_path = hermes_db_path(&home);
    write_db(
        &db_path,
        &[("session-hermes", "assistant", "ready", Some("stop"), 1000)],
    );
    let _lock = home_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let _guard = set_home(&home);
    let mut state = state_from_init(&hermes_init());
    let backend = RecordingBackend::new(db_path.clone(), false, 2000);

    let result = state
        .write_input(&backend, "hello hermes")
        .await
        .expect("write input");
    assert!(!result.submitted);
    assert!(
        result
            .failure_reason
            .as_deref()
            .unwrap_or("")
            .contains("did not confirm")
    );
}
