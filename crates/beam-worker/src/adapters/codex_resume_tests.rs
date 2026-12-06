use std::collections::{HashSet, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::adapter::{OutputAttribution, PendingInputOccurrence};

use super::*;

fn temp_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("beam-codex-{}-{}", name, uuid::Uuid::new_v4()))
}

fn state_for(path: &Path) -> CodexState {
    CodexState {
        label: "Codex",
        home_dir: PathBuf::new(),
        history_path: PathBuf::new(),
        rollout_path: Some(path.to_path_buf()),
        cli_pid: None,
        cli_session_id: Some("sid".to_string()),
        cursor: TranscriptCursor::new(),
        adopt_mode: false,
        resume_mode: true,
        adopt_restored_from_metadata: false,
        adopt_preamble_emitted: false,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
        unconfirmed_submit: None,
        saw_final_answer_phase: false,
    }
}

fn adopt_state(path: &Path) -> CodexState {
    let mut state = state_for(path);
    state.adopt_mode = true;
    state.adopt_preamble_emitted = false;
    state
}

#[test]
fn adopt_emits_preamble_once_and_absorbs_history() {
    let path = temp_path("adopt-rollout.jsonl");
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer\"}]}}\n"
        ),
    )
    .unwrap();
    let mut state = adopt_state(&path);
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
    let path = temp_path("adopt-local-rollout.jsonl");
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"local ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"local answer\"}]}}\n"
        ),
    )
    .unwrap();
    let mut state = adopt_state(&path);
    state.adopt_preamble_emitted = true;
    state.cursor.set_start_boundary(0);
    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 1);
    assert_eq!(result.completed_outputs[0].content, "local answer");
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        OutputAttribution::Local { .. }
    ));
    assert_eq!(
        result.completed_outputs[0].kind,
        Some(beam_core::FinalOutputKind::LocalTurn)
    );
    assert_eq!(
        result.completed_outputs[0].user_text.as_deref(),
        Some("local ask")
    );
    let _ = std::fs::remove_file(path);
}

#[test]
fn resume_mode_skips_history_until_new_input() {
    let path = temp_path("resume-history.jsonl");
    std::fs::write(
        &path,
        concat!(
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"old ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"old answer\"}]}}\n",
        ),
    )
    .unwrap();
    let mut state = state_for(&path);
    assert!(state.poll().unwrap().completed_outputs.is_empty());

    let boundary = file_size(&path);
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
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"new ask\"}]}}\n",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"phase\":\"final_answer\",\"content\":[{\"type\":\"output_text\",\"text\":\"new answer\"}]}}\n",
        )
        .as_bytes(),
    )
    .unwrap();

    let result = state.poll().unwrap();
    assert_eq!(result.completed_outputs.len(), 1);
    assert_eq!(result.completed_outputs[0].content, "new answer");
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        OutputAttribution::Bound { turn_id, .. } if turn_id == "turn-new"
    ));
    let _ = std::fs::remove_file(path);
}
