//! Turn attribution coverage for the opencode adapter.

use super::*;
use crate::adapter::{
    OutputAttribution, PendingInputOccurrence, TurnInputContext, normalize_history_text,
};
use std::collections::{HashSet, VecDeque};
use std::fs;
use std::path::PathBuf;

fn state_for(data_dir: PathBuf, adopted_pid: Option<u32>) -> OpenCodeState {
    OpenCodeState {
        data_dir,
        expected_session_id: Some("sess-1".to_string()),
        working_dir: "/repo/opencode".to_string(),
        cli_session_id: Some("sess-1".to_string()),
        transcript_offset: 0,
        emitted_final_text: None,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
        adopted_pid,
    }
}

fn pending(turn_id: &str, text: &str) -> PendingInputOccurrence {
    PendingInputOccurrence {
        turn_id: turn_id.to_string(),
        normalized_text: normalize_history_text(text),
        boundary: Some(0),
    }
}

#[test]
fn queued_identical_inputs_bind_in_occurrence_order() {
    let root = temp_dir("attribution-order");
    let data_dir = root.join("share").join("opencode");
    fs::create_dir_all(&data_dir).unwrap();
    let db_path = data_dir.join("opencode.db");
    create_db_with_sessions(&db_path, &[("sess-1", "/repo/opencode", 1000)]);
    insert_message_with_text(&db_path, "sess-1", "msg-u1", "user", "same ask", 1100, 1101);
    insert_message_with_text(
        &db_path,
        "sess-1",
        "msg-a1",
        "assistant",
        "same answer",
        1200,
        1201,
    );
    insert_message_with_text(&db_path, "sess-1", "msg-u2", "user", "same ask", 1300, 1301);
    insert_message_with_text(
        &db_path,
        "sess-1",
        "msg-a2",
        "assistant",
        "same answer",
        1400,
        1401,
    );
    let mut state = state_for(data_dir, None);
    state.pending_inputs =
        VecDeque::from([pending("turn-a", "same ask"), pending("turn-b", "same ask")]);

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
    let _ = fs::remove_dir_all(root);
}

#[test]
fn replayed_event_source_is_suppressed() {
    let root = temp_dir("attribution-replay");
    let data_dir = root.join("share").join("opencode");
    fs::create_dir_all(&data_dir).unwrap();
    let db_path = data_dir.join("opencode.db");
    create_db_with_sessions(&db_path, &[("sess-1", "/repo/opencode", 1000)]);
    insert_message_with_text(&db_path, "sess-1", "msg-u1", "user", "ask", 1100, 1101);
    insert_message_with_text(
        &db_path,
        "sess-1",
        "msg-a1",
        "assistant",
        "answer",
        1200,
        1201,
    );
    let mut state = state_for(data_dir, None);
    state.pending_inputs.push_back(pending("turn-a", "ask"));

    assert_eq!(state.poll().expect("first poll").completed_outputs.len(), 1);
    state.transcript_offset = 0;
    assert!(
        state
            .poll()
            .expect("replay poll")
            .completed_outputs
            .is_empty()
    );
    let _ = fs::remove_dir_all(root);
}

#[test]
fn adopted_unmatched_user_event_stays_local() {
    let root = temp_dir("attribution-adopt");
    let data_dir = root.join("share").join("opencode");
    fs::create_dir_all(&data_dir).unwrap();
    let db_path = data_dir.join("opencode.db");
    create_db_with_sessions(&db_path, &[("sess-1", "/repo/opencode", 1000)]);
    insert_message_with_text(
        &db_path,
        "sess-1",
        "msg-u1",
        "user",
        "local ask",
        1100,
        1101,
    );
    insert_message_with_text(
        &db_path,
        "sess-1",
        "msg-a1",
        "assistant",
        "local answer",
        1200,
        1201,
    );
    let mut state = state_for(data_dir, Some(std::process::id()));

    let result = state.poll().expect("poll");
    assert_eq!(result.completed_outputs.len(), 1);
    assert!(matches!(
        &result.completed_outputs[0].attribution,
        OutputAttribution::Local { .. }
    ));
    assert_eq!(
        result.completed_outputs[0].user_text.as_deref(),
        Some("local ask")
    );
    let _ = fs::remove_dir_all(root);
}

#[tokio::test]
async fn context_write_records_pending_occurrence() {
    let root = temp_dir("attribution-context");
    let data_dir = root.join("share").join("opencode");
    fs::create_dir_all(&data_dir).unwrap();
    let db_path = data_dir.join("opencode.db");
    create_db_with_sessions(&db_path, &[("sess-1", "/repo/opencode", 1000)]);
    let mut state = state_for(data_dir, None);
    let backend = RecordingBackend::new(db_path, true, 1000);
    let context = TurnInputContext {
        turn_id: "turn-a".to_string(),
        context_path: None,
    };

    let submit = state
        .write_input_with_context(&backend, "hello opencode", &context)
        .await
        .expect("context write");
    assert!(submit.submitted);
    assert_eq!(state.pending_inputs.len(), 1);
    assert_eq!(state.pending_inputs[0].turn_id, "turn-a");

    let submit = state
        .write_input(&backend, "hello opencode")
        .await
        .expect("legacy write");
    assert!(submit.submitted);
    assert_eq!(state.pending_inputs.len(), 1);
    let _ = fs::remove_dir_all(root);
}
