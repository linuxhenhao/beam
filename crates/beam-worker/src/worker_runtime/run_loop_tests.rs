use super::*;
use crate::adapter::CompletedOutput;

#[test]
fn daemon_message_desc_labels_variants_without_content() {
    let msg = DaemonToWorker::Message {
        content: "secret prompt".to_string(),
        turn_id: "t-1".to_string(),
        origin: TurnOrigin::Lark,
    };
    let desc = daemon_message_desc(&msg);
    assert!(desc.contains("Message"));
    assert!(desc.contains("t-1"));
    assert!(!desc.contains("secret prompt"));
    assert_eq!(daemon_message_desc(&DaemonToWorker::Close), "Close");
    assert_eq!(
        daemon_message_desc(&DaemonToWorker::RefreshScreen),
        "RefreshScreen"
    );
}

#[test]
fn cli_exit_requires_consecutive_dead_samples() {
    assert_eq!(CLI_DEAD_CONFIRM_ATTEMPTS, 3);
    let mut dead = 0;
    assert!(!should_emit_cli_exit(&mut dead, false));
    assert_eq!(dead, 1);
    assert!(!should_emit_cli_exit(&mut dead, false));
    assert_eq!(dead, 2);
    assert!(should_emit_cli_exit(&mut dead, false));
    assert_eq!(dead, 3);
    assert!(should_emit_cli_exit(&mut dead, false));
    assert_eq!(dead, 4);
}

#[test]
fn cli_exit_counter_resets_on_alive() {
    let mut dead = 0;
    assert!(!should_emit_cli_exit(&mut dead, false));
    assert!(!should_emit_cli_exit(&mut dead, false));
    assert!(!should_emit_cli_exit(&mut dead, true));
    assert_eq!(dead, 0);
    assert!(!should_emit_cli_exit(&mut dead, false));
    assert_eq!(dead, 1);
}

fn completion(content: &str, attribution: OutputAttribution) -> CompletedOutput {
    CompletedOutput {
        content: content.to_string(),
        attribution,
        kind: None,
        user_text: None,
    }
}

#[test]
fn completed_outputs_use_attributed_turn_not_current_turn() {
    let poll = PollResult {
        completed_outputs: vec![
            completion(
                "answer A",
                OutputAttribution::Bound {
                    turn_id: "turn-a".to_string(),
                    source_key: "src-a".to_string(),
                },
            ),
            completion(
                "answer B",
                OutputAttribution::Bound {
                    turn_id: "turn-b".to_string(),
                    source_key: "src-b".to_string(),
                },
            ),
        ],
        ..Default::default()
    };

    let messages = poll_final_output_messages(&poll, "turn-b", "session-test", false);
    assert_eq!(messages.len(), 2);
    let WorkerToDaemon::FinalOutput {
        content, turn_id, ..
    } = &messages[0]
    else {
        panic!("expected final output");
    };
    assert_eq!(content, "answer A");
    assert_eq!(turn_id, "turn-a");
    let WorkerToDaemon::FinalOutput { turn_id, .. } = &messages[1] else {
        panic!("expected final output");
    };
    assert_eq!(turn_id, "turn-b");
}

#[test]
fn local_output_gets_stable_local_turn_key() {
    let poll = PollResult {
        completed_outputs: vec![CompletedOutput {
            content: "local answer".to_string(),
            attribution: OutputAttribution::Local {
                source_key: "local-source".to_string(),
            },
            kind: Some(beam_core::FinalOutputKind::LocalTurn),
            user_text: Some("local ask".to_string()),
        }],
        ..Default::default()
    };

    let messages = poll_final_output_messages(&poll, "remote-turn", "session-test", false);
    let WorkerToDaemon::FinalOutput {
        turn_id,
        kind,
        user_text,
        ..
    } = &messages[0]
    else {
        panic!("expected final output");
    };
    assert_ne!(turn_id, "remote-turn");
    assert!(turn_id.starts_with("local-"));
    assert_eq!(kind, &Some(beam_core::FinalOutputKind::LocalTurn));
    assert_eq!(user_text.as_deref(), Some("local ask"));
}

#[test]
fn unattributed_output_still_uses_legacy_current_turn() {
    let poll = PollResult {
        completed_outputs: vec![completion(
            "unattributed",
            OutputAttribution::Unattributed {
                reason: "no transcript match".to_string(),
            },
        )],
        ..Default::default()
    };

    let messages = poll_final_output_messages(&poll, "current-turn", "session-test", false);
    let WorkerToDaemon::FinalOutput { turn_id, .. } = &messages[0] else {
        panic!("expected final output");
    };
    assert_eq!(turn_id, "current-turn");
}

#[test]
fn strict_mode_drops_unattributed_output() {
    let poll = PollResult {
        completed_outputs: vec![completion(
            "unattributed",
            OutputAttribution::Unattributed {
                reason: "no transcript match".to_string(),
            },
        )],
        ..Default::default()
    };

    let messages = poll_final_output_messages(&poll, "current-turn", "session-test", true);
    assert!(
        messages.is_empty(),
        "strict attribution must not send unattributed output as current-turn final"
    );
}

#[test]
fn strict_mode_keeps_bound_output() {
    let poll = PollResult {
        completed_outputs: vec![completion(
            "bound",
            OutputAttribution::Bound {
                turn_id: "turn-a".to_string(),
                source_key: "src-a".to_string(),
            },
        )],
        ..Default::default()
    };

    let messages = poll_final_output_messages(&poll, "turn-b", "session-test", true);
    let WorkerToDaemon::FinalOutput { turn_id, .. } = &messages[0] else {
        panic!("expected final output");
    };
    assert_eq!(turn_id, "turn-a");
}

#[test]
fn legacy_poll_final_output_still_replies_with_current_turn() {
    let poll = PollResult {
        final_output: Some("legacy answer".to_string()),
        final_output_kind: None,
        final_output_user_text: None,
        ..Default::default()
    };

    let messages = poll_final_output_messages(&poll, "legacy-turn", "session-test", false);
    let WorkerToDaemon::FinalOutput {
        content, turn_id, ..
    } = &messages[0]
    else {
        panic!("expected final output");
    };
    assert_eq!(content, "legacy answer");
    assert_eq!(turn_id, "legacy-turn");
}

#[test]
fn legacy_poll_final_output_still_emits_in_strict_mode() {
    let poll = PollResult {
        final_output: Some("legacy answer".to_string()),
        ..Default::default()
    };

    let messages = poll_final_output_messages(&poll, "legacy-turn", "session-test", true);
    assert_eq!(messages.len(), 1);
    let WorkerToDaemon::FinalOutput {
        content, turn_id, ..
    } = &messages[0]
    else {
        panic!("expected final output");
    };
    assert_eq!(content, "legacy answer");
    assert_eq!(turn_id, "legacy-turn");
}

#[test]
fn attributed_outputs_do_not_duplicate_legacy_fallback() {
    let poll = PollResult {
        final_output: Some("legacy answer".to_string()),
        completed_outputs: vec![completion(
            "attributed",
            OutputAttribution::Bound {
                turn_id: "turn-a".to_string(),
                source_key: "src-a".to_string(),
            },
        )],
        ..Default::default()
    };

    let messages = poll_final_output_messages(&poll, "current-turn", "session-test", false);
    assert_eq!(messages.len(), 1);
}
