use super::tests::{parse_send_args, temp_root};
use crate::cli_commands::build_send_request;
use beam_core::{ResponseKind, SessionScope, TurnContext, TurnReplyContext};
use std::fs;
use std::path::PathBuf;

fn sample_turn_context(session_id: &str, turn_id: &str) -> TurnContext {
    TurnContext {
        session_id: session_id.to_string(),
        turn_id: turn_id.to_string(),
        reply: TurnReplyContext {
            lark_app_id: "app-1".to_string(),
            chat_id: "chat-1".to_string(),
            root_message_id: Some("root-1".to_string()),
            quote_message_id: Some("quote-1".to_string()),
            sender_open_id: Some("ou_sender".to_string()),
            owner_fallback_open_id: Some("ou_owner".to_string()),
            scope: SessionScope::Chat,
            chat_type: Some("group".to_string()),
        },
    }
}

fn write_context_file(label: &str, turn_id: &str) -> PathBuf {
    let root = temp_root(label);
    fs::create_dir_all(&root).expect("mkdir context root");
    let path = root.join("turn-context.json");
    fs::write(
        &path,
        serde_json::to_vec(&sample_turn_context("sess-ctx", turn_id)).expect("serialize context"),
    )
    .expect("write context file");
    path
}

#[test]
fn send_parse_explicit_turn_flags() {
    let args = parse_send_args([
        "beam",
        "send",
        "--mention-back",
        "done",
        "--turn-id",
        "turn-a",
        "--response-kind",
        "final",
        "--publication-id",
        "pub-1",
    ])
    .expect("parse explicit turn flags");
    assert_eq!(args.turn_id.as_deref(), Some("turn-a"));
    assert_eq!(args.response_kind, Some(ResponseKind::Final));
    assert_eq!(args.publication_id.as_deref(), Some("pub-1"));

    let req = build_send_request(args).expect("build explicit request");
    assert_eq!(req.turn_id.as_deref(), Some("turn-a"));
    assert_eq!(req.response_kind, Some(ResponseKind::Final));
    assert_eq!(req.publication_id.as_deref(), Some("pub-1"));
    assert!(req.turn_context.is_none());
}

#[test]
fn send_parse_rejects_invalid_response_kind() {
    let err = parse_send_args([
        "beam",
        "send",
        "--mention-back",
        "done",
        "--turn-id",
        "turn-a",
        "--response-kind",
        "verbose",
    ])
    .expect_err("unknown response kind must fail");
    assert!(
        err.to_string().contains("progress|final|auxiliary"),
        "unexpected error: {err}"
    );
}

#[test]
fn send_build_reads_context_file_and_uses_its_turn_id() {
    let path = write_context_file("send-context-read", "turn-from-file");
    let args = parse_send_args([
        "beam",
        "send",
        "--mention-back",
        "done",
        "--turn-context-file",
        path.to_str().expect("utf-8 path"),
        "--response-kind",
        "progress",
    ])
    .expect("parse context file");
    let req = build_send_request(args).expect("build context request");
    assert_eq!(req.turn_id.as_deref(), Some("turn-from-file"));
    assert_eq!(
        req.turn_context.as_ref().map(|ctx| ctx.session_id.as_str()),
        Some("sess-ctx")
    );
    assert_eq!(req.response_kind, Some(ResponseKind::Progress));
    assert_eq!(req.turn_context_file, None);
}

#[test]
fn send_build_rejects_conflicting_turn_identity() {
    let path = write_context_file("send-context-conflict", "turn-a");
    let args = parse_send_args([
        "beam",
        "send",
        "--mention-back",
        "done",
        "--turn-id",
        "turn-b",
        "--turn-context-file",
        path.to_str().expect("utf-8 path"),
        "--response-kind",
        "final",
    ])
    .expect("parse conflicting identity");
    let err = build_send_request(args).expect_err("conflict must fail");
    assert!(
        err.to_string().contains("conflicting turn identity"),
        "unexpected error: {err}"
    );
}

#[test]
fn send_build_rejects_final_without_explicit_turn() {
    let args = parse_send_args([
        "beam",
        "send",
        "--mention-back",
        "done",
        "--response-kind",
        "final",
    ])
    .expect("parse final without turn");
    let err = build_send_request(args).expect_err("final without turn must fail");
    assert!(
        err.to_string().contains("requires --turn-id"),
        "unexpected error: {err}"
    );
}

#[test]
fn send_build_rejects_turn_without_response_kind() {
    let args = parse_send_args([
        "beam",
        "send",
        "--mention-back",
        "done",
        "--turn-id",
        "turn-a",
    ])
    .expect("parse turn without kind");
    let err = build_send_request(args).expect_err("turn without kind must fail");
    assert!(
        err.to_string().contains("--response-kind is required"),
        "unexpected error: {err}"
    );
}
