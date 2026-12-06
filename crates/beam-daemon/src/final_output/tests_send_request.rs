#![allow(clippy::await_holding_lock)]

use std::collections::HashMap;

use beam_core::{
    FinalOutputRequest, ResponseKind, SendSource, SessionScope, SessionStatus, TurnContext,
    TurnOrigin, TurnRecord, TurnReplyContext, write_turn_record,
};

use super::*;
use crate::tests::test_helpers::{
    LarkBaseUrlEnvGuard, lark_base_url_env_lock, make_bot, make_session, make_state,
    maybe_remove_dir, mock_lark_requests, start_mock_lark_server, temp_paths,
};

fn request(
    content: &str,
    turn_id: Option<&str>,
    kind: Option<ResponseKind>,
    mention_back: bool,
) -> FinalOutputRequest {
    FinalOutputRequest {
        content: content.to_string(),
        turn_id: turn_id.map(str::to_string),
        turn_context_file: None,
        turn_context: None,
        response_kind: kind,
        publication_id: None,
        mentions: Vec::new(),
        mention_back,
        no_mention: !mention_back,
        files: Vec::new(),
        images: Vec::new(),
        top_level: false,
        chat_id: None,
        into: None,
        quote: None,
        no_quote: false,
        voice: false,
        attention: None,
        card: false,
        text: false,
        anyway: false,
    }
}

fn turn_record(
    session_id: &str,
    turn_id: &str,
    chat_id: &str,
    quote_message_id: &str,
    sender_open_id: &str,
) -> TurnRecord {
    TurnRecord::new(
        session_id,
        turn_id,
        TurnOrigin::Lark,
        TurnReplyContext {
            lark_app_id: "app-1".to_string(),
            chat_id: chat_id.to_string(),
            root_message_id: Some(format!("root-{turn_id}")),
            quote_message_id: Some(quote_message_id.to_string()),
            sender_open_id: Some(sender_open_id.to_string()),
            owner_fallback_open_id: Some("ou_owner".to_string()),
            scope: SessionScope::Chat,
            chat_type: Some("group".to_string()),
        },
    )
}

async fn state_with_session(label: &str) -> (BeamPaths, AppState, String) {
    let paths = temp_paths(label);
    maybe_remove_dir(&paths.root().to_path_buf());
    std::fs::create_dir_all(paths.root()).expect("mkdir root");
    let mut bots = HashMap::new();
    bots.insert("app-1".to_string(), make_bot("app-1"));
    let state = make_state(paths.clone(), bots);
    let session_id = format!("{label}-session");
    let mut session = make_session(&session_id);
    session.status = SessionStatus::Active;
    session.closed_at = None;
    session.lark_app_id = "app-1".to_string();
    session.chat_id = "chat-B".to_string();
    session.root_message_id = "root-B".to_string();
    session.scope = SessionScope::Chat;
    session.quote_target_id = Some(format!("om_B_{label}"));
    session.quote_target_sender_open_id = Some("ou_B".to_string());
    session.owner_open_id = Some("ou_owner".to_string());
    session.current_turn_id = Some("turn-B".to_string());
    state
        .sessions
        .lock()
        .await
        .insert(session_id.clone(), session);
    (paths, state, session_id)
}

async fn stored_session(state: &AppState, session_id: &str) -> Session {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .cloned()
        .expect("stored session")
}

#[test]
fn frozen_turn_context_uses_a_sender_and_quote_not_session_projections() {
    let record = turn_record(
        "sess-frozen",
        "turn-A",
        "chat-A",
        "om_A_frozen",
        "ou_A_sender",
    );
    let context = ResolvedSendContext::from_turn(&record);

    assert_eq!(context.source, SendSource::ExplicitTurn);
    assert_eq!(context.turn_id.as_deref(), Some("turn-A"));
    assert_eq!(
        resolve_mention_back_target_from(&context).expect("mention-back"),
        "ou_A_sender"
    );

    let req = request("done", Some("turn-A"), Some(ResponseKind::Final), true);
    let (chat_id, target, in_thread) = resolve_send_target(&context, &req).expect("send target");
    assert_eq!(chat_id, "chat-A");
    assert_eq!(target.as_deref(), Some("om_A_frozen"));
    assert!(!in_thread);
}

#[test]
fn explicit_request_flags_keep_precedence_over_frozen_defaults() {
    let record = turn_record(
        "sess-override",
        "turn-A",
        "chat-A",
        "om_A_frozen",
        "ou_A_sender",
    );
    let context = ResolvedSendContext::from_turn(&record);

    let mut req = request("done", Some("turn-A"), Some(ResponseKind::Final), true);
    req.chat_id = Some("chat-explicit".to_string());
    req.quote = Some("om_explicit_quote".to_string());
    let (chat_id, target, in_thread) = resolve_send_target(&context, &req).expect("send target");
    assert_eq!(chat_id, "chat-explicit");
    assert_eq!(target.as_deref(), Some("om_explicit_quote"));
    assert!(!in_thread);

    // The frozen record itself is untouched by send flags.
    assert_eq!(record.reply.chat_id, "chat-A");
    assert_eq!(
        record.reply.quote_message_id.as_deref(),
        Some("om_A_frozen")
    );
}

#[tokio::test]
async fn explicit_turn_a_uses_frozen_context_while_session_current_turn_is_b() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let base_url = start_mock_lark_server().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_session("send-explicit-a").await;

    let record = turn_record(
        &session_id,
        "turn-A",
        "chat-A",
        "om_A_explicit",
        "ou_A_sender",
    );
    write_turn_record(&paths, &record).expect("write turn A");
    assert_eq!(
        stored_session(&state, &session_id)
            .await
            .current_turn_id
            .as_deref(),
        Some("turn-B")
    );

    let response = handle_final_output_request(
        &state,
        &session_id,
        request("A final", Some("turn-A"), Some(ResponseKind::Final), true),
    )
    .await
    .expect("explicit A final");

    assert_eq!(response.turn_id.as_deref(), Some("turn-A"));
    assert_eq!(response.source, SendSource::ExplicitTurn);
    assert_eq!(response.status, "delivered");
    assert!(response.publication_id.starts_with("pub_"));
    assert_eq!(response.message_ids, vec!["om_reply_mock".to_string()]);

    let requests = mock_lark_requests().lock().unwrap().clone();
    assert!(
        requests
            .iter()
            .any(|entry| entry == "POST /im/v1/messages/om_A_explicit/reply"),
        "A must reply to its frozen quote: {requests:?}"
    );
    assert!(
        !requests
            .iter()
            .any(|entry| entry == "POST /im/v1/messages/om_B_send-explicit-a/reply"),
        "A must not use B's quote: {requests:?}"
    );

    let stored = stored_session(&state, &session_id).await;
    assert_eq!(stored.current_turn_id.as_deref(), Some("turn-B"));
    assert_eq!(
        stored.quote_target_id.as_deref(),
        Some("om_B_send-explicit-a")
    );
    assert_eq!(stored.last_final_output_turn_id.as_deref(), Some("turn-A"));
    assert_eq!(stored.last_final_output.as_deref(), Some("A final"));

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn explicit_final_with_unknown_turn_is_rejected() {
    let (paths, state, session_id) = state_with_session("send-unknown-final").await;

    let err = handle_final_output_request(
        &state,
        &session_id,
        request(
            "done",
            Some("turn-missing"),
            Some(ResponseKind::Final),
            true,
        ),
    )
    .await
    .expect_err("unknown final turn must fail");

    assert!(
        err.to_string().contains("unknown turn"),
        "unexpected error: {err}"
    );
    let stored = stored_session(&state, &session_id).await;
    assert_eq!(stored.last_final_output, None);
    assert_eq!(stored.current_turn_id.as_deref(), Some("turn-B"));
    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn final_without_turn_uses_session_current_turn() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let base_url = start_mock_lark_server().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_session("send-final-no-turn").await;

    let response = handle_final_output_request(
        &state,
        &session_id,
        request("done", None, Some(ResponseKind::Final), true),
    )
    .await
    .expect("final without turn uses the current turn");

    assert_eq!(response.source, SendSource::SessionTurn);
    assert_eq!(response.turn_id.as_deref(), Some("turn-B"));
    assert_eq!(response.status, "delivered");
    let stored = stored_session(&state, &session_id).await;
    assert_eq!(stored.last_final_output.as_deref(), Some("done"));
    assert_eq!(stored.last_final_output_turn_id.as_deref(), Some("turn-B"));
    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn progress_does_not_occupy_final_state_and_final_still_delivers() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let base_url = start_mock_lark_server().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_session("send-progress").await;

    let record = turn_record(
        &session_id,
        "turn-A",
        "chat-A",
        "om_A_progress",
        "ou_A_sender",
    );
    write_turn_record(&paths, &record).expect("write turn A");
    {
        let mut sessions = state.sessions.lock().await;
        let session = sessions.get_mut(&session_id).expect("session");
        session.current_turn_id = Some("turn-A".to_string());
        session.pending_response_card_id = Some("om_pending_A".to_string());
        session.pending_response_card_state = Some(PendingResponseCardState::Open);
    }

    let progress = handle_final_output_request(
        &state,
        &session_id,
        request(
            "still working",
            Some("turn-A"),
            Some(ResponseKind::Progress),
            true,
        ),
    )
    .await
    .expect("progress send");
    assert_eq!(progress.source, SendSource::ExplicitTurn);
    assert_eq!(progress.status, "delivered");

    let stored = stored_session(&state, &session_id).await;
    assert_eq!(stored.last_final_output, None);
    assert_eq!(stored.last_final_output_turn_id, None);
    assert_eq!(
        stored.pending_response_card_id.as_deref(),
        Some("om_pending_A"),
        "progress must not consume the final response card"
    );
    assert_eq!(
        stored.pending_response_card_state,
        Some(PendingResponseCardState::Open)
    );

    let final_response = handle_final_output_request(
        &state,
        &session_id,
        request("A final", Some("turn-A"), Some(ResponseKind::Final), true),
    )
    .await
    .expect("final send after progress");
    assert_eq!(final_response.status, "delivered");

    let stored = stored_session(&state, &session_id).await;
    assert_eq!(stored.last_final_output.as_deref(), Some("A final"));
    assert_eq!(stored.last_final_output_turn_id.as_deref(), Some("turn-A"));
    let requests = mock_lark_requests().lock().unwrap().clone();
    assert!(
        requests
            .iter()
            .any(|entry| entry == "PATCH /im/v1/messages/om_pending_A"),
        "final should patch the pending response card: {requests:?}"
    );
    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn structured_send_without_turn_uses_session_current_turn() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let base_url = start_mock_lark_server().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_session("send-legacy").await;

    let response = handle_final_output_request(
        &state,
        &session_id,
        request("legacy done", None, None, true),
    )
    .await
    .expect("legacy structured send");

    assert_eq!(response.status, "delivered");
    assert_eq!(response.source, SendSource::SessionTurn);
    assert_eq!(response.turn_id.as_deref(), Some("turn-B"));

    let stored = stored_session(&state, &session_id).await;
    assert_eq!(stored.last_final_output.as_deref(), Some("legacy done"));
    assert_eq!(stored.last_final_output_turn_id.as_deref(), Some("turn-B"));
    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn conflicting_turn_id_and_context_file_are_rejected() {
    let (paths, state, session_id) = state_with_session("send-context-conflict-daemon").await;
    let mut context = TurnContext::from_record(&turn_record(
        &session_id,
        "turn-C",
        "chat-C",
        "om_C",
        "ou_C",
    ));
    context.turn_id = "turn-C".to_string();
    let context_path = paths.root().join("context-C.json");
    std::fs::write(
        &context_path,
        serde_json::to_vec(&context).expect("serialize context"),
    )
    .expect("write context");

    let mut req = request("done", Some("turn-A"), Some(ResponseKind::Final), true);
    req.turn_context_file = Some(context_path.to_string_lossy().to_string());
    let err = handle_final_output_request(&state, &session_id, req)
        .await
        .expect_err("conflicting identity must fail");
    assert!(
        err.to_string().contains("conflicting turn identity"),
        "unexpected error: {err}"
    );
    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn inline_context_that_disagrees_with_authoritative_record_is_rejected() {
    let (paths, state, session_id) = state_with_session("send-context-mismatch").await;
    let record = turn_record(
        &session_id,
        "turn-A",
        "chat-A",
        "om_A_record",
        "ou_A_sender",
    );
    write_turn_record(&paths, &record).expect("write turn A");

    let mut forged = TurnContext::from_record(&record);
    forged.reply.quote_message_id = Some("om_forged".to_string());
    let mut req = request("done", Some("turn-A"), Some(ResponseKind::Final), true);
    req.turn_context = Some(forged);
    let err = handle_final_output_request(&state, &session_id, req)
        .await
        .expect_err("mismatched context must fail");
    assert!(
        err.to_string()
            .contains("does not match the authoritative turn record"),
        "unexpected error: {err}"
    );
    maybe_remove_dir(&paths.root().to_path_buf());
}

#[test]
fn only_the_current_explicit_turn_may_patch_a_pending_card() {
    let record = turn_record("sess-pending", "turn-A", "chat-A", "om_A", "ou_A_sender");
    let context = ResolvedSendContext::from_turn(&record);
    let mut session = make_session("sess-pending");
    session.pending_response_card_id = Some("om_pending".to_string());
    session.pending_response_card_state = Some(PendingResponseCardState::Open);
    session.pending_response_card_turn_id = Some("turn-A".to_string());
    session.current_turn_id = Some("turn-B".to_string());
    assert!(
        turn_allows_pending_patch(&context, &session),
        "the card belongs to turn A even though B is current"
    );
    session.pending_response_card_turn_id = Some("turn-B".to_string());
    assert!(!turn_allows_pending_patch(&context, &session));
    session.pending_response_card_turn_id = None;
    session.current_turn_id = Some("turn-A".to_string());
    assert!(turn_allows_pending_patch(&context, &session));
}
