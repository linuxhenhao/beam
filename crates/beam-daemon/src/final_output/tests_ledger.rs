#![allow(clippy::await_holding_lock)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use axum::{
    Json as AxumJson, Router,
    body::Bytes,
    extract::{Path as AxumPath, State as AxumState},
    http::StatusCode,
    routing::{patch, post},
};
use beam_core::{
    FinalOutputRequest, ResponseKind, SessionScope, SessionStatus, TurnOrigin, TurnRecord,
    TurnReplyContext, write_turn_record,
};
use serde_json::{Value, json};

use super::*;
use crate::tests::test_helpers::*;

// ---------------------------------------------------------------------------
// mock Lark server with file/image support
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MockDeliveryState {
    events: StdMutex<Vec<String>>,
    replies: AtomicUsize,
    files: AtomicUsize,
    fail_file_once: StdMutex<Option<String>>,
}

impl MockDeliveryState {
    fn push(&self, event: impl Into<String>) {
        self.events.lock().unwrap().push(event.into());
    }

    fn events(&self) -> Vec<String> {
        self.events.lock().unwrap().clone()
    }

    fn fail_file_once(&self, file_key: &str) {
        *self.fail_file_once.lock().unwrap() = Some(file_key.to_string());
    }
}

async fn start_delivery_mock() -> (String, Arc<MockDeliveryState>) {
    let state = Arc::new(MockDeliveryState::default());
    let app = Router::new()
        .route(
            "/auth/v3/tenant_access_token/internal",
            post(|| async {
                AxumJson(json!({
                    "code": 0,
                    "tenant_access_token": "mock-token",
                    "expire": 7200,
                }))
            }),
        )
        .route(
            "/im/v1/messages/{message_id}",
            patch(
                |AxumState(state): AxumState<Arc<MockDeliveryState>>,
                 AxumPath(message_id): AxumPath<String>| async move {
                    state.push(format!("patch:{message_id}"));
                    (StatusCode::OK, AxumJson(json!({ "code": 0 })))
                },
            ),
        )
        .route(
            "/im/v1/messages/{message_id}/reply",
            post(
                |AxumState(state): AxumState<Arc<MockDeliveryState>>,
                 AxumPath(message_id): AxumPath<String>| async move {
                    state.push(format!("reply:{message_id}"));
                    let n = state.replies.fetch_add(1, Ordering::SeqCst) + 1;
                    (
                        StatusCode::OK,
                        AxumJson(json!({
                            "code": 0,
                            "data": { "message_id": format!("om_reply_{n}") },
                        })),
                    )
                },
            ),
        )
        .route(
            "/im/v1/messages",
            post(
                |AxumState(state): AxumState<Arc<MockDeliveryState>>,
                 AxumJson(body): AxumJson<Value>| async move {
                    let msg_type = body["msg_type"].as_str().unwrap_or("");
                    if msg_type == "file" {
                        let content: Value =
                            serde_json::from_str(body["content"].as_str().unwrap_or("{}"))
                                .unwrap_or(Value::Null);
                        let file_key = content["file_key"].as_str().unwrap_or("").to_string();
                        state.push(format!("sendfile:{file_key}"));
                        let fail = {
                            let mut fail = state.fail_file_once.lock().unwrap();
                            if fail.as_deref() == Some(file_key.as_str()) {
                                *fail = None;
                                true
                            } else {
                                false
                            }
                        };
                        if fail {
                            return (
                                StatusCode::BAD_REQUEST,
                                AxumJson(json!({ "code": 400, "msg": "mock file failure" })),
                            );
                        }
                        let n = state.files.fetch_add(1, Ordering::SeqCst) + 1;
                        return (
                            StatusCode::OK,
                            AxumJson(json!({
                                "code": 0,
                                "data": { "message_id": format!("om_file_{n}") },
                            })),
                        );
                    }
                    state.push("sendtext");
                    let n = state.replies.fetch_add(1, Ordering::SeqCst) + 1;
                    (
                        StatusCode::OK,
                        AxumJson(json!({
                            "code": 0,
                            "data": { "message_id": format!("om_text_{n}") },
                        })),
                    )
                },
            ),
        )
        .route(
            "/im/v1/files",
            post(
                |AxumState(state): AxumState<Arc<MockDeliveryState>>, body: Bytes| async move {
                    let body = String::from_utf8_lossy(&body);
                    let mut file_name = String::new();
                    if let Some(index) = body.find("name=\"file_name\"")
                        && let Some(start) = body[index..].find("\r\n\r\n")
                    {
                        let rest = &body[index + start + 4..];
                        file_name = rest.split("\r\n").next().unwrap_or_default().to_string();
                    }
                    if file_name.is_empty() {
                        file_name = "file".to_string();
                    }
                    state.push(format!("upload:{file_name}"));
                    (
                        StatusCode::OK,
                        AxumJson(json!({
                            "code": 0,
                            "data": { "file_key": format!("fk_{file_name}") },
                        })),
                    )
                },
            ),
        )
        .route(
            "/im/v1/images",
            post(|| async { AxumJson(json!({ "code": 0, "data": { "image_key": "img_mock" } })) }),
        )
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind delivery mock");
    let addr = listener.local_addr().expect("mock addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{}", addr), state)
}

// ---------------------------------------------------------------------------
// fixtures
// ---------------------------------------------------------------------------

async fn state_with_turn(
    label: &str,
    turn_id: &str,
    current_turn_id: &str,
) -> (BeamPaths, AppState, String) {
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
    session.chat_id = "chat-1".to_string();
    session.root_message_id = "root-1".to_string();
    session.scope = SessionScope::Chat;
    session.quote_target_id = Some("om_quote".to_string());
    session.quote_target_sender_open_id = Some("ou_user".to_string());
    session.owner_open_id = Some("ou_owner".to_string());
    session.current_turn_id = Some(current_turn_id.to_string());
    state
        .sessions
        .lock()
        .await
        .insert(session_id.clone(), session);

    let record = TurnRecord::new(
        &session_id,
        turn_id,
        TurnOrigin::Lark,
        TurnReplyContext {
            lark_app_id: "app-1".to_string(),
            chat_id: "chat-1".to_string(),
            root_message_id: Some("root-1".to_string()),
            quote_message_id: Some("om_quote".to_string()),
            sender_open_id: Some("ou_user".to_string()),
            owner_fallback_open_id: Some("ou_owner".to_string()),
            scope: SessionScope::Chat,
            chat_type: Some("group".to_string()),
        },
    );
    write_turn_record(&paths, &record).expect("write turn record");
    (paths, state, session_id)
}

fn explicit_request(
    content: &str,
    turn_id: &str,
    kind: ResponseKind,
    files: &[String],
    publication_id: Option<&str>,
) -> FinalOutputRequest {
    FinalOutputRequest {
        content: content.to_string(),
        turn_id: Some(turn_id.to_string()),
        turn_context_file: None,
        turn_context: None,
        response_kind: Some(kind),
        publication_id: publication_id.map(str::to_string),
        mentions: Vec::new(),
        mention_back: true,
        no_mention: false,
        files: files.to_vec(),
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

fn write_temp_file(paths: &BeamPaths, name: &str, body: &str) -> String {
    let path = paths.root().join(name);
    std::fs::create_dir_all(paths.root()).expect("mkdir");
    std::fs::write(&path, body).expect("write temp file");
    path.to_string_lossy().to_string()
}

fn spec_for(
    session_id: &str,
    publication_id: &str,
    content: &str,
    kind: ResponseKind,
) -> PublicationSpec {
    PublicationSpec {
        lark_app_id: "app-1".to_string(),
        publication_id: publication_id.to_string(),
        response_kind: kind,
        reply_context: TurnReplyContext {
            lark_app_id: "app-1".to_string(),
            chat_id: "chat-1".to_string(),
            root_message_id: Some("root-1".to_string()),
            quote_message_id: Some("om_quote".to_string()),
            sender_open_id: Some("ou_user".to_string()),
            owner_fallback_open_id: Some("ou_owner".to_string()),
            scope: SessionScope::Chat,
            chat_type: Some("group".to_string()),
        },
        content: content.to_string(),
        projection_content: content.to_string(),
        user_text: None,
        kind: Some(FinalOutputKind::Bridge),
        cli_label: None,
        footer_recipient: None,
        target: DeliveryTarget {
            chat_id: "chat-1".to_string(),
            target_message_id: Some("om_quote".to_string()),
            reply_in_thread: false,
        },
        pending_card_id: None,
        images: Vec::new(),
        files: Vec::new(),
        execution_output_ref: Some(format!("turn:{}", session_id)),
    }
}

async fn seed_token(state: &AppState) {
    state.lark_tokens.lock().await.insert(
        "app-1".to_string(),
        CachedLarkToken {
            token: "mock-token".to_string(),
            expires_at: std::time::Instant::now() + Duration::from_secs(3600),
        },
    );
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn partial_file_failure_retries_only_the_unconfirmed_file_after_restart() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let (base_url, mock) = start_delivery_mock().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_turn("ledger-files", "turn-A", "turn-A").await;
    let file1 = write_temp_file(&paths, "file1.txt", "one");
    let file2 = write_temp_file(&paths, "file2.txt", "two");
    mock.fail_file_once("fk_file2.txt");

    let response = handle_final_output_request(
        &state,
        &session_id,
        explicit_request(
            "final with files",
            "turn-A",
            ResponseKind::Final,
            &[file1, file2],
            Some("pub-files"),
        ),
    )
    .await
    .expect("partial delivery");

    assert_eq!(
        response.status,
        "partial",
        "{response:?} {:?}",
        mock.events()
    );
    assert!(
        response.message_ids.len() >= 2,
        "{:?}",
        response.message_ids
    );
    assert!(!response.attachment_errors.is_empty());

    let ledger = read_turn_ledger(&paths, &session_id, "turn-A")
        .await
        .unwrap()
        .expect("ledger");
    let publication = ledger.publication("pub-files").expect("publication");
    assert!(publication.main.state.is_confirmed());
    let send_steps: Vec<_> = publication
        .attachments
        .iter()
        .filter(|step| step.operation == OP_SEND_FILE)
        .collect();
    assert_eq!(send_steps.len(), 2);
    assert!(send_steps[0].state.is_confirmed());
    assert!(matches!(
        send_steps[1].state,
        DeliveryState::RetryableFailure { .. }
    ));

    let before = mock.events();
    assert_eq!(
        before
            .iter()
            .filter(|event| event.as_str() == "upload:file1.txt")
            .count(),
        1
    );
    assert_eq!(
        before
            .iter()
            .filter(|event| event.as_str() == "upload:file2.txt")
            .count(),
        1
    );

    let outcome = resume_publication(&state, &session_id, "turn-A", "pub-files")
        .await
        .expect("resume publication");
    assert_eq!(outcome.status, DeliveryStatus::Delivered, "{outcome:?}");

    let after = mock.events();
    let retry_events = &after[before.len()..];
    assert_eq!(
        retry_events
            .iter()
            .filter(|event| event.as_str() == "sendfile:fk_file2.txt")
            .count(),
        1,
        "{retry_events:?}"
    );
    assert!(
        !retry_events
            .iter()
            .any(|event| event.starts_with("upload:")),
        "confirmed uploads must not repeat: {retry_events:?}"
    );
    assert!(
        !retry_events.iter().any(|event| event.starts_with("reply:")),
        "confirmed main must not repeat: {retry_events:?}"
    );

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn changed_or_missing_attachment_fails_explicitly_without_uploading() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let (base_url, mock) = start_delivery_mock().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);

    // changed file
    let (paths, state, session_id) = state_with_turn("ledger-changed", "turn-A", "turn-A").await;
    let file = write_temp_file(&paths, "changing.txt", "original");
    let mut spec = spec_for(&session_id, "pub-changed", "changes", ResponseKind::Final);
    spec.files = vec![file.clone()];
    claim_publication(&paths, &session_id, "turn-A", spec)
        .await
        .expect("claim");
    std::fs::write(&file, "changed after claim").expect("mutate file");
    let outcome = resume_publication(&state, &session_id, "turn-A", "pub-changed")
        .await
        .expect("resume changed");
    assert_eq!(outcome.status, DeliveryStatus::Partial, "{outcome:?}");
    assert!(
        outcome
            .attachment_errors
            .iter()
            .any(|err| err.contains("changed")),
        "{outcome:?}"
    );
    assert!(
        !mock
            .events()
            .iter()
            .any(|event| event == "upload:changing.txt"),
        "changed file must not be uploaded"
    );

    // missing file
    let (paths2, state2, session2) = state_with_turn("ledger-missing", "turn-A", "turn-A").await;
    let missing = paths2
        .root()
        .join("missing.txt")
        .to_string_lossy()
        .to_string();
    let mut spec = spec_for(&session2, "pub-missing", "missing", ResponseKind::Final);
    spec.files = vec![missing];
    claim_publication(&paths2, &session2, "turn-A", spec)
        .await
        .expect("claim missing");
    let outcome = resume_publication(&state2, &session2, "turn-A", "pub-missing")
        .await
        .expect("resume missing");
    assert_eq!(outcome.status, DeliveryStatus::Partial, "{outcome:?}");
    assert!(
        outcome
            .attachment_errors
            .iter()
            .any(|err| err.contains("failed to read") || err.contains("disappeared")),
        "{outcome:?}"
    );
    assert!(
        !mock
            .events()
            .iter()
            .any(|event| event == "upload:missing.txt")
    );

    maybe_remove_dir(&paths.root().to_path_buf());
    maybe_remove_dir(&paths2.root().to_path_buf());
}

#[tokio::test]
async fn duplicate_publication_returns_prior_state_and_conflicts_error() {
    let paths = temp_paths("ledger-duplicate");
    maybe_remove_dir(&paths.root().to_path_buf());

    let spec = spec_for("s", "pub-1", "same payload", ResponseKind::Final);
    let first = claim_publication(&paths, "s", "turn-1", spec.clone())
        .await
        .expect("first claim");
    assert!(matches!(first, ClaimOutcome::New(_)));

    let duplicate = claim_publication(&paths, "s", "turn-1", spec.clone())
        .await
        .expect("duplicate claim");
    assert!(matches!(duplicate, ClaimOutcome::Existing(_)));

    let mut conflict = spec.clone();
    conflict.content = "different payload".to_string();
    let err = claim_publication(&paths, "s", "turn-1", conflict)
        .await
        .expect_err("conflicting payload must fail");
    assert!(
        err.to_string().contains("different payload"),
        "unexpected error: {err}"
    );

    let mut other_id_same_payload = spec.clone();
    other_id_same_payload.publication_id = "pub-2".to_string();
    let deduped = claim_publication(&paths, "s", "turn-1", other_id_same_payload)
        .await
        .expect("same payload different id");
    assert!(matches!(deduped, ClaimOutcome::Existing(_)));

    let mut other_final = spec.clone();
    other_final.publication_id = "pub-3".to_string();
    other_final.content = "another final".to_string();
    let occupied = claim_publication(&paths, "s", "turn-1", other_final)
        .await
        .expect("other final claim");
    assert!(matches!(occupied, ClaimOutcome::FinalSlotOccupied { .. }));

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn concurrent_final_claims_admit_exactly_one_publication() {
    let paths = temp_paths("ledger-concurrent");
    maybe_remove_dir(&paths.root().to_path_buf());
    let mut left = spec_for("s", "pub-left", "left", ResponseKind::Final);
    left.reply_context.chat_id = "chat-left".to_string();
    left.target.chat_id = "chat-left".to_string();
    let mut right = spec_for("s", "pub-right", "right", ResponseKind::Final);
    right.reply_context.chat_id = "chat-right".to_string();
    right.target.chat_id = "chat-right".to_string();

    let (left_result, right_result) = tokio::join!(
        claim_publication(&paths, "s", "turn-1", left),
        claim_publication(&paths, "s", "turn-1", right)
    );
    let results = vec![left_result.unwrap(), right_result.unwrap()];
    let new_count = results
        .iter()
        .filter(|result| matches!(result, ClaimOutcome::New(_)))
        .count();
    let occupied_count = results
        .iter()
        .filter(|result| matches!(result, ClaimOutcome::FinalSlotOccupied { .. }))
        .count();
    assert_eq!(new_count, 1, "{results:?}");
    assert_eq!(occupied_count, 1, "{results:?}");

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn explicit_final_and_worker_fallback_share_one_claim() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let (base_url, mock) = start_delivery_mock().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_turn("ledger-compete", "turn-A", "turn-A").await;

    handle_final_output_request(
        &state,
        &session_id,
        explicit_request(
            "explicit final",
            "turn-A",
            ResponseKind::Final,
            &[],
            Some("pub-explicit"),
        ),
    )
    .await
    .expect("explicit final");
    let after_explicit = mock.events();
    assert_eq!(
        after_explicit
            .iter()
            .filter(|event| event.starts_with("reply:"))
            .count(),
        1,
        "{after_explicit:?}"
    );

    deliver_final_output_once(
        &state,
        &session_id,
        "worker fallback",
        Some("turn-A"),
        None,
        None,
    )
    .await
    .expect("worker fallback");
    let after_worker = mock.events();
    assert_eq!(
        after_worker
            .iter()
            .filter(|event| event.starts_with("reply:"))
            .count(),
        1,
        "worker fallback must not deliver a second final: {after_worker:?}"
    );

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn provider_disconnect_after_accept_is_unknown_and_never_resent() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let (base_url, requests) = start_disconnect_after_accept_server().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_turn("ledger-unknown", "turn-A", "turn-A").await;
    seed_token(&state).await;

    let err = handle_final_output_request(
        &state,
        &session_id,
        explicit_request(
            "accepted then gone",
            "turn-A",
            ResponseKind::Final,
            &[],
            Some("pub-unknown"),
        ),
    )
    .await
    .expect_err("unknown outcome must surface");
    assert!(
        err.to_string().contains("unknown"),
        "unexpected error: {err}"
    );

    let ledger = read_turn_ledger(&paths, &session_id, "turn-A")
        .await
        .unwrap()
        .expect("ledger");
    let publication = ledger.publication("pub-unknown").expect("publication");
    assert!(matches!(
        publication.main.state,
        DeliveryState::Unknown { .. }
    ));

    deliver_final_output_once(
        &state,
        &session_id,
        "accepted then gone",
        Some("turn-A"),
        None,
        None,
    )
    .await
    .expect("worker fallback stops");
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "unknown provider outcome must not be resent"
    );

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn ledger_write_failure_after_provider_accept_is_unknown() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let (base_url, mock) = start_delivery_mock().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_turn("ledger-write-fail", "turn-A", "turn-A").await;

    super::ledger::fail_next_confirmed_write();
    let err = handle_final_output_request(
        &state,
        &session_id,
        explicit_request(
            "accepted but not recorded",
            "turn-A",
            ResponseKind::Final,
            &[],
            Some("pub-write-fail"),
        ),
    )
    .await
    .expect_err("ledger write failure surfaces as unknown");
    assert!(
        err.to_string().contains("unknown"),
        "unexpected error: {err}"
    );

    let ledger = read_turn_ledger(&paths, &session_id, "turn-A")
        .await
        .unwrap()
        .expect("ledger");
    let publication = ledger.publication("pub-write-fail").expect("publication");
    assert!(matches!(
        publication.main.state,
        DeliveryState::Unknown { .. }
    ));
    let reply_count = mock
        .events()
        .iter()
        .filter(|event| event.starts_with("reply:"))
        .count();
    assert_eq!(reply_count, 1);

    resume_publication(&state, &session_id, "turn-A", "pub-write-fail")
        .await
        .expect("resume stops at unknown");
    assert_eq!(
        mock.events()
            .iter()
            .filter(|event| event.starts_with("reply:"))
            .count(),
        1,
        "unknown receipt must not trigger a resend"
    );

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn pending_card_belongs_to_its_originating_turn() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let (base_url, mock) = start_delivery_mock().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_turn("ledger-pending-a", "turn-A", "turn-B").await;
    {
        let mut sessions = state.sessions.lock().await;
        let session = sessions.get_mut(&session_id).expect("session");
        session.pending_response_card_id = Some("om_pending_A".to_string());
        session.pending_response_card_state = Some(PendingResponseCardState::Open);
        session.pending_response_card_turn_id = Some("turn-A".to_string());
        session.stream_card_id = Some("om_terminal_B".to_string());
    }

    let response = handle_final_output_request(
        &state,
        &session_id,
        explicit_request(
            "A final",
            "turn-A",
            ResponseKind::Final,
            &[],
            Some("pub-pending-a"),
        ),
    )
    .await
    .expect("A final");
    assert_eq!(response.status, "delivered");

    let events = mock.events();
    assert!(events.iter().any(|event| event == "patch:om_pending_A"));
    assert!(!events.iter().any(|event| event == "patch:om_terminal_B"));
    let stored = {
        let sessions = state.sessions.lock().await;
        sessions.get(&session_id).cloned().expect("session")
    };
    assert_eq!(
        stored.last_patched_response_card_id.as_deref(),
        Some("om_pending_A")
    );
    assert_eq!(stored.stream_card_id.as_deref(), Some("om_terminal_B"));

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn delayed_a_final_does_not_patch_b_pending_card() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let (base_url, mock) = start_delivery_mock().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_turn("ledger-pending-b", "turn-A", "turn-B").await;
    {
        let mut sessions = state.sessions.lock().await;
        let session = sessions.get_mut(&session_id).expect("session");
        session.pending_response_card_id = Some("om_pending_B".to_string());
        session.pending_response_card_state = Some(PendingResponseCardState::Open);
        session.pending_response_card_turn_id = Some("turn-B".to_string());
    }

    handle_final_output_request(
        &state,
        &session_id,
        explicit_request(
            "A final",
            "turn-A",
            ResponseKind::Final,
            &[],
            Some("pub-delayed-a"),
        ),
    )
    .await
    .expect("delayed A final");

    let events = mock.events();
    assert!(events.iter().any(|event| event == "reply:om_quote"));
    assert!(!events.iter().any(|event| event == "patch:om_pending_B"));
    let stored = {
        let sessions = state.sessions.lock().await;
        sessions.get(&session_id).cloned().expect("session")
    };
    assert_eq!(
        stored.pending_response_card_id.as_deref(),
        Some("om_pending_B")
    );
    assert_eq!(
        stored.pending_response_card_state,
        Some(PendingResponseCardState::Open)
    );

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn progress_never_occupies_the_final_slot() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let (base_url, _mock) = start_delivery_mock().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_turn("ledger-progress", "turn-A", "turn-A").await;

    handle_final_output_request(
        &state,
        &session_id,
        explicit_request(
            "working",
            "turn-A",
            ResponseKind::Progress,
            &[],
            Some("pub-progress"),
        ),
    )
    .await
    .expect("progress");
    let ledger = read_turn_ledger(&paths, &session_id, "turn-A")
        .await
        .unwrap()
        .expect("ledger");
    assert_eq!(ledger.final_publication_id, None);

    let response = handle_final_output_request(
        &state,
        &session_id,
        explicit_request(
            "done",
            "turn-A",
            ResponseKind::Final,
            &[],
            Some("pub-final"),
        ),
    )
    .await
    .expect("final after progress");
    assert_eq!(response.status, "delivered");
    let ledger = read_turn_ledger(&paths, &session_id, "turn-A")
        .await
        .unwrap()
        .expect("ledger");
    assert_eq!(ledger.final_publication_id.as_deref(), Some("pub-final"));

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn legacy_marker_import_only_confirms_matching_turn() {
    let (paths, state, session_id) = state_with_turn("legacy-confirmed", "turn-A", "turn-A").await;
    {
        let mut sessions = state.sessions.lock().await;
        let session = sessions.get_mut(&session_id).expect("session");
        session.last_final_output_turn_id = Some("turn-A".to_string());
    }
    let marker = FinalOutputRetryMarker {
        session_id: session_id.clone(),
        content: "legacy final".to_string(),
        turn_id: Some("turn-A".to_string()),
        kind: None,
        user_text: None,
        attempt: 1,
        created_at: "2026-01-01T00:00:00Z".to_string(),
        publication_id: None,
        step: None,
    };
    save_final_output_retry_markers(&paths, std::slice::from_ref(&marker)).await;
    assert!(import_legacy_retry_markers(&state).await);

    let ledger = read_turn_ledger(&paths, &session_id, "turn-A")
        .await
        .unwrap()
        .expect("ledger");
    let publication = ledger.final_publication().expect("final publication");
    assert!(publication.main.state.is_confirmed());
    assert!(load_final_output_retry_markers(&paths).await.is_empty());

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn legacy_marker_for_other_turn_stays_retryable_and_delivers() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let (base_url, mock) = start_delivery_mock().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_turn("legacy-retry", "turn-A", "turn-A").await;
    {
        let mut sessions = state.sessions.lock().await;
        let session = sessions.get_mut(&session_id).expect("session");
        session.last_final_output_turn_id = Some("some-other-turn".to_string());
    }
    let marker = FinalOutputRetryMarker {
        session_id: session_id.clone(),
        content: "legacy retry".to_string(),
        turn_id: Some("turn-A".to_string()),
        kind: None,
        user_text: None,
        attempt: 1,
        created_at: "2026-01-01T00:00:00Z".to_string(),
        publication_id: None,
        step: None,
    };
    save_final_output_retry_markers(&paths, &[marker]).await;
    assert!(import_legacy_retry_markers(&state).await);

    let ledger = read_turn_ledger(&paths, &session_id, "turn-A")
        .await
        .unwrap()
        .expect("ledger");
    let publication = ledger.final_publication().expect("final publication");
    assert!(!publication.main.state.is_confirmed());

    let outcome = resume_publication(&state, &session_id, "turn-A", &publication.publication_id)
        .await
        .expect("resume legacy");
    assert_eq!(outcome.status, DeliveryStatus::Delivered, "{outcome:?}");
    assert!(
        mock.events()
            .iter()
            .any(|event| event == "reply:om_quote" || event == "sendtext"),
        "{:?}",
        mock.events()
    );

    maybe_remove_dir(&paths.root().to_path_buf());
}

#[tokio::test]
async fn legacy_unbound_request_still_delivers() {
    let _env_lock = lark_base_url_env_lock().lock().expect("lark env lock");
    let (base_url, mock) = start_delivery_mock().await;
    let _guard = LarkBaseUrlEnvGuard::set(&base_url);
    let (paths, state, session_id) = state_with_turn("legacy-send", "turn-A", "turn-A").await;

    let request = FinalOutputRequest {
        content: "legacy plain".to_string(),
        turn_id: None,
        turn_context_file: None,
        turn_context: None,
        response_kind: None,
        publication_id: None,
        mentions: Vec::new(),
        mention_back: false,
        no_mention: false,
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
    };
    let response = handle_final_output_request(&state, &session_id, request)
        .await
        .expect("legacy send");
    assert_eq!(response.status, "accepted");
    assert!(
        mock.events()
            .iter()
            .any(|event| event == "reply:om_quote" || event == "sendtext"),
        "{:?}",
        mock.events()
    );

    maybe_remove_dir(&paths.root().to_path_buf());
}
