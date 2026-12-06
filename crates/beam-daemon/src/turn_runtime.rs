use super::*;

/// Build the immutable reply context for a new turn from the session's
/// current identity plus the trigger message/sender, if any.
pub(crate) fn turn_reply_context(
    session: &Session,
    quote_message_id: Option<String>,
    sender_open_id: Option<String>,
    chat_type: Option<String>,
) -> TurnReplyContext {
    TurnReplyContext {
        lark_app_id: session.lark_app_id.clone(),
        chat_id: session.chat_id.clone(),
        root_message_id: (!session.root_message_id.is_empty())
            .then(|| session.root_message_id.clone()),
        quote_message_id,
        sender_open_id,
        owner_fallback_open_id: session.owner_open_id.clone(),
        scope: session.scope,
        chat_type: chat_type.or_else(|| session.chat_type.clone()),
    }
}

pub(crate) async fn persist_turn(state: &AppState, record: &TurnRecord) -> Result<()> {
    let paths = state.paths.clone();
    let record = record.clone();
    tokio::task::spawn_blocking(move || write_turn_record(&paths, &record)).await??;
    Ok(())
}

/// Freeze a Lark input's reply context before any projection update can be
/// overwritten by a later message.
pub(crate) async fn begin_lark_input_turn(
    state: &AppState,
    session: &Session,
    parsed: &ParsedLarkInboundMessage,
) -> Result<TurnRecord> {
    let turn_id = next_session_turn_id();
    let record = TurnRecord::new(
        session.session_id.clone(),
        turn_id,
        TurnOrigin::Lark,
        turn_reply_context(
            session,
            Some(parsed.message_id.clone()),
            parsed.sender_open_id.clone(),
            parsed.chat_type.clone(),
        ),
    );
    persist_turn(state, &record).await?;
    Ok(record)
}

pub(crate) async fn begin_local_input_turn(
    state: &AppState,
    session: &Session,
) -> Result<TurnRecord> {
    let turn_id = next_session_turn_id();
    let record = TurnRecord::new(
        session.session_id.clone(),
        turn_id,
        TurnOrigin::LocalApi,
        turn_reply_context(
            session,
            session.quote_target_id.clone(),
            session.quote_target_sender_open_id.clone(),
            session.chat_type.clone(),
        ),
    );
    persist_turn(state, &record).await?;
    Ok(record)
}

/// Record a prompt that is delivered through worker spawn args (first prompt,
/// restart, resume) instead of the ordinary input IPC path.
pub(crate) async fn begin_prompt_turn(
    state: &AppState,
    session: &Session,
    turn_id: &str,
    origin: TurnOrigin,
) -> Result<TurnRecord> {
    if turn_id.trim().is_empty() {
        anyhow::bail!("prompt turn id must not be empty");
    }
    let record = TurnRecord::new(
        session.session_id.clone(),
        turn_id.to_string(),
        origin,
        turn_reply_context(
            session,
            session.quote_target_id.clone(),
            session.quote_target_sender_open_id.clone(),
            session.chat_type.clone(),
        ),
    );
    persist_turn(state, &record).await?;
    Ok(record)
}

pub(crate) async fn mark_turn_dispatch(
    state: &AppState,
    mut record: TurnRecord,
    dispatch: DispatchState,
) -> Result<()> {
    record.set_dispatch(dispatch);
    persist_turn(state, &record).await
}

/// Record attributed adapter output (or an explicit final declaration) for
/// exactly one turn. This is the durable execution signal; delivery is a
/// separate state tracked by the publication ledger.
pub(crate) async fn mark_turn_output_ready(
    state: &AppState,
    session_id: &str,
    turn_id: &str,
    output: Option<&str>,
) -> Result<()> {
    let paths = state.paths.clone();
    let session_id = session_id.to_string();
    let turn_id = turn_id.to_string();
    let output = output.map(str::to_string);
    tokio::task::spawn_blocking(move || -> Result<()> {
        let Some(mut record) = beam_core::read_turn_record(&paths, &session_id, &turn_id)? else {
            return Ok(());
        };
        record.set_execution(beam_core::TurnExecutionState::OutputReady);
        if let Some(output) = output {
            record.execution_output = Some(output);
        }
        beam_core::write_turn_record(&paths, &record)
    })
    .await??;
    Ok(())
}

pub(crate) async fn project_input_turn(
    state: &AppState,
    session_id: &str,
    turn: &TurnRecord,
    content: &str,
) -> Result<()> {
    let snapshot = {
        let mut sessions = state.sessions.lock().await;
        let session = sessions
            .get_mut(session_id)
            .with_context(|| format!("session not found: {session_id}"))?;
        session.last_cli_input = Some(content.to_string());
        session.current_turn_id = Some(turn.turn_id.clone());
        sessions.clone()
    };
    persist_sessions(state, &snapshot).await
}

pub(crate) async fn send_input_with_turn(
    state: AppState,
    session_id: String,
    req: SessionInputRequest,
    mut turn: TurnRecord,
) -> Result<()> {
    ensure_worker_for_session(&state, &session_id).await?;
    turn.input_generation = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&session_id)
            .map(|session| session.worker_generation)
            .unwrap_or(0)
    };
    persist_turn(&state, &turn).await?;
    if let Err(err) = begin_lark_turn_card(&state, &session_id, "starting").await {
        warn!("failed to begin lark turn card for {}: {}", session_id, err);
    }
    let msg = if req.raw {
        DaemonToWorker::RawInput {
            content: req.content,
            turn_id: turn.turn_id.clone(),
        }
    } else {
        DaemonToWorker::Message {
            content: req.content,
            turn_id: turn.turn_id.clone(),
            origin: turn.origin,
        }
    };
    if let Err(err) = send_worker_message(&state.workers, &session_id, &msg).await {
        let reason = err.to_string();
        let _ = mark_turn_dispatch(
            &state,
            turn.clone(),
            DispatchState::SubmitUnknown {
                reason: Some(reason.clone()),
            },
        )
        .await;
        // The worker died between ensure_worker_for_session and the send
        // (e.g. killed; broken pipe already removed the stale handle).
        // Respawn (resume) once and retry the same turn: the message never
        // reached the CLI, so resending it cannot duplicate a turn.
        warn!(
            "[{}] send to worker failed ({}), respawning worker and retrying once",
            session_id, err
        );
        ensure_worker_for_session(&state, &session_id).await?;
        send_worker_message(&state.workers, &session_id, &msg).await?;
    }
    mark_turn_dispatch(&state, turn, DispatchState::Submitted).await
}

/// Recovery is deliberately conservative for PR2: unresolved records are
/// reported but never blindly resubmitted because `Prepared`/`SubmitUnknown`
/// do not prove the CLI did not accept the input.
pub(crate) async fn recover_turns(state: &AppState) {
    let session_ids: Vec<String> = {
        let sessions = state.sessions.lock().await;
        sessions.keys().cloned().collect()
    };
    let mut unresolved = 0usize;
    let mut repaired = false;
    for session_id in session_ids {
        let paths = state.paths.clone();
        let session_id_for_scan = session_id.clone();
        let records = match tokio::task::spawn_blocking(move || {
            turn_records_for_session(&paths, &session_id_for_scan)
        })
        .await
        {
            Ok(Ok(records)) => records,
            Ok(Err(err)) => {
                warn!(
                    session = %session_id,
                    error = %err,
                    "failed to scan turn records during recovery"
                );
                continue;
            }
            Err(err) => {
                warn!(
                    session = %session_id,
                    error = %err,
                    "turn record recovery scan task failed"
                );
                continue;
            }
        };
        if let Some(latest) = records.last() {
            let mut sessions = state.sessions.lock().await;
            if let Some(session) = sessions.get_mut(&session_id)
                && session.current_turn_id.is_none()
            {
                session.current_turn_id = Some(latest.turn_id.clone());
                session.quote_target_id = latest.reply.quote_message_id.clone();
                session.quote_target_sender_open_id = latest.reply.sender_open_id.clone();
                repaired = true;
            }
        }
        for record in &records {
            if matches!(
                record.dispatch,
                DispatchState::Prepared | DispatchState::SubmitUnknown { .. }
            ) {
                unresolved += 1;
                warn!(
                    session = %record.session_id,
                    turn = %record.turn_id,
                    dispatch = ?record.dispatch,
                    "unresolved turn preserved; not resubmitting blindly"
                );
            }
        }
    }
    if unresolved > 0 {
        info!(
            unresolved_turns = unresolved,
            "turn recovery kept unresolved records for reconciliation"
        );
    }
    if repaired {
        let snapshot = state.sessions.lock().await.clone();
        if let Err(err) = persist_sessions(state, &snapshot).await {
            warn!(error = %err, "failed to persist repaired turn projections");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::test_helpers::{make_session, make_state, maybe_remove_dir, temp_paths};

    fn parsed(message_id: &str, sender: &str) -> ParsedLarkInboundMessage {
        ParsedLarkInboundMessage {
            event_id: format!("evt-{message_id}"),
            message_id: message_id.to_string(),
            chat_id: "chat-1".to_string(),
            chat_type: Some("group".to_string()),
            sender_type: Some("user".to_string()),
            scope: SessionScope::Thread,
            anchor: "root-1".to_string(),
            text: "hello".to_string(),
            sender_open_id: Some(sender.to_string()),
            mentions: Vec::new(),
            parent_id: None,
            root_id: Some("root-1".to_string()),
            thread_id: Some("thread-1".to_string()),
            locale: Some("en".to_string()),
        }
    }

    #[tokio::test]
    async fn turn_context_is_frozen_per_input_before_projection_overwrites() {
        let paths = temp_paths("turn-context-freeze");
        let state = make_state(paths.clone(), HashMap::new());
        let mut session = make_session("s-turn");
        session.lark_app_id = "app-1".to_string();
        session.owner_open_id = Some("ou_owner".to_string());
        state
            .sessions
            .lock()
            .await
            .insert(session.session_id.clone(), session.clone());

        let turn_a = begin_lark_input_turn(&state, &session, &parsed("om_a", "ou_a"))
            .await
            .expect("turn A");
        let turn_b = begin_lark_input_turn(&state, &session, &parsed("om_b", "ou_b"))
            .await
            .expect("turn B");

        assert_eq!(turn_a.reply.quote_message_id.as_deref(), Some("om_a"));
        assert_eq!(turn_a.reply.sender_open_id.as_deref(), Some("ou_a"));
        assert_eq!(
            turn_a.reply.owner_fallback_open_id.as_deref(),
            Some("ou_owner")
        );
        assert_eq!(turn_b.reply.quote_message_id.as_deref(), Some("om_b"));
        assert_eq!(turn_b.reply.sender_open_id.as_deref(), Some("ou_b"));
        assert_ne!(turn_a.turn_id, turn_b.turn_id);

        let stored_a = beam_core::read_turn_record(&paths, "s-turn", &turn_a.turn_id)
            .expect("read turn A")
            .expect("turn A exists");
        assert_eq!(stored_a, turn_a);
        maybe_remove_dir(&paths.root().to_path_buf());
    }

    #[tokio::test]
    async fn projection_updates_session_but_not_the_frozen_record() {
        let paths = temp_paths("turn-projection");
        let state = make_state(paths.clone(), HashMap::new());
        let mut session = make_session("s-projection");
        session.lark_app_id = "app-1".to_string();
        state
            .sessions
            .lock()
            .await
            .insert(session.session_id.clone(), session.clone());

        let turn = begin_lark_input_turn(&state, &session, &parsed("om_1", "ou_1"))
            .await
            .expect("turn");
        project_input_turn(&state, "s-projection", &turn, "hello")
            .await
            .expect("project");

        let stored = state
            .sessions
            .lock()
            .await
            .get("s-projection")
            .cloned()
            .expect("session");
        assert_eq!(
            stored.current_turn_id.as_deref(),
            Some(turn.turn_id.as_str())
        );
        assert_eq!(stored.last_cli_input.as_deref(), Some("hello"));
        assert_eq!(turn.reply.quote_message_id.as_deref(), Some("om_1"));
        maybe_remove_dir(&paths.root().to_path_buf());
    }

    #[tokio::test]
    async fn prompt_turn_records_owner_fallback_without_inventing_sender() {
        let paths = temp_paths("turn-prompt");
        let state = make_state(paths.clone(), HashMap::new());
        let mut session = make_session("s-prompt");
        session.lark_app_id = "app-1".to_string();
        session.owner_open_id = Some("ou_owner".to_string());
        session.quote_target_id = None;
        session.quote_target_sender_open_id = None;

        let turn = begin_prompt_turn(
            &state,
            &session,
            "prompt-turn-1",
            beam_core::TurnOrigin::InitialPrompt,
        )
        .await
        .expect("prompt turn");
        assert_eq!(turn.reply.sender_open_id, None);
        assert_eq!(
            turn.reply.owner_fallback_open_id.as_deref(),
            Some("ou_owner")
        );
        assert_eq!(turn.dispatch, DispatchState::Prepared);
        maybe_remove_dir(&paths.root().to_path_buf());
    }
}
