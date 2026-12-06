use crate::*;
use beam_core::{ScheduleChatType, SessionScope};

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_schedule_task(
    state: &AppState,
    task_id: &str,
    prompt: &str,
    working_dir: &str,
    chat_id: &str,
    lark_app_id: Option<&str>,
    root_message_id: Option<&str>,
    scope: Option<&str>,
    chat_type: Option<&ScheduleChatType>,
    _task_name: &str,
) -> Result<()> {
    let lark_app_id = lark_app_id.unwrap_or("local");
    let bot = state
        .bots
        .get(lark_app_id)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("bot not found for schedule task {}", task_id))?;

    // Create session for this schedule execution
    let session_id = Uuid::new_v4().to_string();
    let scope = match scope.unwrap_or("chat") {
        "thread" => SessionScope::Thread,
        _ => SessionScope::Chat,
    };
    let chat_type_str = match chat_type {
        Some(ScheduleChatType::Group) => Some("group"),
        Some(ScheduleChatType::P2p) => Some("p2p"),
        Some(ScheduleChatType::TopicGroup) => Some("topicGroup"),
        None => None,
    };
    let session = Session {
        worker_generation: 0,
        strict_turn_attribution: beam_core::cli_specs::supports_turn_attribution(&bot.cli_id),
        session_id: session_id.clone(),
        backend_kind: BackendKind::Zellij,
        herdr_session: None,
        herdr_workspace_id: None,
        herdr_pane_id: None,
        title: format!("schedule:{}", task_id),
        chat_id: chat_id.to_string(),
        root_message_id: root_message_id.unwrap_or(chat_id).to_string(),
        chat_type: chat_type_str.map(|s| s.to_string()),
        scope,
        status: SessionStatus::Active,
        created_at: Utc::now(),
        working_dir: Some(working_dir.to_string()),
        lark_app_id: lark_app_id.to_string(),
        cli_id: Some(bot.cli_id.clone()),
        cli_bin: bot.cli_bin.clone(),
        cgroup_slice: bot.cgroup_slice.clone(),
        owner_open_id: Some(String::new()),
        quote_target_sender_open_id: None,
        bot_name: None,
        bot_open_id: None,
        cli_session_id: None,
        last_cli_input: None,
        stream_card_id: None,
        stream_card_nonce: None,
        display_mode: None,
        current_screen: None,
        current_image_key: None,
        tui_prompt_card_id: None,
        tui_prompt_options: Vec::new(),
        tui_prompt_multi_select: None,
        tui_toggled_indices: Vec::new(),
        pending_response_card_id: None,
        pending_response_card_state: None,
        pending_response_card_turn_id: None,
        last_patched_response_card_id: None,
        terminal_url: None,
        last_final_output_turn_id: None,
        last_final_output: None,
        last_explicit_send_at: None,
        adopted_from: None,
        model: None,
        locale: None,
        resume_session_id: None,
        disable_cli_bypass: false,
        initial_prompt: None,
        thread_id: None,
        usage_limit: None,
        cli_args: Vec::new(),
        quote_target_id: None,
        worker_pid: None,
        last_screen_status: None,
        closed_at: None,
        agent_attention: None,
        current_turn_id: None,
    };

    // Persist session
    {
        let mut sessions = state.sessions.lock().await;
        sessions.insert(session_id.clone(), session.clone());
        let snapshot = sessions.clone();
        drop(sessions);
        persist_sessions(state, &snapshot).await?;
    }

    // Build init config and spawn worker
    let init = build_init_from_session(&session, &state.config, &state.bots)?;
    spawn_worker(state.clone(), session.clone(), init).await?;

    // Send the schedule prompt as input
    let turn_id = Uuid::new_v4().to_string();
    let turn = beam_core::TurnRecord::new(
        session.session_id.clone(),
        turn_id.clone(),
        beam_core::TurnOrigin::Schedule,
        crate::turn_runtime::turn_reply_context(
            &session,
            session.quote_target_id.clone(),
            session.quote_target_sender_open_id.clone(),
            session.chat_type.clone(),
        ),
    );
    crate::turn_runtime::persist_turn(state, &turn).await?;
    crate::turn_runtime::project_input_turn(state, &session_id, &turn, prompt).await?;
    let msg = DaemonToWorker::Message {
        content: prompt.to_string(),
        turn_id,
        origin: beam_core::TurnOrigin::Schedule,
    };
    send_worker_message(&state.workers, &session_id, &msg).await?;
    crate::turn_runtime::mark_turn_dispatch(state, turn, beam_core::DispatchState::Submitted)
        .await?;

    Ok(())
}
