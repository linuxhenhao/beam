use super::*;

pub(crate) struct SessionCreateSpec {
    pub(crate) title: String,
    pub(crate) chat_id: String,
    pub(crate) chat_type: Option<String>,
    pub(crate) root_message_id: String,
    pub(crate) quote_target_id: Option<String>,
    pub(crate) scope: SessionScope,
    pub(crate) thread_id: Option<String>,
    pub(crate) working_dir: String,
    pub(crate) cli_id: String,
    pub(crate) cli_bin: String,
    pub(crate) cgroup_slice: Option<String>,
    pub(crate) cli_args: Vec<String>,
    pub(crate) prompt: String,
    pub(crate) lark_app_id: String,
    pub(crate) owner_open_id: Option<String>,
    pub(crate) locale: Option<String>,
    pub(crate) adopted_from: Option<AdoptedFrom>,
}

pub(crate) fn next_session_turn_id() -> String {
    Uuid::new_v4().simple().to_string()
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_session_create_spec_from_bot(
    bot: &BotConfig,
    title: String,
    chat_id: String,
    chat_type: Option<String>,
    root_message_id: String,
    quote_target_id: Option<String>,
    scope: SessionScope,
    thread_id: Option<String>,
    working_dir: String,
    prompt: String,
    lark_app_id: String,
    owner_open_id: Option<String>,
    locale: Option<String>,
    adopted_from: Option<AdoptedFrom>,
) -> SessionCreateSpec {
    SessionCreateSpec {
        title,
        chat_id,
        chat_type,
        root_message_id,
        quote_target_id,
        scope,
        thread_id,
        working_dir,
        cli_id: bot.cli_id.clone(),
        cli_bin: bot.cli_bin.clone().unwrap_or_else(|| bot.cli_id.clone()),
        cgroup_slice: bot.cgroup_slice.clone(),
        cli_args: bot.cli_args.clone(),
        prompt,
        lark_app_id,
        owner_open_id,
        locale,
        adopted_from,
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_session_create_spec_from_pending(
    pending: &dir_select::PendingCreateSession,
    title: String,
    chat_id: String,
    chat_type: Option<String>,
    root_message_id: String,
    quote_target_id: Option<String>,
    scope: SessionScope,
    thread_id: Option<String>,
    working_dir: String,
    prompt: String,
    lark_app_id: String,
    owner_open_id: Option<String>,
    locale: Option<String>,
    adopted_from: Option<AdoptedFrom>,
) -> SessionCreateSpec {
    SessionCreateSpec {
        title,
        chat_id,
        chat_type,
        root_message_id,
        quote_target_id,
        scope,
        thread_id,
        working_dir,
        cli_id: pending.cli_id.clone(),
        cli_bin: pending.cli_bin.clone(),
        cgroup_slice: pending.cgroup_slice.clone(),
        cli_args: pending.cli_args.clone(),
        prompt,
        lark_app_id,
        owner_open_id,
        locale,
        adopted_from,
    }
}

fn resolve_direct_create_working_dir(
    bot: &BotConfig,
    daemon_working_dirs: &[String],
    working_dir_override: Option<&str>,
) -> String {
    working_dir_override
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| {
            dir_select::determine_root_working_dir(bot.working_dir.as_deref(), daemon_working_dirs)
        })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_direct_create_session_spec_from_bot(
    bot: &BotConfig,
    daemon_working_dirs: &[String],
    working_dir_override: Option<String>,
    title: String,
    chat_id: String,
    chat_type: Option<String>,
    root_message_id: String,
    quote_target_id: Option<String>,
    scope: SessionScope,
    thread_id: Option<String>,
    prompt: String,
    lark_app_id: String,
    owner_open_id: Option<String>,
    locale: Option<String>,
    adopted_from: Option<AdoptedFrom>,
) -> SessionCreateSpec {
    let working_dir = resolve_direct_create_working_dir(
        bot,
        daemon_working_dirs,
        working_dir_override.as_deref(),
    );
    SessionCreateSpec {
        title,
        chat_id,
        chat_type,
        root_message_id,
        quote_target_id,
        scope,
        thread_id,
        working_dir,
        cli_id: bot.cli_id.clone(),
        cli_bin: bot.cli_bin.clone().unwrap_or_else(|| bot.cli_id.clone()),
        cgroup_slice: bot.cgroup_slice.clone(),
        cli_args: bot.cli_args.clone(),
        prompt,
        lark_app_id,
        owner_open_id,
        locale,
        adopted_from,
    }
}

pub(crate) async fn create_session_internal(
    state: &AppState,
    spec: SessionCreateSpec,
) -> Result<SessionSummary> {
    let session_id = Uuid::new_v4().to_string();
    let prompt_turn_id = (!spec.prompt.is_empty()).then(next_session_turn_id);
    let strict_turn_attribution = beam_core::cli_specs::supports_turn_attribution(&spec.cli_id);
    // Resolve backend at create time (adopt → bot → daemon default); restore
    // only reads the persisted value.
    let (backend_kind, herdr_session) = crate::backend::resolve_session_backend(
        state,
        &spec.lark_app_id,
        spec.adopted_from.as_ref(),
    );

    // Resolve bot identity (skip for "local" sessions).
    let (bot_name, bot_open_id) = if spec.lark_app_id == "local" {
        (None, None)
    } else {
        load_bot_identity(&state.paths, &spec.lark_app_id)
    };

    let session = Session {
        worker_generation: 0,
        session_id: session_id.clone(),
        backend_kind,
        herdr_session: herdr_session.clone(),
        herdr_workspace_id: None,
        herdr_pane_id: None,
        title: spec.title.clone(),
        chat_id: spec.chat_id.clone(),
        chat_type: spec.chat_type.clone(),
        root_message_id: spec.root_message_id.clone(),
        quote_target_id: spec.quote_target_id.clone(),
        scope: spec.scope,
        thread_id: spec.thread_id.clone(),
        status: SessionStatus::Active,
        created_at: Utc::now(),
        closed_at: None,
        working_dir: Some(spec.working_dir.clone()),
        lark_app_id: spec.lark_app_id.clone(),
        owner_open_id: spec.owner_open_id.clone(),
        quote_target_sender_open_id: spec.owner_open_id.clone(),
        worker_pid: None,
        cli_id: Some(spec.cli_id.clone()),
        cli_bin: Some(spec.cli_bin.clone()),
        cgroup_slice: spec.cgroup_slice.clone(),
        cli_args: spec.cli_args.clone(),
        cli_session_id: None,
        last_cli_input: None,
        stream_card_id: None,
        stream_card_nonce: None,
        display_mode: None,
        current_screen: None,
        last_screen_status: None,
        usage_limit: None,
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
        adopted_from: spec.adopted_from.clone(),
        bot_name: bot_name.clone(),
        bot_open_id: bot_open_id.clone(),
        disable_cli_bypass: false,
        initial_prompt: None,
        model: None,
        locale: spec.locale.clone(),
        resume_session_id: None,
        agent_attention: None,
        current_turn_id: prompt_turn_id.clone(),
        strict_turn_attribution,
    };
    {
        let snapshot = {
            let mut sessions = state.sessions.lock().await;
            sessions.insert(session_id.clone(), session.clone());
            sessions.clone()
        };
        persist_sessions(state, &snapshot).await?;
    }
    let init = InitConfig {
        worker_generation: 0,
        session_id,
        backend_kind,
        herdr_session,
        herdr_workspace_id: None,
        herdr_pane_id: None,
        title: spec.title,
        chat_id: spec.chat_id,
        root_message_id: spec.root_message_id,
        working_dir: spec.working_dir,
        cli_id: spec.cli_id,
        cli_bin: spec.cli_bin,
        cgroup_slice: spec.cgroup_slice,
        cli_args: spec.cli_args,
        prompt: spec.prompt.clone(),
        resume: false,
        cli_session_id: None,
        lark_app_secret: state
            .bots
            .get(&spec.lark_app_id)
            .map(|b| b.lark_app_secret.clone())
            .unwrap_or_default(),
        lark_app_id: spec.lark_app_id,
        prompt_turn_id,
        owner_open_id: spec.owner_open_id,
        adopted_from: spec.adopted_from,
        adopt_restored_from_metadata: false,
        screen_analyzer: state.config.screen_analyzer.clone(),
        bot_name: bot_name.clone(),
        bot_open_id: bot_open_id.clone(),
        disable_cli_bypass: false,
        initial_prompt: (!spec.prompt.is_empty()).then_some(spec.prompt),
        model: None,
        locale: spec.locale,
        resume_session_id: None,
        strict_turn_attribution,
    };
    spawn_worker(state.clone(), session.clone(), init).await?;
    Ok(SessionSummary::from(&session))
}

pub(crate) async fn await_session_final_output(
    state: &AppState,
    session_id: &str,
    timeout: Duration,
    cancel_token: Option<&tokio_util::sync::CancellationToken>,
) -> Result<String> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let snapshot = {
            let sessions = state.sessions.lock().await;
            sessions.get(session_id).cloned()
        };
        let Some(session) = snapshot else {
            anyhow::bail!("workflow session not found: {}", session_id);
        };
        if let Some(output) = session.last_final_output.clone() {
            return Ok(output);
        }
        if session.status == SessionStatus::Closed {
            anyhow::bail!(
                "workflow session closed before final output: {}",
                session_id
            );
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!(
                "workflow session timed out waiting for final output: {}",
                session_id
            );
        }
        let sleep = tokio::time::sleep(Duration::from_millis(200));
        if let Some(token) = cancel_token {
            tokio::select! {
                _ = token.cancelled() => {
                    anyhow::bail!("workflow activity cancelled");
                }
                _ = sleep => {}
            }
        } else {
            sleep.await;
        }
    }
}

#[cfg(test)]
#[path = "session_creation_tests.rs"]
mod tests;
