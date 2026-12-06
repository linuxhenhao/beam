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
    pub(crate) backend_override: Option<BackendKind>,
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
        backend_override: None,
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
        backend_override: None,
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
        backend_override: None,
    }
}

pub(crate) async fn create_session_internal(
    state: &AppState,
    spec: SessionCreateSpec,
) -> Result<SessionSummary> {
    let session_id = Uuid::new_v4().to_string();
    let prompt_turn_id = (!spec.prompt.is_empty()).then(next_session_turn_id);
    create_session_internal_with_ids(state, spec, session_id, prompt_turn_id).await
}

/// Same creation path as [`create_session_internal`], but with caller-owned
/// session/turn ids so a schedule run can persist its claim before spawning.
pub(crate) async fn create_session_internal_with_ids(
    state: &AppState,
    spec: SessionCreateSpec,
    session_id: String,
    prompt_turn_id: Option<String>,
) -> Result<SessionSummary> {
    let strict_turn_attribution = beam_core::cli_specs::supports_turn_attribution(&spec.cli_id);
    // Resolve backend at create time (adopt → bot → daemon default); restore
    // only reads the persisted value.
    let (backend_kind, herdr_session) = match spec.backend_override {
        Some(backend) => (backend, None),
        None => crate::backend::resolve_session_backend(
            state,
            &spec.lark_app_id,
            spec.adopted_from.as_ref(),
        ),
    };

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

/// Result of waiting for one exact turn.
#[derive(Debug, Clone)]
pub(crate) struct TurnCompletion {
    pub execution: beam_core::RunExecutionState,
    pub delivery: beam_core::RunDeliveryState,
    pub output: Option<String>,
}

/// Wait for exactly `turn_id` to reach a terminal execution state, then read
/// that turn's publication outcome. Unlike [`await_session_final_output`],
/// another turn's recent final output is never accepted as completion.
///
/// Turn records and publication ledgers are read from disk on every poll so a
/// lost notification cannot strand the waiter. A deadline returns a traceable
/// timeout; the turn/run records are retained for late results.
pub(crate) async fn await_turn_completion(
    state: &AppState,
    session_id: &str,
    turn_id: &str,
    deadline: tokio::time::Instant,
    cancel_token: Option<&tokio_util::sync::CancellationToken>,
) -> Result<TurnCompletion> {
    loop {
        let paths = state.paths.clone();
        let sid = session_id.to_string();
        let tid = turn_id.to_string();
        let record =
            tokio::task::spawn_blocking(move || beam_core::read_turn_record(&paths, &sid, &tid))
                .await??;
        let Some(record) = record else {
            anyhow::bail!("turn {} not found for session {}", turn_id, session_id);
        };

        let execution = effective_execution(&record);
        if execution.is_terminal() {
            let delivery = delivery_state_for_turn(state, session_id, turn_id).await;
            if execution.is_unknown()
                || delivery.is_unknown()
                || delivery.is_settleable()
                || matches!(execution, beam_core::RunExecutionState::Failed { .. })
                || matches!(execution, beam_core::RunExecutionState::Cancelled)
            {
                return Ok(TurnCompletion {
                    execution,
                    delivery,
                    output: record.execution_output.clone(),
                });
            }
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            let (execution, delivery) = match execution {
                beam_core::RunExecutionState::OutputReady { output_ref } => (
                    beam_core::RunExecutionState::OutputReady { output_ref },
                    beam_core::RunDeliveryState::Unknown {
                        reason: "turn completed but delivery did not settle before the deadline"
                            .to_string(),
                    },
                ),
                other if other.is_terminal() => (
                    other,
                    beam_core::RunDeliveryState::Unknown {
                        reason: "turn finished but delivery did not settle before the deadline"
                            .to_string(),
                    },
                ),
                _ => (
                    beam_core::RunExecutionState::Timeout,
                    beam_core::RunDeliveryState::Unknown {
                        reason: "turn did not reach a terminal execution state before the deadline"
                            .to_string(),
                    },
                ),
            };
            return Ok(TurnCompletion {
                execution,
                delivery,
                output: record.execution_output.clone(),
            });
        }

        let sleep = tokio::time::sleep(Duration::from_millis(200));
        if let Some(token) = cancel_token {
            tokio::select! {
                _ = token.cancelled() => {
                    return Ok(TurnCompletion {
                        execution: beam_core::RunExecutionState::Unknown {
                            reason: Some("turn wait cancelled".to_string()),
                        },
                        delivery: beam_core::RunDeliveryState::Unknown {
                            reason: "turn wait cancelled".to_string(),
                        },
                        output: record.execution_output.clone(),
                    });
                }
                _ = sleep => {}
            }
        } else {
            sleep.await;
        }
    }
}

fn effective_execution(record: &beam_core::TurnRecord) -> beam_core::RunExecutionState {
    match (&record.execution, &record.dispatch) {
        (beam_core::TurnExecutionState::Failed { reason }, _) => {
            beam_core::RunExecutionState::Failed {
                reason: reason.clone(),
            }
        }
        (beam_core::TurnExecutionState::Cancelled, _) => beam_core::RunExecutionState::Cancelled,
        (beam_core::TurnExecutionState::Unknown { reason }, _) => {
            beam_core::RunExecutionState::Unknown {
                reason: reason.clone(),
            }
        }
        (beam_core::TurnExecutionState::OutputReady, _) => {
            beam_core::RunExecutionState::OutputReady { output_ref: None }
        }
        (beam_core::TurnExecutionState::Running, DispatchState::SubmitFailed { reason }) => {
            beam_core::RunExecutionState::Failed {
                reason: reason.clone(),
            }
        }
        (beam_core::TurnExecutionState::Running, DispatchState::SubmitUnknown { reason }) => {
            beam_core::RunExecutionState::Unknown {
                reason: reason.clone(),
            }
        }
        (beam_core::TurnExecutionState::Running, _) => beam_core::RunExecutionState::Running,
    }
}

async fn delivery_state_for_turn(
    state: &AppState,
    session_id: &str,
    turn_id: &str,
) -> beam_core::RunDeliveryState {
    match final_publication_for_turn(&state.paths, session_id, turn_id).await {
        Ok(Some(publication)) => map_publication_delivery(&publication),
        Ok(None) => {
            let local = {
                let sessions = state.sessions.lock().await;
                sessions
                    .get(session_id)
                    .map(|session| session.lark_app_id == "local")
                    .unwrap_or(false)
            };
            if local {
                beam_core::RunDeliveryState::NotRequired
            } else {
                beam_core::RunDeliveryState::Pending
            }
        }
        Err(_) => beam_core::RunDeliveryState::Unknown {
            reason: "publication ledger read failed".to_string(),
        },
    }
}

fn map_publication_delivery(publication: &Publication) -> beam_core::RunDeliveryState {
    match &publication.main.state {
        DeliveryState::Confirmed { .. } => {
            let has_errors = publication.attachments.iter().any(|step| {
                !matches!(
                    step.state,
                    DeliveryState::Confirmed { .. } | DeliveryState::Prepared
                )
            });
            if has_errors {
                beam_core::RunDeliveryState::Partial {
                    reason: Some("one or more attachments did not confirm".to_string()),
                }
            } else {
                beam_core::RunDeliveryState::Delivered
            }
        }
        DeliveryState::Unknown { reason } => beam_core::RunDeliveryState::Unknown {
            reason: reason.clone(),
        },
        DeliveryState::Failed { reason } => beam_core::RunDeliveryState::Failed {
            reason: reason.clone(),
        },
        DeliveryState::Prepared
        | DeliveryState::InFlight
        | DeliveryState::RetryableFailure { .. } => beam_core::RunDeliveryState::Pending,
    }
}

#[cfg(test)]
#[path = "session_creation_tests.rs"]
mod tests;
