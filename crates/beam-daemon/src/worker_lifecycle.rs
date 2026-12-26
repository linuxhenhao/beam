use super::worker_health::{WORKER_READY_TIMEOUT, run_worker_ready_watchdog};
use super::*;

pub(crate) async fn spawn_worker(
    state: AppState,
    session: Session,
    init: InitConfig,
) -> Result<()> {
    let mut init = init;
    let prompt_turn = if let Some(turn_id) = init.prompt_turn_id.clone()
        && !init.prompt.trim().is_empty()
    {
        Some(
            crate::turn_runtime::begin_prompt_turn(
                &state,
                &session,
                &turn_id,
                beam_core::TurnOrigin::InitialPrompt,
            )
            .await?,
        )
    } else {
        None
    };
    let generation = reserve_worker_generation(&state, &session.session_id).await?;
    init.worker_generation = generation;
    if let Some(mut turn) = prompt_turn {
        turn.input_generation = generation;
        crate::turn_runtime::persist_turn(&state, &turn).await?;
    }

    // Herdr is fail-closed: probe before every herdr worker spawn.
    if init.backend_kind == BackendKind::Herdr
        && let probe = crate::herdr_probe::probe_herdr(&state.config).await?
    {
        info!(session = %session.session_id, herdr_version = %probe.version, "herdr probe ok");
    }
    tokio::fs::create_dir_all(state.paths.run_dir()).await?;
    let init_path = state.paths.worker_init_json(&session.session_id);
    tokio::fs::write(&init_path, serde_json::to_vec_pretty(&init)?).await?;

    let mut child = Command::new(&state.options.worker_exe)
        .arg("__worker")
        .arg("--init-path")
        .arg(&init_path)
        // The daemon itself may have been started from inside a session (e.g.
        // `beam restart` issued by a session CLI) and thus carry that session's
        // env. Session-scoped vars must never leak into other sessions'
        // workers (they would misroute `beam send` / ask-hook resolution).
        .env_remove("BEAM_SESSION_ID")
        .env_remove("BEAM_CHAT_ID")
        .env_remove("BEAM_LARK_APP_ID")
        .env_remove("BEAM_ROOT_MESSAGE_ID")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .with_context(|| {
            format!(
                "failed to spawn worker via {}",
                state.options.worker_exe.display()
            )
        })?;

    let stdin = child.stdin.take().context("worker stdin was not piped")?;
    let stdout = child.stdout.take().context("worker stdout was not piped")?;
    let worker_pid = child.id();

    let persist_result = {
        let snapshot = {
            let mut sessions = state.sessions.lock().await;
            if let Some(entry) = sessions.get_mut(&session.session_id) {
                entry.worker_pid = worker_pid;
                // First turn of a prompt-driven session must mirror the
                // worker's turn id, otherwise an explicit send cannot mark
                // that turn as answered and the worker's final output is
                // delivered a second time.
                if let Some(turn_id) = init.prompt_turn_id.clone() {
                    entry.current_turn_id = Some(turn_id);
                    if !init.prompt.is_empty() {
                        entry.last_cli_input = Some(init.prompt.clone());
                    }
                }
            }
            sessions.clone()
        };
        persist_sessions(&state, &snapshot).await
    };
    if let Err(err) = persist_result {
        // Do not leave a live child behind or a PID that was never durably
        // committed: the caller sees a spawn failure and no worker.
        {
            let mut sessions = state.sessions.lock().await;
            if let Some(entry) = sessions.get_mut(&session.session_id)
                && entry.worker_generation == generation
            {
                entry.worker_pid = None;
            }
        }
        let _ = child.kill().await;
        let _ = child.wait().await;
        return Err(err);
    }

    let generation_is_current = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(&session.session_id)
            .map(|entry| entry.worker_generation == generation)
            .unwrap_or(false)
    };
    if !generation_is_current {
        let _ = child.kill().await;
        let _ = child.wait().await;
        anyhow::bail!(
            "worker generation {} for session {} was superseded during spawn",
            generation,
            session.session_id
        );
    }

    state.workers.lock().await.insert(
        session.session_id.clone(),
        WorkerHandle {
            child,
            generation,
            stdin: Arc::new(Mutex::new(stdin)),
        },
    );

    let session_id = session.session_id.clone();
    let session_id_for_task = session_id.clone();
    let watchdog_state = state.clone();
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let envelope = match serde_json::from_str::<WorkerEventEnvelope>(&line) {
                Ok(envelope) => envelope,
                Err(err) => {
                    warn!(
                        "failed to parse worker envelope for {}: {}",
                        session_id_for_task, err
                    );
                    continue;
                }
            };
            if !worker_event_is_current(
                &state,
                &session_id_for_task,
                generation,
                envelope.generation,
            )
            .await
            {
                debug!(
                    session = %session_id_for_task,
                    expected_generation = generation,
                    received_generation = envelope.generation,
                    "stale worker event discarded"
                );
                continue;
            }
            match envelope.payload {
                WorkerToDaemon::Ready {
                    zellij_session,
                    backend_kind,
                    herdr_workspace_id,
                    herdr_pane_id,
                    herdr_core_terminal,
                } => {
                    {
                        let external_host = current_external_host(&state).await;
                        let snapshot = {
                            let mut sessions = state.sessions.lock().await;
                            if let Some(entry) = sessions.get_mut(&session_id_for_task) {
                                // Zellij gets a web URL from Ready; Herdr/HerdrCore
                                // must NOT (card latch uses mux ids).
                                crate::backend::apply_ready_identity(
                                    entry,
                                    backend_kind,
                                    herdr_workspace_id.clone(),
                                    herdr_pane_id.clone(),
                                    herdr_core_terminal.clone(),
                                    (backend_kind == BackendKind::Zellij).then(|| {
                                        terminal_base_url(
                                            &external_host,
                                            state.config.web.proxy_base_port,
                                            &session_id_for_task,
                                        )
                                    }),
                                );
                            }
                            sessions.clone()
                        };
                        let _ = persist_sessions(&state, &snapshot).await;
                        // Record the zellij session name for this beam session
                        if !zellij_session.is_empty() {
                            info!(
                                "worker ready: beam session {} -> zellij session {}",
                                session_id_for_task, zellij_session
                            );
                        }
                        // Mark any attempt resume entries as ready (signal via web_port=1)
                        {
                            let mut resumes = state.attempt_resumes.lock().await;
                            for entry in resumes.values_mut() {
                                if entry.session_id == session_id_for_task
                                    && entry.web_port.is_none()
                                {
                                    entry.web_port = Some(1);
                                    entry.write_token = Some(String::new());
                                }
                            }
                        }
                    }
                    let _ =
                        patch_lark_streaming_card(&state, &session_id_for_task, "starting").await;
                    let _ =
                        resend_display_mode_after_worker_ready(&state, &session_id_for_task).await;
                }
                WorkerToDaemon::ScreenUpdate {
                    content,
                    status,
                    usage_limit,
                } => {
                    {
                        let snapshot = {
                            let mut sessions = state.sessions.lock().await;
                            if let Some(entry) = sessions.get_mut(&session_id_for_task) {
                                entry.current_screen = Some(content);
                                entry.last_screen_status = Some(status);
                                entry.usage_limit = usage_limit.clone();
                            }
                            sessions.clone()
                        };
                        let _ = persist_sessions(&state, &snapshot).await;
                    }
                    if let Some(usage_limit) = usage_limit.clone() {
                        arm_usage_limit_retry_timer(
                            state.clone(),
                            session_id_for_task.clone(),
                            usage_limit,
                        );
                    }
                    let _ = patch_lark_streaming_card(
                        &state,
                        &session_id_for_task,
                        screen_status_card_label(status),
                    )
                    .await;
                }
                WorkerToDaemon::ScreenshotUploaded {
                    image_key,
                    status,
                    usage_limit,
                    turn_id,
                } => {
                    // Compare-and-swap (CAS) guard: only accept screenshot
                    // uploads when the session is Active and the turn_id
                    // matches the session's current_turn_id.
                    let cas_ok = match &turn_id {
                        Some(tid) => {
                            let (sess_status, sess_turn) = {
                                let sessions = state.sessions.lock().await;
                                let entry = match sessions.get(&session_id_for_task) {
                                    Some(e) => e,
                                    None => {
                                        debug!(
                                            component = "worker_lifecycle",
                                            operation = "screenshot_cas",
                                            outcome = "discarded",
                                            session_id = %session_id_for_task,
                                            received_turn = %tid,
                                            "ScreenshotUploaded discarded: session not found"
                                        );
                                        continue;
                                    }
                                };
                                (entry.status, entry.current_turn_id.clone())
                            };
                            if sess_status != SessionStatus::Active {
                                debug!(
                                    component = "worker_lifecycle",
                                    operation = "screenshot_cas",
                                    outcome = "discarded",
                                    session_id = %session_id_for_task,
                                    session_status = ?sess_status,
                                    received_turn = %tid,
                                    current_turn = ?sess_turn,
                                    "ScreenshotUploaded discarded: session not Active"
                                );
                                continue;
                            }
                            if sess_turn.as_deref() != Some(tid.as_str()) {
                                debug!(
                                    component = "worker_lifecycle",
                                    operation = "screenshot_cas",
                                    outcome = "discarded",
                                    session_id = %session_id_for_task,
                                    received_turn = %tid,
                                    current_turn = ?sess_turn,
                                    "ScreenshotUploaded discarded: turn_id mismatch"
                                );
                                continue;
                            }
                            true
                        }
                        None => {
                            // No turn_id from old worker; use existing path.
                            true
                        }
                    };
                    if cas_ok {
                        {
                            let snapshot = {
                                let mut sessions = state.sessions.lock().await;
                                if let Some(entry) = sessions.get_mut(&session_id_for_task) {
                                    entry.current_image_key = Some(image_key);
                                    entry.last_screen_status = Some(status);
                                    entry.usage_limit = usage_limit.clone();
                                }
                                sessions.clone()
                            };
                            let _ = persist_sessions(&state, &snapshot).await;
                        }
                        if let Some(usage_limit) = usage_limit.clone() {
                            arm_usage_limit_retry_timer(
                                state.clone(),
                                session_id_for_task.clone(),
                                usage_limit,
                            );
                        }
                        let _ = patch_lark_streaming_card(
                            &state,
                            &session_id_for_task,
                            screen_status_card_label(status),
                        )
                        .await;
                    }
                }
                WorkerToDaemon::CliSessionId { cli_session_id } => {
                    let snapshot = {
                        let mut sessions = state.sessions.lock().await;
                        if let Some(entry) = sessions.get_mut(&session_id_for_task) {
                            entry.cli_session_id = Some(cli_session_id);
                        }
                        sessions.clone()
                    };
                    let _ = persist_sessions(&state, &snapshot).await;
                }
                WorkerToDaemon::TuiPrompt {
                    description,
                    options,
                    multi_select,
                } => {
                    if ask::has_pending_ask_for_session(&state, &session_id_for_task).await {
                        tracing::debug!(
                            session_id = %session_id_for_task,
                            "suppressing L2 TuiPrompt card while L1 AskCard is active"
                        );
                        continue;
                    }
                    let snapshot = {
                        let sessions = state.sessions.lock().await;
                        sessions.get(&session_id_for_task).cloned()
                    };
                    if let Some(session) = snapshot
                        && session.lark_app_id != "local"
                        && session.tui_prompt_card_id.is_none()
                        && !session.root_message_id.is_empty()
                        && let Some(bot) = state.bots.get(&session.lark_app_id)
                    {
                        match lark_reply_card_with_opts(
                            &state,
                            bot,
                            &session.root_message_id,
                            &build_tui_prompt_card(
                                &session.root_message_id,
                                &session.session_id,
                                &description,
                                &options,
                                multi_select,
                                &[],
                                session.locale.as_deref(),
                            ),
                            session.scope == SessionScope::Thread,
                        )
                        .await
                        {
                            Ok(card_id) => {
                                let snapshot = {
                                    let mut sessions = state.sessions.lock().await;
                                    if let Some(entry) = sessions.get_mut(&session_id_for_task) {
                                        entry.tui_prompt_card_id = Some(card_id);
                                        entry.tui_prompt_options = options.clone();
                                        entry.tui_prompt_multi_select = Some(multi_select);
                                        entry.tui_toggled_indices.clear();
                                    }
                                    sessions.clone()
                                };
                                let _ = persist_sessions(&state, &snapshot).await;
                            }
                            Err(err) => warn!(
                                "failed to deliver tui prompt card for {}: {}",
                                session_id_for_task, err
                            ),
                        }
                    }
                }
                WorkerToDaemon::TuiPromptResolved { selected_text } => {
                    let snapshot = {
                        let sessions = state.sessions.lock().await;
                        sessions.get(&session_id_for_task).cloned()
                    };
                    if let Some(session) = snapshot {
                        if let Some(card_id) = session.tui_prompt_card_id.as_deref()
                            && session.lark_app_id != "local"
                            && let Some(bot) = state.bots.get(&session.lark_app_id)
                        {
                            let _ = lark_update_card(
                                &state,
                                bot,
                                card_id,
                                &build_tui_prompt_resolved_card(
                                    selected_text.as_deref(),
                                    session.locale.as_deref(),
                                ),
                            )
                            .await;
                        }
                        let snapshot = {
                            let mut sessions = state.sessions.lock().await;
                            if let Some(entry) = sessions.get_mut(&session_id_for_task) {
                                entry.tui_prompt_card_id = None;
                                entry.tui_prompt_options.clear();
                                entry.tui_prompt_multi_select = None;
                                entry.tui_toggled_indices.clear();
                            }
                            sessions.clone()
                        };
                        let _ = persist_sessions(&state, &snapshot).await;
                    }
                }
                WorkerToDaemon::PromptReady => {
                    {
                        let snapshot = {
                            let mut sessions = state.sessions.lock().await;
                            if let Some(entry) = sessions.get_mut(&session_id_for_task) {
                                entry.last_screen_status = Some(ScreenStatus::Idle);
                            }
                            sessions.clone()
                        };
                        let _ = persist_sessions(&state, &snapshot).await;
                    }
                    let _ = patch_lark_streaming_card(&state, &session_id_for_task, "idle").await;
                }
                WorkerToDaemon::FinalOutput {
                    content,
                    turn_id,
                    kind,
                    user_text,
                } => {
                    let Some(turn_key) = final_output_turn_key(&session_id_for_task, &turn_id)
                    else {
                        continue;
                    };
                    if let Err(err) = crate::turn_runtime::mark_turn_output_ready(
                        &state,
                        &session_id_for_task,
                        &turn_id,
                        Some(&content),
                    )
                    .await
                    {
                        warn!(
                            "failed to record output-ready turn {} for {}: {}",
                            turn_id, session_id_for_task, err
                        );
                    }
                    if let Ok(Some(publication)) =
                        final_publication_for_turn(&state.paths, &session_id_for_task, &turn_id)
                            .await
                    {
                        info!(
                            "worker final for {} turn {} skipped: ledger already has final publication {}",
                            session_id_for_task, turn_id, publication.publication_id
                        );
                        continue;
                    }
                    {
                        let sessions_snapshot = {
                            let mut sessions = state.sessions.lock().await;
                            let Some(entry) = sessions.get_mut(&session_id_for_task) else {
                                continue;
                            };
                            if should_skip_worker_final_output(entry, &turn_id) {
                                continue;
                            }
                            entry.last_screen_status = Some(ScreenStatus::Idle);
                            sessions.clone()
                        };
                        let mut inflight = state.inflight_final_output_turns.lock().await;
                        if !inflight.insert(turn_key.clone()) {
                            continue;
                        }
                        let _ = persist_sessions(&state, &sessions_snapshot).await;
                    };
                    let _ = patch_lark_streaming_card(&state, &session_id_for_task, "idle").await;
                    schedule_final_output_delivery(
                        state.clone(),
                        session_id_for_task.clone(),
                        content,
                        Some(turn_id),
                        kind,
                        user_text,
                        0,
                    );
                }
                WorkerToDaemon::UserNotify { message } => {
                    let snapshot = {
                        let sessions = state.sessions.lock().await;
                        sessions.get(&session_id_for_task).cloned()
                    };
                    if let Some(session) = snapshot
                        && session.lark_app_id != "local"
                        && let Some(bot) = state.bots.get(&session.lark_app_id)
                    {
                        let _ = match session.scope {
                            SessionScope::Thread if !session.root_message_id.is_empty() => {
                                lark_reply_message_with_opts(
                                    &state,
                                    bot,
                                    &session.root_message_id,
                                    &message,
                                    true,
                                )
                                .await
                            }
                            _ => {
                                lark_send_chat_message(&state, bot, &session.chat_id, &message)
                                    .await
                            }
                        };
                    }
                }
                WorkerToDaemon::TranscriptChoices { candidates, .. } => {
                    let snapshot = {
                        let sessions = state.sessions.lock().await;
                        sessions.get(&session_id_for_task).cloned()
                    };
                    let mut card_sent = false;
                    if let Some(ref session) = snapshot
                        && session.lark_app_id != "local"
                        && !session.root_message_id.is_empty()
                        && let Some(bot) = state.bots.get(&session.lark_app_id)
                    {
                        info!(
                            "sending transcript select card for session {} with {} candidates",
                            session_id_for_task,
                            candidates.len()
                        );
                        let card = build_transcript_select_card(
                            &session.root_message_id,
                            &session.session_id,
                            &candidates,
                            session.locale.as_deref(),
                        );
                        if let Err(err) = lark_reply_card_with_opts(
                            &state,
                            bot,
                            &session.root_message_id,
                            &card,
                            session.scope == SessionScope::Thread,
                        )
                        .await
                        {
                            warn!(
                                "failed to send transcript select card for {}: {}",
                                session_id_for_task, err
                            );
                        }
                        card_sent = true;
                    }
                    if !card_sent {
                        debug!(
                            "transcript choices received but card cannot be sent: session={} lark_app_id={:?} root_msg={} bot_exists={}",
                            session_id_for_task,
                            snapshot
                                .as_ref()
                                .map(|s| s.lark_app_id.as_str())
                                .unwrap_or("none"),
                            snapshot
                                .as_ref()
                                .map(|s| s.root_message_id.as_str())
                                .unwrap_or("none"),
                            snapshot
                                .as_ref()
                                .and_then(|s| state.bots.get(&s.lark_app_id))
                                .is_some(),
                        );
                    }
                }
                WorkerToDaemon::AdoptPreamble {
                    user_text,
                    assistant_text,
                } => {
                    let snapshot = {
                        let sessions = state.sessions.lock().await;
                        sessions.get(&session_id_for_task).cloned()
                    };
                    if let Some(session) = snapshot
                        && session.lark_app_id != "local"
                        && let Some(bot) = state.bots.get(&session.lark_app_id)
                    {
                        let recipient_open_id =
                            final_output_footer_recipient_open_id(&state.paths, &session);
                        let card = build_contextual_reply_card(
                            "📜 /adopt 前最后一轮",
                            "📜 Last turn before /adopt",
                            Some(&user_text),
                            &assistant_text,
                            session.cli_id.as_deref().unwrap_or("助手"),
                            session.cli_id.as_deref().unwrap_or("Assistant"),
                            recipient_open_id.as_deref(),
                        );
                        if let Err(err) = lark_reply_card_with_opts(
                            &state,
                            bot,
                            &session.root_message_id,
                            &card,
                            session.scope == SessionScope::Thread,
                        )
                        .await
                        {
                            warn!(
                                "failed to deliver adopt preamble for {}: {}",
                                session_id_for_task, err
                            );
                        }
                    }
                }
                WorkerToDaemon::CliExit { code, signal } => {
                    // CLI/pane death is not a user close. Keep the beam
                    // session Active so the next inbound message reattaches
                    // (same as unexpected worker EOF). `/close` is what
                    // marks Closed.
                    warn!(
                        session = %session_id_for_task,
                        ?code,
                        ?signal,
                        "CLI exit reported; keeping session active for reattach"
                    );
                    {
                        let snapshot = {
                            let mut sessions = state.sessions.lock().await;
                            if let Some(entry) = sessions.get_mut(&session_id_for_task) {
                                apply_reported_cli_exit(entry);
                            }
                            sessions.clone()
                        };
                        let _ = persist_sessions(&state, &snapshot).await;
                    }
                    let _ =
                        patch_lark_streaming_card(&state, &session_id_for_task, "CLI 已断开").await;
                    break;
                }
                WorkerToDaemon::Error { message } => {
                    warn!("worker {} error: {}", session_id_for_task, message);
                }
                WorkerToDaemon::MuxAgentState {
                    state: agent_state,
                    agent_name: _,
                    pane_id,
                    message,
                } => {
                    let _ = crate::backend::handle_mux_agent_state(
                        &state,
                        &session_id_for_task,
                        &agent_state,
                        &pane_id,
                        message.as_deref(),
                    )
                    .await;
                }
                WorkerToDaemon::Heartbeat {
                    processing_since_ms,
                } => {
                    let was_unresponsive = {
                        let mut health = state.worker_health.lock().await;
                        let entry = health.entry(session_id_for_task.clone()).or_insert(
                            WorkerHealthEntry {
                                last_heartbeat: Instant::now(),
                                processing_since_ms: None,
                                unresponsive: false,
                            },
                        );
                        let was_unresponsive = entry.unresponsive;
                        entry.last_heartbeat = Instant::now();
                        entry.processing_since_ms = processing_since_ms;
                        entry.unresponsive = false;
                        was_unresponsive
                    };
                    if was_unresponsive {
                        info!(
                            "worker for session {} is responsive again",
                            session_id_for_task
                        );
                        // Restore the card label to the current screen status.
                        let status = {
                            let sessions = state.sessions.lock().await;
                            sessions
                                .get(&session_id_for_task)
                                .and_then(|s| s.last_screen_status)
                        };
                        if let Some(status) = status {
                            let _ = patch_lark_streaming_card(
                                &state,
                                &session_id_for_task,
                                screen_status_card_label(status),
                            )
                            .await;
                        }
                    }
                }
            }
        }

        // Worker stdout hit EOF: the worker process exited (graceful CliExit,
        // daemon-requested close/restart, or an unexpected kill/crash).
        handle_worker_eof(&state, &session_id_for_task, worker_pid, generation).await;
    });

    // Watchdog: if the worker never reports Ready (e.g. the terminal backend
    // hangs or dies during startup), surface the failure to the user instead
    // of leaving the session silently active.
    {
        let state = watchdog_state;
        let watchdog_session_id = session_id.clone();
        tokio::spawn(run_worker_ready_watchdog(
            state,
            watchdog_session_id,
            WORKER_READY_TIMEOUT,
            generation,
        ));
    }

    info!("spawned worker for session {}", session_id);
    Ok(())
}

/// Reserve the next worker generation and durably persist it before a spawn.
/// A failed write restores the previous value and aborts the spawn, so a
/// generation is never "active" in memory without being on disk.
async fn reserve_worker_generation(state: &AppState, session_id: &str) -> Result<u64> {
    let _writer = state.session_writer.lock().await;
    let (previous, generation, snapshot) = {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions
            .get_mut(session_id)
            .with_context(|| format!("session {} disappeared before worker spawn", session_id))?;
        let previous = entry.worker_generation;
        let generation = previous
            .checked_add(1)
            .context("worker generation counter exhausted")?;
        entry.worker_generation = generation;
        (previous, generation, sessions.clone())
    };
    if let Err(err) = write_session_store(&state.paths, snapshot).await {
        let mut sessions = state.sessions.lock().await;
        if let Some(entry) = sessions.get_mut(session_id)
            && entry.worker_generation == generation
        {
            entry.worker_generation = previous;
        }
        return Err(err);
    }
    Ok(generation)
}

/// CLI process exit is not a user close. Clear the worker pid and leave
/// the session Active so the next inbound message can reattach.
pub(crate) fn apply_reported_cli_exit(session: &mut Session) {
    session.worker_pid = None;
}

/// Called when a worker's stdout reaches EOF (the process exited). If the
/// workers table still holds *this* worker's handle, remove it so the next
/// `ensure_worker_for_session` respawns (resumes) the worker instead of
/// no-oping on a stale entry. Intentional teardowns (session already Closed
/// via `/close`, or the handle already removed by close/restart) are no-ops.
async fn handle_worker_eof(
    state: &AppState,
    session_id: &str,
    worker_pid: Option<u32>,
    generation: u64,
) {
    let removed = {
        let mut workers = state.workers.lock().await;
        let is_current = workers
            .get(session_id)
            .map(|h| h.generation == generation && h.child.id() == worker_pid)
            .unwrap_or(false);
        if is_current {
            workers.remove(session_id)
        } else {
            None
        }
    };
    let Some(mut handle) = removed else {
        return;
    };
    let _ = handle.child.wait().await;
    state.worker_health.lock().await.remove(session_id);
    let session_status = {
        let sessions = state.sessions.lock().await;
        sessions.get(session_id).map(|s| s.status)
    };
    if session_status != Some(SessionStatus::Active) {
        return;
    }
    // Worker process gone (CliExit, kill, or crash): keep the session
    // Active and let the next message revive it via ensure_worker.
    // build_init_from_session uses resume:true, so the new worker reattaches
    // to the still-live zellij session and CLI context is preserved.
    warn!(
        "worker for session {} exited; session kept active (next message will respawn it)",
        session_id
    );
    let snapshot = {
        let mut sessions = state.sessions.lock().await;
        if let Some(entry) = sessions.get_mut(session_id) {
            // A replacement worker may already own this session; never clear
            // its PID from the old worker's EOF.
            if entry.worker_generation == generation {
                entry.worker_pid = None;
            }
        }
        sessions.clone()
    };
    let _ = persist_sessions(state, &snapshot).await;
}

/// An event is admissible only when it was emitted by the worker process that
/// currently owns the session slot. Generation is checked at admission, not
/// just once when the reader task starts.
async fn worker_event_is_current(
    state: &AppState,
    session_id: &str,
    expected: u64,
    received: u64,
) -> bool {
    if expected != received {
        return false;
    }
    let workers = state.workers.lock().await;
    workers
        .get(session_id)
        .map(|handle| handle.generation == expected)
        .unwrap_or(false)
}

pub(crate) fn build_init_from_session(
    session: &Session,
    bots: &HashMap<String, BotConfig>,
) -> Result<InitConfig> {
    let lark_app_secret = bots
        .get(&session.lark_app_id)
        .map(|b| b.lark_app_secret.clone())
        .unwrap_or_default();
    Ok(InitConfig {
        session_id: session.session_id.clone(),
        backend_kind: session.backend_kind,
        herdr_session: session.herdr_session.clone(),
        herdr_workspace_id: session.herdr_workspace_id.clone(),
        herdr_pane_id: session.herdr_pane_id.clone(),
        herdr_core_terminal: session.herdr_core_terminal.clone(),
        title: session.title.clone(),
        chat_id: session.chat_id.clone(),
        root_message_id: session.root_message_id.clone(),
        working_dir: session
            .working_dir
            .clone()
            .context("session missing working_dir")?,
        cli_id: session.cli_id.clone().context("session missing cli_id")?,
        cli_bin: session.cli_bin.clone().context("session missing cli_bin")?,
        // cgroup slice is host config: prefer the live bot so a bots.json
        // edit applies on restart. Fall back to the session copy when the
        // bot is gone (e.g. local/API sessions).
        cgroup_slice: bots
            .get(&session.lark_app_id)
            .map(|b| b.cgroup_slice.clone())
            .unwrap_or_else(|| session.cgroup_slice.clone()),
        cli_args: session.cli_args.clone(),
        prompt: String::new(),
        resume: true,
        cli_session_id: session.cli_session_id.clone(),
        lark_app_id: session.lark_app_id.clone(),
        lark_app_secret,
        prompt_turn_id: None,
        owner_open_id: session.owner_open_id.clone(),
        adopted_from: session.adopted_from.clone(),
        adopt_restored_from_metadata: session.adopted_from.is_some(),
        bot_name: session.bot_name.clone(),
        bot_open_id: session.bot_open_id.clone(),
        worker_generation: session.worker_generation,
        disable_cli_bypass: session.disable_cli_bypass,
        initial_prompt: session.initial_prompt.clone(),
        model: session.model.clone(),
        locale: session.locale.clone(),
        resume_session_id: session.resume_session_id.clone(),
    })
}
pub(crate) async fn send_worker_message(
    workers: &Arc<Mutex<HashMap<String, WorkerHandle>>>,
    session_id: &str,
    msg: &DaemonToWorker,
) -> Result<()> {
    let line = serde_json::to_string(msg)?;
    let (write_result, handle_generation) = {
        let workers_guard = workers.lock().await;
        let handle = workers_guard
            .get(session_id)
            .with_context(|| format!("worker not running for session {}", session_id))?;
        let handle_generation = handle.generation;
        let mut stdin = handle.stdin.lock().await;
        let write = async {
            stdin.write_all(line.as_bytes()).await?;
            stdin.write_all(b"\n").await?;
            stdin.flush().await?;
            Ok::<(), std::io::Error>(())
        };
        (write.await, handle_generation)
    };
    match write_result {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::BrokenPipe => {
            // The worker process is gone but its handle lingered: drop the
            // stale entry so the next ensure_worker_for_session respawns
            // (resumes) the worker instead of no-oping, and surface the
            // failure to the caller instead of silently "succeeding".
            let removed = {
                let mut guard = workers.lock().await;
                let is_current = guard
                    .get(session_id)
                    .map(|handle| handle.generation == handle_generation)
                    .unwrap_or(false);
                if is_current {
                    guard.remove(session_id)
                } else {
                    None
                }
            };
            if let Some(mut handle) = removed {
                let _ = handle.child.wait().await;
            }
            Err(anyhow::anyhow!(
                "worker stdin broken pipe for session {}; stale worker removed, a retry will respawn it",
                session_id
            ))
        }
        Err(err) => Err(err.into()),
    }
}
#[cfg(test)]
#[path = "worker_lifecycle_tests.rs"]
mod tests;
