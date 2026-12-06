//! Checkpoint runner for durable final publications.
//!
//! Split from `ledger.rs` so the claim layer and provider step machine stay reviewable.

use beam_core::{FinalOutputKind, ResponseKind};

use super::ledger::*;
use crate::*;

/// How a provider failure should influence the checkpoint.
#[derive(Debug, Clone)]
enum ProviderFailure {
    Withdrawn,
    Unknown(String),
    Definite(String),
}

fn is_unknown_provider_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        if let Some(reqwest_err) = cause.downcast_ref::<reqwest::Error>() {
            return reqwest_err.is_timeout()
                || reqwest_err.is_connect()
                || reqwest_err.is_body()
                || reqwest_err.is_decode()
                || reqwest_err.is_request();
        }
        let text = cause.to_string().to_ascii_lowercase();
        text.contains("timed out")
            || text.contains("connection")
            || text.contains("error sending request")
            || text.contains("unexpected eof")
            || text.contains("incomplete message")
    })
}

fn classify_provider_error(err: &anyhow::Error) -> ProviderFailure {
    if is_lark_message_withdrawn_error(err) {
        ProviderFailure::Withdrawn
    } else if is_unknown_provider_error(err) {
        ProviderFailure::Unknown(err.to_string())
    } else {
        ProviderFailure::Definite(err.to_string())
    }
}

struct MainExecution {
    message_id: String,
    patched_card_id: Option<String>,
}

async fn execute_main_step(
    state: &AppState,
    bot: &BotConfig,
    publication: &Publication,
    card_json: &str,
    plain_content: &str,
) -> std::result::Result<MainExecution, ProviderFailure> {
    match publication.main.operation.as_str() {
        OP_PATCH_CARD => {
            let card_id = publication
                .main
                .resource_id
                .clone()
                .or_else(|| publication.pending_card_id.clone())
                .ok_or_else(|| ProviderFailure::Definite("patch step has no card id".into()))?;
            match lark_update_card(state, bot, &card_id, card_json).await {
                Ok(()) => Ok(MainExecution {
                    message_id: card_id.clone(),
                    patched_card_id: Some(card_id),
                }),
                // A definite patch rejection may fall back to a fresh reply;
                // an unknown outcome must not create a second message.
                Err(err) => match classify_provider_error(&err) {
                    ProviderFailure::Unknown(reason) => Err(ProviderFailure::Unknown(reason)),
                    ProviderFailure::Withdrawn | ProviderFailure::Definite(_) => {
                        reply_or_plain_main(state, bot, publication, card_json, plain_content).await
                    }
                },
            }
        }
        OP_REPLY_CARD => {
            let target = publication
                .main
                .resource_id
                .as_deref()
                .ok_or_else(|| ProviderFailure::Definite("reply step has no target".into()))?;
            match lark_reply_card_with_opts(
                state,
                bot,
                target,
                card_json,
                publication.target.reply_in_thread,
            )
            .await
            {
                Ok(message_id) => Ok(MainExecution {
                    message_id,
                    patched_card_id: None,
                }),
                Err(err) => match classify_provider_error(&err) {
                    ProviderFailure::Withdrawn => {
                        send_plain_main(state, bot, publication, plain_content).await
                    }
                    ProviderFailure::Unknown(reason) => Err(ProviderFailure::Unknown(reason)),
                    ProviderFailure::Definite(reason) => Err(ProviderFailure::Definite(reason)),
                },
            }
        }
        OP_SEND_TEXT => send_plain_main(state, bot, publication, plain_content).await,
        other => Err(ProviderFailure::Definite(format!(
            "unsupported main operation: {}",
            other
        ))),
    }
}

async fn reply_or_plain_main(
    state: &AppState,
    bot: &BotConfig,
    publication: &Publication,
    card_json: &str,
    plain_content: &str,
) -> std::result::Result<MainExecution, ProviderFailure> {
    if let Some(target) = publication.target.target_message_id.as_deref() {
        match reply_card_or_fallback_plain_on_withdrawn(
            state,
            bot,
            &publication.target.chat_id,
            target,
            card_json,
            plain_content,
            publication.target.reply_in_thread,
        )
        .await
        {
            Ok(message_id) => Ok(MainExecution {
                message_id,
                patched_card_id: None,
            }),
            Err(err) => Err(classify_provider_error(&err)),
        }
    } else {
        send_plain_main(state, bot, publication, plain_content).await
    }
}

async fn send_plain_main(
    state: &AppState,
    bot: &BotConfig,
    publication: &Publication,
    plain_content: &str,
) -> std::result::Result<MainExecution, ProviderFailure> {
    match lark_send_chat_message(state, bot, &publication.target.chat_id, plain_content).await {
        Ok(message_id) => Ok(MainExecution {
            message_id,
            patched_card_id: None,
        }),
        Err(err) => Err(classify_provider_error(&err)),
    }
}

async fn mark_pending_card_patched(
    state: &AppState,
    session_id: &str,
    card_id: &str,
) -> Result<()> {
    let snapshot = {
        let mut sessions = state.sessions.lock().await;
        if let Some(entry) = sessions.get_mut(session_id) {
            super::pending::mark_pending_response_card_patched_if_current(entry, card_id);
        }
        sessions.clone()
    };
    persist_sessions(state, &snapshot).await
}

/// Run (or resume) one publication, skipping confirmed steps and never
/// resending a step whose provider outcome is unknown.
pub(crate) async fn run_publication(
    state: &AppState,
    session_id: &str,
    turn_id: &str,
    publication_id: &str,
    bot: &BotConfig,
    render_card: &(dyn Fn(&[String]) -> String + Sync),
) -> Result<DeliveryOutcome> {
    let Some(mut publication) =
        read_publication(&state.paths, session_id, turn_id, publication_id).await?
    else {
        anyhow::bail!(
            "publication {} not found for session {} turn {}",
            publication_id,
            session_id,
            turn_id
        );
    };

    let mut attachment_errors: Vec<String> = Vec::new();
    let mut image_keys: Vec<String> = Vec::new();

    // ---- inline image uploads ----
    let image_indices: Vec<usize> = publication
        .attachments
        .iter()
        .enumerate()
        .filter(|(_, step)| step.operation == OP_UPLOAD_IMAGE)
        .map(|(index, _)| index)
        .collect();
    for index in image_indices.iter().copied() {
        let step = publication
            .attachments
            .get(index)
            .cloned()
            .context("image step disappeared")?;
        if !step.state.is_confirmed() && publication.main.state.is_confirmed() {
            // The main card is already delivered; an unconfirmed image cannot
            // be joined to it and must not create an orphan upload.
            if !step.state.is_settled_without_delivery() {
                mark_step_state(
                    &state.paths,
                    session_id,
                    turn_id,
                    publication_id,
                    StepRef::Attachment(index),
                    DeliveryState::Failed {
                        reason: "main card already delivered; image was not attached".to_string(),
                    },
                )
                .await?;
            }
            continue;
        }
        match step.state {
            DeliveryState::Confirmed { .. } => {
                if let Some(key) = step.resource_id {
                    image_keys.push(key);
                }
            }
            DeliveryState::Unknown { .. } | DeliveryState::Failed { .. } => {
                attachment_errors.push(format!("image {}: {:?}", index, step.state));
            }
            DeliveryState::InFlight => {
                let reason = "unknown image upload outcome after restart".to_string();
                mark_step_state(
                    &state.paths,
                    session_id,
                    turn_id,
                    publication_id,
                    StepRef::Attachment(index),
                    DeliveryState::Unknown {
                        reason: reason.clone(),
                    },
                )
                .await?;
                attachment_errors.push(format!("image {}: {}", index, reason));
            }
            DeliveryState::Prepared | DeliveryState::RetryableFailure { .. } => {
                if let Err(err) = verify_media_step(&step).await {
                    mark_step_state(
                        &state.paths,
                        session_id,
                        turn_id,
                        publication_id,
                        StepRef::Attachment(index),
                        DeliveryState::Failed {
                            reason: err.to_string(),
                        },
                    )
                    .await?;
                    attachment_errors.push(err.to_string());
                    continue;
                }
                if let Err(err) = mark_in_flight(
                    &state.paths,
                    session_id,
                    turn_id,
                    publication_id,
                    StepRef::Attachment(index),
                )
                .await
                {
                    attachment_errors.push(format!("image {}: {}", index, err));
                    continue;
                }
                let path = step.media_path.clone().unwrap_or_default();
                match upload_lark_image(state, bot, &path).await {
                    Ok(key) => {
                        if let Err(err) = mark_confirmed(
                            &state.paths,
                            session_id,
                            turn_id,
                            publication_id,
                            StepRef::Attachment(index),
                            "",
                            Some(&key),
                        )
                        .await
                        {
                            let _ = mark_step_state(
                                &state.paths,
                                session_id,
                                turn_id,
                                publication_id,
                                StepRef::Attachment(index),
                                DeliveryState::Unknown {
                                    reason: format!(
                                        "image uploaded but ledger write failed: {}",
                                        err
                                    ),
                                },
                            )
                            .await;
                            attachment_errors.push(format!("image {}: {}", index, err));
                            continue;
                        }
                        image_keys.push(key);
                    }
                    Err(err) => {
                        let state_after = match classify_provider_error(&err) {
                            ProviderFailure::Unknown(reason) => DeliveryState::Unknown { reason },
                            ProviderFailure::Withdrawn => DeliveryState::RetryableFailure {
                                reason: err.to_string(),
                            },
                            ProviderFailure::Definite(reason) => {
                                DeliveryState::RetryableFailure { reason }
                            }
                        };
                        mark_step_state(
                            &state.paths,
                            session_id,
                            turn_id,
                            publication_id,
                            StepRef::Attachment(index),
                            state_after,
                        )
                        .await?;
                        attachment_errors.push(format!("image {}: {}", index, err));
                    }
                }
            }
        }
    }
    publication = read_publication(&state.paths, session_id, turn_id, publication_id)
        .await?
        .context("publication disappeared")?;

    // ---- main step ----
    let card_json = render_card(&image_keys);
    let plain_content = publication.content.clone();
    match publication.main.state.clone() {
        DeliveryState::Confirmed { .. } => {
            if publication.main.operation == OP_PATCH_CARD
                && let Some(card_id) = publication.pending_card_id.as_deref()
            {
                // Reconcile a crash between provider confirmation and the
                // session projection/runtime marker update.
                let _ = mark_pending_card_patched(state, session_id, card_id).await;
            }
        }
        DeliveryState::Unknown { reason } => {
            let mut outcome = DeliveryOutcome::from_publication(&publication);
            outcome.attachment_errors.extend(attachment_errors);
            outcome.reason = Some(reason);
            outcome.status = DeliveryStatus::Unknown;
            return Ok(outcome);
        }
        DeliveryState::Failed { reason } => {
            let mut outcome = DeliveryOutcome::from_publication(&publication);
            outcome.attachment_errors.extend(attachment_errors);
            outcome.reason = Some(reason);
            outcome.status = DeliveryStatus::Failed;
            return Ok(outcome);
        }
        DeliveryState::InFlight => {
            let reason = "unknown provider outcome for final message after restart".to_string();
            mark_step_state(
                &state.paths,
                session_id,
                turn_id,
                publication_id,
                StepRef::Main,
                DeliveryState::Unknown {
                    reason: reason.clone(),
                },
            )
            .await?;
            let mut outcome = DeliveryOutcome::from_publication(&publication);
            outcome.attachment_errors.extend(attachment_errors);
            outcome.reason = Some(reason);
            outcome.status = DeliveryStatus::Unknown;
            return Ok(outcome);
        }
        DeliveryState::Prepared | DeliveryState::RetryableFailure { .. } => {
            let payload = if publication.main.operation == OP_SEND_TEXT {
                plain_content.as_str()
            } else {
                card_json.as_str()
            };
            set_step_payload_digest(
                &state.paths,
                session_id,
                turn_id,
                publication_id,
                StepRef::Main,
                digest_text(payload),
            )
            .await?;
            if let Some(card_id) = publication.pending_card_id.as_deref() {
                let _ = super::pending::write_pending_response_patch_marker_for(
                    &state.paths,
                    session_id,
                    card_id,
                    Some(turn_id),
                    Some(publication_id),
                )
                .await;
            }
            if let Err(err) = mark_in_flight(
                &state.paths,
                session_id,
                turn_id,
                publication_id,
                StepRef::Main,
            )
            .await
            {
                let mut outcome = DeliveryOutcome::from_publication(&publication);
                outcome.attachment_errors.extend(attachment_errors);
                outcome.status = DeliveryStatus::Retryable;
                outcome.reason = Some(format!("failed to persist in-flight checkpoint: {}", err));
                return Ok(outcome);
            }
            match execute_main_step(state, bot, &publication, &card_json, &plain_content).await {
                Ok(execution) => {
                    if let Some(card_id) = execution.patched_card_id.as_deref() {
                        let _ = super::pending::mark_pending_response_patch_marker_patched(
                            &state.paths,
                            session_id,
                        )
                        .await;
                        let _ = mark_pending_card_patched(state, session_id, card_id).await;
                        let _ = super::pending::clear_pending_response_patch_marker(
                            &state.paths,
                            session_id,
                        )
                        .await;
                    }
                    if let Err(err) = mark_confirmed(
                        &state.paths,
                        session_id,
                        turn_id,
                        publication_id,
                        StepRef::Main,
                        &execution.message_id,
                        None,
                    )
                    .await
                    {
                        let reason = format!(
                            "provider accepted the final message but ledger receipt failed: {}",
                            err
                        );
                        let _ = mark_step_state(
                            &state.paths,
                            session_id,
                            turn_id,
                            publication_id,
                            StepRef::Main,
                            DeliveryState::Unknown {
                                reason: reason.clone(),
                            },
                        )
                        .await;
                        let mut outcome = DeliveryOutcome::from_publication(&publication);
                        outcome.attachment_errors.extend(attachment_errors);
                        outcome.status = DeliveryStatus::Unknown;
                        outcome.reason = Some(reason);
                        return Ok(outcome);
                    }
                }
                Err(ProviderFailure::Unknown(reason)) => {
                    let _ = mark_step_state(
                        &state.paths,
                        session_id,
                        turn_id,
                        publication_id,
                        StepRef::Main,
                        DeliveryState::Unknown {
                            reason: reason.clone(),
                        },
                    )
                    .await;
                    let mut outcome = DeliveryOutcome::from_publication(&publication);
                    outcome.attachment_errors.extend(attachment_errors);
                    outcome.status = DeliveryStatus::Unknown;
                    outcome.reason = Some(reason);
                    return Ok(outcome);
                }
                Err(ProviderFailure::Withdrawn) => {
                    let reason = "reply target was withdrawn".to_string();
                    let _ = mark_step_state(
                        &state.paths,
                        session_id,
                        turn_id,
                        publication_id,
                        StepRef::Main,
                        DeliveryState::RetryableFailure {
                            reason: reason.clone(),
                        },
                    )
                    .await;
                    let mut outcome = DeliveryOutcome::from_publication(&publication);
                    outcome.attachment_errors.extend(attachment_errors);
                    outcome.status = DeliveryStatus::Retryable;
                    outcome.reason = Some(reason);
                    return Ok(outcome);
                }
                Err(ProviderFailure::Definite(reason)) => {
                    let _ = mark_step_state(
                        &state.paths,
                        session_id,
                        turn_id,
                        publication_id,
                        StepRef::Main,
                        DeliveryState::RetryableFailure {
                            reason: reason.clone(),
                        },
                    )
                    .await;
                    let mut outcome = DeliveryOutcome::from_publication(&publication);
                    outcome.attachment_errors.extend(attachment_errors);
                    outcome.status = DeliveryStatus::Retryable;
                    outcome.reason = Some(reason);
                    return Ok(outcome);
                }
            }
        }
    }

    // ---- file attachments (only after the main message is confirmed) ----
    publication = read_publication(&state.paths, session_id, turn_id, publication_id)
        .await?
        .context("publication disappeared")?;
    if !publication.main.state.is_confirmed() {
        let mut outcome = DeliveryOutcome::from_publication(&publication);
        outcome.attachment_errors.extend(attachment_errors);
        return Ok(outcome);
    }
    for index in 0..publication.attachments.len() {
        let step = publication.attachments[index].clone();
        match step.operation.as_str() {
            OP_UPLOAD_IMAGE => {}
            OP_UPLOAD_FILE => match step.state {
                DeliveryState::Confirmed { .. } => {}
                DeliveryState::Unknown { .. } | DeliveryState::Failed { .. } => {
                    attachment_errors.push(format!("file upload {}: {:?}", index, step.state));
                }
                DeliveryState::InFlight => {
                    let reason = "unknown file upload outcome after restart".to_string();
                    mark_step_state(
                        &state.paths,
                        session_id,
                        turn_id,
                        publication_id,
                        StepRef::Attachment(index),
                        DeliveryState::Unknown {
                            reason: reason.clone(),
                        },
                    )
                    .await?;
                    attachment_errors.push(format!("file upload {}: {}", index, reason));
                }
                DeliveryState::Prepared | DeliveryState::RetryableFailure { .. } => {
                    if let Err(err) = verify_media_step(&step).await {
                        mark_step_state(
                            &state.paths,
                            session_id,
                            turn_id,
                            publication_id,
                            StepRef::Attachment(index),
                            DeliveryState::Failed {
                                reason: err.to_string(),
                            },
                        )
                        .await?;
                        attachment_errors.push(err.to_string());
                        continue;
                    }
                    if mark_in_flight(
                        &state.paths,
                        session_id,
                        turn_id,
                        publication_id,
                        StepRef::Attachment(index),
                    )
                    .await
                    .is_err()
                    {
                        continue;
                    }
                    let path = step.media_path.clone().unwrap_or_default();
                    match upload_lark_file(state, bot, &path).await {
                        Ok(file_key) => {
                            match mark_confirmed(
                                &state.paths,
                                session_id,
                                turn_id,
                                publication_id,
                                StepRef::Attachment(index),
                                "",
                                Some(&file_key),
                            )
                            .await
                            {
                                Ok(()) => {
                                    publication.attachments[index].state =
                                        DeliveryState::Confirmed {
                                            message_id: String::new(),
                                        };
                                    publication.attachments[index].resource_id =
                                        Some(file_key.clone());
                                }
                                Err(_) => {
                                    let _ = mark_step_state(
                                        &state.paths,
                                        session_id,
                                        turn_id,
                                        publication_id,
                                        StepRef::Attachment(index),
                                        DeliveryState::Unknown {
                                            reason: "file uploaded but ledger receipt failed"
                                                .to_string(),
                                        },
                                    )
                                    .await;
                                }
                            }
                        }
                        Err(err) => {
                            let state_after = match classify_provider_error(&err) {
                                ProviderFailure::Unknown(reason) => {
                                    DeliveryState::Unknown { reason }
                                }
                                _ => DeliveryState::RetryableFailure {
                                    reason: err.to_string(),
                                },
                            };
                            mark_step_state(
                                &state.paths,
                                session_id,
                                turn_id,
                                publication_id,
                                StepRef::Attachment(index),
                                state_after,
                            )
                            .await?;
                            attachment_errors.push(format!("file upload {}: {}", index, err));
                        }
                    }
                }
            },
            OP_SEND_FILE => match step.state {
                DeliveryState::Confirmed { .. } => {}
                DeliveryState::Unknown { .. } | DeliveryState::Failed { .. } => {
                    attachment_errors.push(format!("file send {}: {:?}", index, step.state));
                }
                DeliveryState::InFlight => {
                    let reason = "unknown file send outcome after restart".to_string();
                    mark_step_state(
                        &state.paths,
                        session_id,
                        turn_id,
                        publication_id,
                        StepRef::Attachment(index),
                        DeliveryState::Unknown {
                            reason: reason.clone(),
                        },
                    )
                    .await?;
                    attachment_errors.push(format!("file send {}: {}", index, reason));
                }
                DeliveryState::Prepared | DeliveryState::RetryableFailure { .. } => {
                    let upload_index = step.depends_on.unwrap_or(index.saturating_sub(1));
                    let upload = publication.attachments.get(upload_index).cloned();
                    let file_key = match upload {
                        Some(upload) => match &upload.state {
                            DeliveryState::Confirmed { .. } => upload.resource_id.clone(),
                            _ => None,
                        },
                        None => None,
                    };
                    let Some(file_key) = file_key else {
                        if let Some(upload) = publication.attachments.get(upload_index)
                            && !matches!(
                                upload.state,
                                DeliveryState::Prepared | DeliveryState::RetryableFailure { .. }
                            )
                        {
                            mark_step_state(
                                &state.paths,
                                session_id,
                                turn_id,
                                publication_id,
                                StepRef::Attachment(index),
                                DeliveryState::Failed {
                                    reason: "file upload was not confirmed".to_string(),
                                },
                            )
                            .await?;
                        }
                        continue;
                    };
                    let _ = set_step_payload_digest(
                        &state.paths,
                        session_id,
                        turn_id,
                        publication_id,
                        StepRef::Attachment(index),
                        digest_text(&format!("{}:{}", file_key, publication.target.chat_id)),
                    )
                    .await;
                    if mark_in_flight(
                        &state.paths,
                        session_id,
                        turn_id,
                        publication_id,
                        StepRef::Attachment(index),
                    )
                    .await
                    .is_err()
                    {
                        continue;
                    }
                    match send_lark_file_by_key(state, bot, &publication.target.chat_id, &file_key)
                        .await
                    {
                        Ok(message_id) => {
                            if mark_confirmed(
                                &state.paths,
                                session_id,
                                turn_id,
                                publication_id,
                                StepRef::Attachment(index),
                                &message_id,
                                None,
                            )
                            .await
                            .is_err()
                            {
                                let _ = mark_step_state(
                                    &state.paths,
                                    session_id,
                                    turn_id,
                                    publication_id,
                                    StepRef::Attachment(index),
                                    DeliveryState::Unknown {
                                        reason: "file sent but ledger receipt failed".to_string(),
                                    },
                                )
                                .await;
                            }
                        }
                        Err(err) => {
                            let state_after = match classify_provider_error(&err) {
                                ProviderFailure::Unknown(reason) => {
                                    DeliveryState::Unknown { reason }
                                }
                                _ => DeliveryState::RetryableFailure {
                                    reason: err.to_string(),
                                },
                            };
                            mark_step_state(
                                &state.paths,
                                session_id,
                                turn_id,
                                publication_id,
                                StepRef::Attachment(index),
                                state_after,
                            )
                            .await?;
                            attachment_errors.push(format!("file send {}: {}", index, err));
                        }
                    }
                }
            },
            _ => {}
        }
    }

    publication = read_publication(&state.paths, session_id, turn_id, publication_id)
        .await?
        .context("publication disappeared")?;
    if publication.response_kind == ResponseKind::Final
        && publication.main.state.is_confirmed()
        && let Err(err) = commit_delivered_final_output(
            state,
            session_id,
            &publication.projection_content,
            Some(turn_id),
        )
        .await
    {
        warn!(
            "final output projection update failed for {} turn {}: {}",
            session_id, turn_id, err
        );
    }
    let mut outcome = DeliveryOutcome::from_publication(&publication);
    outcome.attachment_errors.extend(attachment_errors);
    Ok(outcome)
}

/// Deliver the worker's automatic final for `turn_id` through the ledger.
///
/// The publication id is derived from the turn and content so repeated retry
/// attempts continue the same durable operation instead of creating a second
/// final claim.
pub(crate) async fn deliver_worker_final_publication(
    state: &AppState,
    session_id: &str,
    content: &str,
    turn_id: &str,
    kind: Option<FinalOutputKind>,
    user_text: Option<&str>,
) -> Result<DeliveryOutcome> {
    let session = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(session_id)
            .cloned()
            .with_context(|| format!("session not found: {}", session_id))?
    };
    if session.status == SessionStatus::Closed {
        anyhow::bail!("session is closed: {}", session_id);
    }
    if session.lark_app_id == "local" {
        commit_delivered_final_output(state, session_id, content, Some(turn_id)).await?;
        return Ok(DeliveryOutcome {
            status: DeliveryStatus::Delivered,
            message_ids: Vec::new(),
            attachment_errors: Vec::new(),
            reason: None,
        });
    }
    let Some(bot) = state.bots.get(&session.lark_app_id).cloned() else {
        return Ok(DeliveryOutcome {
            status: DeliveryStatus::Skipped,
            message_ids: Vec::new(),
            attachment_errors: Vec::new(),
            reason: Some("bot is not registered".to_string()),
        });
    };

    let paths = state.paths.clone();
    let sid = session_id.to_string();
    let tid = turn_id.to_string();
    let record =
        tokio::task::spawn_blocking(move || beam_core::read_turn_record(&paths, &sid, &tid))
            .await??;
    let context = match record {
        Some(record) => ResolvedSendContext::from_turn(&record),
        None => ResolvedSendContext::from_session(&session),
    };

    let pending_card_id =
        super::pending::claim_pending_response_card_for_turn(&session, Some(turn_id));
    let (target_message_id, reply_in_thread) = match context.scope {
        SessionScope::Thread => match context.root_message_id.as_deref() {
            Some(root) if !root.is_empty() => (Some(root.to_string()), true),
            _ => (None, false),
        },
        SessionScope::Chat => (None, false),
    };
    let footer_recipient = final_output_footer_recipient_for(
        &state.paths,
        &context.lark_app_id,
        context.sender_open_id.as_deref(),
        context.owner_fallback_open_id.as_deref(),
    );
    let target = DeliveryTarget {
        chat_id: context.chat_id.clone(),
        target_message_id,
        reply_in_thread,
    };
    let publication_id = format!("auto_{}_{}", turn_id, digest_text(content));
    let spec = PublicationSpec {
        lark_app_id: context.lark_app_id.clone(),
        publication_id: publication_id.clone(),
        response_kind: ResponseKind::Final,
        reply_context: turn_reply_context_from_send_context(&context),
        content: content.to_string(),
        projection_content: content.to_string(),
        user_text: user_text.map(str::to_string),
        kind,
        cli_label: session.cli_id.clone(),
        footer_recipient: footer_recipient.clone(),
        target,
        pending_card_id,
        images: Vec::new(),
        files: Vec::new(),
        execution_output_ref: Some(turn_id.to_string()),
    };
    let claim = claim_publication(&state.paths, session_id, turn_id, spec).await?;
    let publication = match claim {
        ClaimOutcome::New(publication) | ClaimOutcome::Existing(publication) => publication,
        ClaimOutcome::FinalSlotOccupied { publication_id } => {
            info!(
                "worker final for {} turn {} skipped: final slot owned by {}",
                session_id, turn_id, publication_id
            );
            return Ok(DeliveryOutcome {
                status: DeliveryStatus::Skipped,
                message_ids: Vec::new(),
                attachment_errors: Vec::new(),
                reason: Some("final publication already claimed".to_string()),
            });
        }
    };
    let effective_publication_id = publication.publication_id.clone();
    let render = |keys: &[String]| {
        build_final_output_card_with_images(
            content,
            footer_recipient.as_deref(),
            kind,
            user_text,
            session.cli_id.as_deref(),
            keys,
        )
    };
    run_publication(
        state,
        session_id,
        turn_id,
        &effective_publication_id,
        &bot,
        &render,
    )
    .await
}

/// Resume unconfirmed steps of an existing publication after a restart.
pub(crate) async fn resume_publication(
    state: &AppState,
    session_id: &str,
    turn_id: &str,
    publication_id: &str,
) -> Result<DeliveryOutcome> {
    let publication = read_publication(&state.paths, session_id, turn_id, publication_id)
        .await?
        .with_context(|| {
            format!(
                "publication {} not found for turn {}",
                publication_id, turn_id
            )
        })?;
    let session = {
        let sessions = state.sessions.lock().await;
        sessions.get(session_id).cloned()
    };
    let Some(session) = session else {
        anyhow::bail!("session not found: {}", session_id);
    };
    if session.status == SessionStatus::Closed {
        anyhow::bail!("session is closed: {}", session_id);
    }
    if session.lark_app_id == "local" {
        if publication.response_kind == ResponseKind::Final && publication.main.state.is_confirmed()
        {
            commit_delivered_final_output(
                state,
                session_id,
                &publication.projection_content,
                Some(turn_id),
            )
            .await?;
        }
        return Ok(DeliveryOutcome {
            status: DeliveryStatus::Skipped,
            message_ids: publication.message_ids(),
            attachment_errors: Vec::new(),
            reason: Some("local session".to_string()),
        });
    }
    let bot = state
        .bots
        .get(&session.lark_app_id)
        .cloned()
        .with_context(|| format!("bot not registered: {}", session.lark_app_id))?;
    let render = |keys: &[String]| {
        build_final_output_card_with_images(
            &publication.content,
            publication.footer_recipient.as_deref(),
            publication.kind,
            publication.user_text.as_deref(),
            publication.cli_label.as_deref(),
            keys,
        )
    };
    run_publication(state, session_id, turn_id, publication_id, &bot, &render).await
}
