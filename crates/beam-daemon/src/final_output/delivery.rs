//! Core structured send and delivery logic for final output.
//!
//! This module contains:
//! - `handle_final_output_request` — structured send handler
//! - `deliver_final_output_once` — single-delivery path (worker bridge / legacy)
//! - Footer, mention, off-topic hint, and reply-card helpers
//!
//! Invariant: `deliver_final_output_once` only patches a pending response card
//! when its claim is still valid at delivery time (prevents streaming card from
//! being PATCH-overwritten into a final reply).

use std::collections::{HashMap, HashSet};

use beam_core::{ResponseKind, SendSource};

use crate::prompt::ObservedBot;
use crate::*;

// ---------------------------------------------------------------------------
// footer helpers
// ---------------------------------------------------------------------------

/// Resolve the footer recipient open_id with a human-first candidate order.
///
/// Candidate order (deduplicated and trimmed):
/// 1. `quote_target_sender_open_id` — the sender of the trigger/quote message (botmux parity)
/// 2. `owner_open_id` — the session creator
///
/// Returns the first candidate that is NOT a known bot, or `None` if all
/// candidates are empty or are known bots.
pub(crate) fn final_output_footer_recipient_open_id(
    paths: &BeamPaths,
    session: &Session,
) -> Option<String> {
    final_output_footer_recipient_for(
        paths,
        &session.lark_app_id,
        session.quote_target_sender_open_id.as_deref(),
        session.owner_open_id.as_deref(),
    )
}

/// Resolve the footer recipient for an already-resolved send context.
///
/// Explicit turns pass their frozen sender/owner fallback here instead of the
/// session's current reply projection.
pub(crate) fn final_output_footer_recipient_for(
    paths: &BeamPaths,
    lark_app_id: &str,
    quote_sender_open_id: Option<&str>,
    owner_fallback_open_id: Option<&str>,
) -> Option<String> {
    // Collect candidates in priority order: quote-target-sender > owner
    let mut candidates: Vec<&str> = Vec::with_capacity(2);
    if let Some(s) = quote_sender_open_id {
        let s = s.trim();
        if !s.is_empty() {
            candidates.push(s);
        }
    }
    if let Some(s) = owner_fallback_open_id {
        let s = s.trim();
        if !s.is_empty() {
            candidates.push(s);
        }
    }

    if candidates.is_empty() {
        return None;
    }

    let known_bot_ids = load_known_bot_open_ids_for_app(paths, lark_app_id);

    // Dedup + human-first: return the first candidate that is NOT a known bot.
    let mut seen: HashSet<&str> = HashSet::new();
    for open_id in candidates {
        if seen.contains(open_id) {
            continue;
        }
        seen.insert(open_id);
        if !known_bot_ids.contains(open_id) {
            return Some(open_id.to_string());
        }
    }

    None
}

// ---------------------------------------------------------------------------
// mention helpers
// ---------------------------------------------------------------------------

/// Auto-inject bot @-mentions in body text (P1-5: bot-to-bot mention).
pub(crate) fn auto_inject_bot_mentions(
    content: &str,
    bots: &[ObservedBot],
    self_open_id: Option<&str>,
) -> String {
    // Filter valid bots and skip self
    let mut bots: Vec<&ObservedBot> = bots
        .iter()
        .filter(|b| {
            let name = b.name.trim();
            let open_id = b.open_id.trim();
            if name.is_empty() || open_id.is_empty() {
                return false;
            }
            if Some(open_id) == self_open_id {
                return false;
            }
            true
        })
        .collect();

    if bots.is_empty() {
        return content.to_string();
    }

    // Sort by name length descending so longer names match first
    bots.sort_by_key(|bot| std::cmp::Reverse(bot.name.len()));

    let mut result = String::with_capacity(content.len());
    let mut pos = 0;

    while pos < content.len() {
        let remaining = &content[pos..];

        // Skip existing <at ...>...</at> blocks verbatim
        if remaining.starts_with("<at") {
            if let Some(end_idx) = remaining.find("</at>") {
                let block = &remaining[..end_idx + 5]; // include "</at>"
                result.push_str(block);
                pos += block.len();
                continue;
            }
            // Malformed <at without </at>: copy one char and continue
            result.push('<');
            pos += 1;
            continue;
        }

        // Check for @BotName
        if remaining.starts_with('@') {
            let mut matched: Option<&ObservedBot> = None;

            for bot in &bots {
                if bot.name.is_empty() {
                    continue;
                }
                let pattern = format!("@{}", bot.name);
                if remaining.starts_with(&pattern) {
                    let after = pos + pattern.len();
                    // Valid if end of string or followed by a boundary char
                    if after >= content.len() {
                        matched = Some(bot);
                        break;
                    }
                    let next = content[after..].chars().next().unwrap();
                    if is_mention_boundary(next) {
                        matched = Some(bot);
                        break;
                    }
                }
            }

            if let Some(bot) = matched {
                result.push_str(&format!(
                    "<at user_id=\"{}\">@{}</at>",
                    bot.open_id, bot.name
                ));
                pos += format!("@{}", bot.name).len();
                continue;
            }
        }

        // No match — copy one char
        let c = remaining.chars().next().unwrap();
        result.push(c);
        pos += c.len_utf8();
    }

    result
}

/// Returns `true` if `c` is a valid boundary after `@BotName`.
fn is_mention_boundary(c: char) -> bool {
    !c.is_alphanumeric() && c != '_'
}

// ---------------------------------------------------------------------------
// off-topic hint
// ---------------------------------------------------------------------------

/// Minimal off-topic sub-bot informational hint (P2-9).
pub(crate) fn off_topic_sub_bot_hint(
    current_session: &Session,
    mentioned_open_ids: &[String],
    sessions: &HashMap<String, Session>,
    anyway: bool,
) -> Option<String> {
    if anyway || mentioned_open_ids.is_empty() {
        return None;
    }

    let current_bot_open_id = current_session.bot_open_id.as_deref();

    for mentioned_open_id in mentioned_open_ids {
        if mentioned_open_id.trim().is_empty() {
            continue;
        }

        // Skip self-mention: the hint is about *other* sub-bots.
        if current_bot_open_id == Some(mentioned_open_id.as_str()) {
            continue;
        }

        for (sid, session) in sessions {
            // Skip the current session itself.
            if sid == &current_session.session_id {
                continue;
            }

            // Only consider sessions whose bot_open_id matches the mentioned id.
            let Some(bot_id) = session.bot_open_id.as_deref() else {
                continue;
            };
            if bot_id != mentioned_open_id {
                continue;
            }

            // Must be in the same chat.
            if session.chat_id != current_session.chat_id {
                continue;
            }

            // Must be active (not closed).
            if session.status == SessionStatus::Closed {
                continue;
            }

            // If same topic/thread → not off-topic.
            let same_root = !session.root_message_id.is_empty()
                && session.root_message_id == current_session.root_message_id;
            let same_thread = session.thread_id.as_deref().is_some()
                && current_session.thread_id.as_deref().is_some()
                && session.thread_id == current_session.thread_id;
            if same_root || same_thread {
                continue;
            }

            // Different topic in same chat → build hint.
            let root_hint = if !session.root_message_id.is_empty() {
                format!(", root_message_id={}", session.root_message_id)
            } else {
                String::new()
            };
            let thread_hint = if let Some(ref tid) = session.thread_id {
                format!(", thread_id={}", tid)
            } else {
                String::new()
            };

            return Some(format!(
                "Off-topic sub-bot hint: @{} is active in a different topic within chat {} (session={}{}{}). \
                 Consider using --into <message_id> to route there, or --anyway to suppress this hint.",
                mentioned_open_id, current_session.chat_id, sid, root_hint, thread_hint
            ));
        }
    }

    None
}

/// Pure predicate: should a reply-card error trigger fallback to plain text?
pub(crate) fn should_fallback_to_plain_on_withdrawn(err: &anyhow::Error) -> bool {
    is_lark_message_withdrawn_error(err)
}

// ---------------------------------------------------------------------------
// state commit helper
// ---------------------------------------------------------------------------

pub(crate) async fn commit_delivered_final_output(
    state: &AppState,
    session_id: &str,
    content: &str,
    turn_id: Option<&str>,
) -> Result<()> {
    let snapshot = {
        let mut sessions = state.sessions.lock().await;
        let session = sessions
            .get_mut(session_id)
            .with_context(|| format!("session not found: {}", session_id))?;
        session.last_final_output = Some(content.to_string());
        if let Some(turn_id) = turn_id.filter(|turn_id| !turn_id.is_empty()) {
            session.last_final_output_turn_id = Some(turn_id.to_string());
        }
        sessions.clone()
    };
    persist_sessions(state, &snapshot).await
}

// ---------------------------------------------------------------------------
// handle_final_output_request — structured send entry point
// ---------------------------------------------------------------------------

/// Snapshot the session's current turn id for an explicit send. On success the
/// send marks that turn as answered, so the worker's final output for the same
/// turn is skipped by turn-id dedupe regardless of content differences.
pub(crate) async fn current_turn_id_for_explicit_send(
    state: &AppState,
    session_id: &str,
) -> Option<String> {
    let sessions = state.sessions.lock().await;
    sessions
        .get(session_id)
        .and_then(|session| session.current_turn_id.clone())
}

/// Core structured send handler for the daemon final-output endpoint.
pub(crate) async fn handle_final_output_request(
    state: &AppState,
    session_id: &str,
    req: FinalOutputRequest,
) -> Result<SendResponse> {
    let publication_id = publication_id_for_request(&req)?;
    // ---- reject unsupported voice early ----
    if req.voice {
        anyhow::bail!(
            "voice/tts send is not supported in this version of beam. \
             To send voice messages, upgrade to a TTS-capable build or use a separate tts tool."
        );
    }

    // ---- validate attention kind ----
    if let Some(ref kind) = req.attention
        && !super::attention::VALID_ATTENTION_KINDS.contains(&kind.as_str())
    {
        anyhow::bail!(
            "invalid attention kind \"{}\": must be one of {}",
            kind,
            super::attention::VALID_ATTENTION_KINDS.join("|")
        );
    }

    // ---- validate attention usage constraints (botmux parity) ----
    if let Some(err) = super::attention::validate_attention_constraints(&req) {
        anyhow::bail!("{}", err);
    }

    // ---- validate mention policy ----
    let has_explicit_mentions = !req.mentions.is_empty();
    let mention_count = [has_explicit_mentions, req.mention_back, req.no_mention]
        .iter()
        .filter(|&&v| v)
        .count();

    // ---- backward compatibility: old { "content": "..." } requests ----
    let is_legacy_request = mention_count == 0
        && req.files.is_empty()
        && req.images.is_empty()
        && req.chat_id.is_none()
        && req.into.is_none()
        && req.quote.is_none()
        && !req.top_level
        && !req.no_quote
        && !req.voice
        && req.attention.is_none()
        && req.turn_id.is_none()
        && req.turn_context.is_none()
        && req.turn_context_file.is_none()
        && req.response_kind.is_none();
    if is_legacy_request {
        deliver_final_output_once(state, session_id, &req.content, None, None, None).await?;
        return Ok(SendResponse {
            publication_id,
            turn_id: None,
            status: "accepted".to_string(),
            source: SendSource::LegacyUnbound,
            message_ids: Vec::new(),
            attachment_errors: Vec::new(),
        });
    }

    if mention_count == 0 {
        anyhow::bail!(
            "no mention decision: you must choose exactly one of --mention-back, \
             --mention <open_id[:name]>, or --no-mention. \
             The daemon refuses messages without an explicit mention policy."
        );
    }
    if req.no_mention && mention_count > 1 {
        anyhow::bail!(
            "--no-mention cannot be combined with --mention or --mention-back. \
             Choose exactly one mention policy per send."
        );
    }

    // ---- fetch session / bot ----
    let (session, sessions_snapshot) = {
        let sessions = state.sessions.lock().await;
        let session = sessions
            .get(session_id)
            .cloned()
            .with_context(|| format!("session not found: {}", session_id))?;
        (session, sessions.clone())
    };
    if session.status == SessionStatus::Closed {
        // Refuse to deliver into a closed session's (possibly stale) topic.
        // This also surfaces a loud error to callers that resolved the wrong
        // session id (e.g. an inherited foreign BEAM_SESSION_ID).
        anyhow::bail!("session is closed: {}", session_id);
    }
    // ---- resolve reliable send context (explicit turn before legacy session) ----
    let context = resolve_send_context(state, session_id, &session, &req).await?;
    if context.lark_app_id == "local" {
        return Ok(SendResponse {
            publication_id,
            turn_id: context.turn_id,
            status: "noop".to_string(),
            source: context.source,
            message_ids: Vec::new(),
            attachment_errors: Vec::new(),
        });
    }

    // Captured up front (not after delivery) so a new turn starting mid-send
    // cannot be marked as answered by a send that belongs to the prior turn.
    // Explicit sends answer their named turn; the legacy path keeps the old
    // current-turn snapshot behavior.
    let answered_turn_id = match context.turn_id.clone() {
        Some(turn_id) => Some(turn_id),
        None => current_turn_id_for_explicit_send(state, session_id).await,
    };
    let bot = state
        .bots
        .get(&context.lark_app_id)
        .cloned()
        .with_context(|| format!("bot not registered: {}", context.lark_app_id))?;

    // ---- resolve mention targets to open_ids ----
    let mut mention_open_ids: Vec<String> = Vec::new();

    if req.mention_back {
        let target = resolve_mention_back_target_from(&context)?;
        mention_open_ids.push(target);
    }

    for mt in &req.mentions {
        if mt.open_id.trim().is_empty() {
            anyhow::bail!("--mention open_id must not be empty");
        }
        mention_open_ids.push(mt.open_id.trim().to_string());
    }

    // ---- off-topic sub-bot hint (P2-9: informational, non-blocking) ----
    if let Some(hint) =
        off_topic_sub_bot_hint(&session, &mention_open_ids, &sessions_snapshot, req.anyway)
    {
        warn!("{}", hint);
    }

    // ---- build content with @-mentions ----
    let final_content = if req.no_mention {
        req.content.clone()
    } else {
        let observed_bots =
            load_observed_bots_for_chat(&state.paths, &context.lark_app_id, &context.chat_id);
        let self_open_id = load_self_bot_open_id_for_app(&state.paths, &context.lark_app_id);
        let body = auto_inject_bot_mentions(&req.content, &observed_bots, self_open_id.as_deref());

        if mention_open_ids.is_empty() {
            body
        } else {
            let at_prefix: String = mention_open_ids
                .iter()
                .map(|id| format!("<at user_id=\"{}\">@user</at> ", id))
                .collect();
            format!("{}{}", at_prefix, body)
        }
    };

    // ---- determine send target ----
    let (target_chat_id, target_message_id, reply_in_thread) = resolve_send_target(&context, &req)?;

    // ---- footer recipient: only when NOT --no-mention and owner is a real user ----
    let footer_recipient = if req.no_mention {
        None
    } else {
        final_output_footer_recipient_for(
            &state.paths,
            &context.lark_app_id,
            context.sender_open_id.as_deref(),
            context.owner_fallback_open_id.as_deref(),
        )
    };

    // Explicit turn sends use the durable per-turn publication ledger. The
    // legacy unbound structured path below keeps its historical behavior.
    if let Some(turn_id) = context.turn_id.clone() {
        let response_kind = req.response_kind.unwrap_or(ResponseKind::Final);
        let pending_card_id = if response_kind == ResponseKind::Final
            && turn_allows_pending_patch(&context, &session)
        {
            let sessions = state.sessions.lock().await;
            sessions.get(session_id).and_then(|session| {
                super::pending::claim_pending_response_card_for_turn(
                    session,
                    Some(turn_id.as_str()),
                )
            })
        } else {
            None
        };
        let spec = super::ledger::PublicationSpec {
            lark_app_id: context.lark_app_id.clone(),
            publication_id: publication_id.clone(),
            response_kind,
            reply_context: super::ledger::turn_reply_context_from_send_context(&context),
            content: final_content.clone(),
            projection_content: req.content.clone(),
            user_text: None,
            kind: Some(FinalOutputKind::Bridge),
            cli_label: session.cli_id.clone(),
            footer_recipient: footer_recipient.clone(),
            target: super::ledger::DeliveryTarget {
                chat_id: target_chat_id.clone(),
                target_message_id: target_message_id.clone(),
                reply_in_thread,
            },
            pending_card_id: pending_card_id.clone(),
            images: req.images.clone(),
            files: req.files.clone(),
            execution_output_ref: None,
        };
        let claim =
            super::ledger::claim_publication(&state.paths, session_id, &turn_id, spec).await?;
        let publication = match claim {
            super::ledger::ClaimOutcome::New(publication)
            | super::ledger::ClaimOutcome::Existing(publication) => publication,
            super::ledger::ClaimOutcome::FinalSlotOccupied { publication_id } => {
                anyhow::bail!(
                    "turn {} already has a final publication ({}); \
                     corrections and replacements need a separate contract",
                    turn_id,
                    publication_id
                );
            }
        };
        let effective_publication_id = publication.publication_id.clone();
        if response_kind == ResponseKind::Final
            && let Err(err) = crate::turn_runtime::mark_turn_output_ready(
                state,
                session_id,
                &turn_id,
                Some(&req.content),
            )
            .await
        {
            warn!(
                "failed to record explicit output-ready turn {} for {}: {}",
                turn_id, session_id, err
            );
        }
        let should_run = matches!(
            publication.main.state,
            super::ledger::DeliveryState::Prepared
                | super::ledger::DeliveryState::RetryableFailure { .. }
        );
        let outcome = if should_run {
            let render = |keys: &[String]| {
                super::attachments::build_final_output_card_with_images(
                    &final_content,
                    footer_recipient.as_deref(),
                    Some(FinalOutputKind::Bridge),
                    None,
                    session.cli_id.as_deref(),
                    keys,
                )
            };
            super::ledger_runner::run_publication(
                state,
                session_id,
                &turn_id,
                &effective_publication_id,
                &bot,
                &render,
            )
            .await?
        } else {
            super::ledger::DeliveryOutcome::from_publication(&publication)
        };
        if let Some(ref kind) = req.attention
            && matches!(
                outcome.status,
                super::ledger::DeliveryStatus::Delivered | super::ledger::DeliveryStatus::Partial
            )
        {
            super::attention::set_session_attention(state, session_id, kind, &req.content).await?;
        }
        return match outcome.status {
            super::ledger::DeliveryStatus::Delivered | super::ledger::DeliveryStatus::Partial => {
                Ok(SendResponse {
                    publication_id: effective_publication_id,
                    turn_id: Some(turn_id),
                    status: if outcome.status == super::ledger::DeliveryStatus::Partial {
                        "partial".to_string()
                    } else {
                        "delivered".to_string()
                    },
                    source: context.source,
                    message_ids: outcome.message_ids,
                    attachment_errors: outcome.attachment_errors,
                })
            }
            super::ledger::DeliveryStatus::Skipped => Ok(SendResponse {
                publication_id: effective_publication_id,
                turn_id: Some(turn_id),
                status: "noop".to_string(),
                source: context.source,
                message_ids: outcome.message_ids,
                attachment_errors: outcome.attachment_errors,
            }),
            super::ledger::DeliveryStatus::Retryable
            | super::ledger::DeliveryStatus::Unknown
            | super::ledger::DeliveryStatus::Failed => anyhow::bail!(
                "final publication {} for turn {} is {}: {}",
                effective_publication_id,
                turn_id,
                match outcome.status {
                    super::ledger::DeliveryStatus::Retryable => "retryable",
                    super::ledger::DeliveryStatus::Unknown => "unknown",
                    _ => "failed",
                },
                outcome
                    .reason
                    .unwrap_or_else(|| "provider did not confirm delivery".to_string())
            ),
        };
    }

    // ---- upload images to inline (partial failure is OK) ----
    let bot_ref = &bot;
    let mut image_keys: Vec<String> = Vec::new();
    let mut attachment_errors: Vec<String> = Vec::new();

    for image_path in &req.images {
        match super::attachments::upload_lark_image(state, bot_ref, image_path).await {
            Ok(key) => image_keys.push(key),
            Err(err) => {
                warn!("image upload failed for {}: {}", image_path, err);
                attachment_errors.push(format!("image {}: {}", image_path, err));
            }
        }
    }

    // ---- build card (with inlined images) ----
    let card_json = super::attachments::build_final_output_card_with_images(
        &final_content,
        footer_recipient.as_deref(),
        Some(FinalOutputKind::Bridge),
        None,
        session.cli_id.as_deref(),
        &image_keys,
    );

    let mut message_ids: Vec<String> = Vec::new();
    let final_kind = matches!(req.response_kind, None | Some(ResponseKind::Final));
    let allow_pending_patch = final_kind && turn_allows_pending_patch(&context, &session);

    // ---- deliver main card ----
    if let Some(ref target_msg_id) = target_message_id {
        // Only a final send for the current turn may consume the pending
        // response card. Progress/auxiliary and delayed other-turn finals must
        // not patch someone else's card.
        let pending_card_id = if allow_pending_patch {
            let sessions = state.sessions.lock().await;
            sessions
                .get(session_id)
                .and_then(super::pending::claim_pending_response_card)
        } else {
            None
        };
        if let Some(pending_card_id) = pending_card_id {
            // Patch existing pending card
            match lark_update_card(state, bot_ref, &pending_card_id, &card_json).await {
                Ok(()) => message_ids.push(pending_card_id),
                Err(err) => {
                    warn!("failed to patch pending card, falling back: {}", err);
                    // Fall back to reply; if target was withdrawn, degrade to plain text
                    let message_id = reply_card_or_fallback_plain_on_withdrawn(
                        state,
                        bot_ref,
                        &target_chat_id,
                        target_msg_id,
                        &card_json,
                        &final_content,
                        reply_in_thread,
                    )
                    .await?;
                    message_ids.push(message_id);
                }
            }
        } else {
            // Reply to the resolved message; if target was withdrawn, degrade to plain text
            let message_id = reply_card_or_fallback_plain_on_withdrawn(
                state,
                bot_ref,
                &target_chat_id,
                target_msg_id,
                &card_json,
                &final_content,
                reply_in_thread,
            )
            .await?;
            message_ids.push(message_id);
        }
    } else {
        // Send to chat directly
        let message_id =
            lark_send_chat_message(state, bot_ref, &target_chat_id, &final_content).await?;
        message_ids.push(message_id);
    }

    // ---- send file attachments (partial failure is OK) ----
    for file_path in &req.files {
        match super::attachments::send_lark_file_message(state, bot_ref, &target_chat_id, file_path)
            .await
        {
            Ok(message_id) => {
                if !message_id.is_empty() {
                    message_ids.push(message_id);
                }
            }
            Err(err) => attachment_errors.push(format!("file {}: {}", file_path, err)),
        }
    }

    if !attachment_errors.is_empty() {
        warn!(
            "final output sent with attachment errors for session {}: {:?}",
            session_id, attachment_errors
        );
    }

    // ---- set agent attention (after main message delivery succeeded) ----
    if let Some(ref kind) = req.attention {
        super::attention::set_session_attention(state, session_id, kind, &req.content).await?;
    }

    // Only a final response owns final publication state. Progress/auxiliary
    // are visible messages but must not mark the turn answered, occupy the
    // final slot, or feed the legacy same-content suppression marker.
    if final_kind {
        // Passing the answered turn id marks this turn as answered explicitly,
        // so the worker's final output for the same turn is skipped by turn-id
        // dedupe even when its content differs from this send.
        commit_delivered_final_output(state, session_id, &req.content, answered_turn_id.as_deref())
            .await?;

        // The 10-minute same-content suppression is a legacy-only compatibility
        // branch; explicit turn sends rely on turn-id dedupe instead.
        if req.response_kind.is_none() {
            let snapshot = {
                let mut sessions = state.sessions.lock().await;
                if let Some(session) = sessions.get_mut(session_id) {
                    session.last_explicit_send_at = Some(Utc::now());
                }
                sessions.clone()
            };
            let _ = persist_sessions(state, &snapshot).await;
        }
    }

    Ok(SendResponse {
        publication_id,
        turn_id: context.turn_id,
        status: if attachment_errors.is_empty() {
            "delivered".to_string()
        } else {
            "partial".to_string()
        },
        source: context.source,
        message_ids,
        attachment_errors,
    })
}

// ---------------------------------------------------------------------------
// deliver_final_output_once — single-delivery path (CORE INVARIANT)
// ---------------------------------------------------------------------------

/// Deliver final output once, handling pending response card patching.
///
/// This is the single-delivery path used by:
/// - Legacy backward-compatible sends
/// - Worker bridge delivery (via `schedule_final_output_delivery`)
/// - Auto-resume on daemon restart
///
/// # Streaming card isolation invariant
///
/// This function only patches a pending response card (streaming card) when:
/// 1. The card is claimed via `claim_pending_response_card` BEFORE any I/O
/// 2. At delivery time, the claim is re-validated via a second `claim_pending_response_card`
///    — if the claim was already consumed by another delivery, we fall back to
///    reply/chat send instead of overwriting the streaming card
pub(crate) async fn deliver_final_output_once(
    state: &AppState,
    session_id: &str,
    content: &str,
    turn_id: Option<&str>,
    kind: Option<FinalOutputKind>,
    user_text: Option<&str>,
) -> Result<()> {
    if let Some(turn_id) = turn_id.filter(|turn_id| !turn_id.is_empty()) {
        let outcome = super::ledger_runner::deliver_worker_final_publication(
            state, session_id, content, turn_id, kind, user_text,
        )
        .await?;
        return match outcome.status {
            super::ledger::DeliveryStatus::Delivered
            | super::ledger::DeliveryStatus::Partial
            | super::ledger::DeliveryStatus::Skipped => Ok(()),
            // A retryable step may be resumed with the same durable claim.
            super::ledger::DeliveryStatus::Retryable => anyhow::bail!(
                "final output delivery for {} turn {} is retryable: {}",
                session_id,
                turn_id,
                outcome.reason.unwrap_or_default()
            ),
            // Unknown/failed outcomes retain evidence; do not cause the retry
            // loop to blindly resend a non-idempotent request.
            super::ledger::DeliveryStatus::Unknown | super::ledger::DeliveryStatus::Failed => {
                warn!(
                    "final output delivery for {} turn {} stopped with {:?}: {}",
                    session_id,
                    turn_id,
                    outcome.status,
                    outcome.reason.unwrap_or_default()
                );
                Ok(())
            }
        };
    }
    let (session, pending_card_id) = {
        let (session_snapshot, pending_card_id, sessions_snapshot) = {
            let mut sessions = state.sessions.lock().await;
            let session = sessions
                .get_mut(session_id)
                .with_context(|| format!("session not found: {}", session_id))?;
            let pending_card_id = super::pending::claim_pending_response_card(session);
            (session.clone(), pending_card_id, sessions.clone())
        };
        persist_sessions(state, &sessions_snapshot).await?;
        (session_snapshot, pending_card_id)
    };

    if session.status == SessionStatus::Closed {
        // Never deliver into a closed session's (possibly stale) topic. The
        // retry scheduler already aborts on closed sessions; this guard covers
        // the direct call sites (legacy final-output requests, auto-resume).
        anyhow::bail!("session is closed: {}", session_id);
    }
    if session.lark_app_id == "local" {
        commit_delivered_final_output(state, session_id, content, turn_id).await?;
        return Ok(());
    }
    let Some(bot) = state.bots.get(&session.lark_app_id) else {
        return Ok(());
    };

    let footer_recipient_open_id = final_output_footer_recipient_open_id(&state.paths, &session);
    let card_json = super::attachments::build_final_output_card(
        content,
        footer_recipient_open_id.as_deref(),
        kind,
        user_text,
        session.cli_id.as_deref(),
    );
    let fallback_reply = || async {
        match session.scope {
            SessionScope::Thread if !session.root_message_id.is_empty() => {
                lark_reply_card_with_opts(state, bot, &session.root_message_id, &card_json, true)
                    .await
                    .map(|_| ())
            }
            _ => lark_send_chat_message(state, bot, &session.chat_id, content)
                .await
                .map(|_| ()),
        }
    };

    if let Some(pending_card_id) = pending_card_id.as_deref() {
        let still_current = {
            let sessions = state.sessions.lock().await;
            sessions
                .get(session_id)
                .and_then(super::pending::claim_pending_response_card)
                .as_deref()
                == Some(pending_card_id)
        };
        if still_current {
            super::pending::write_pending_response_patch_marker(
                &state.paths,
                session_id,
                pending_card_id,
            )
            .await?;
            match lark_update_card(state, bot, pending_card_id, &card_json).await {
                Ok(()) => {
                    super::pending::mark_pending_response_patch_marker_patched(
                        &state.paths,
                        session_id,
                    )
                    .await?;
                    let updated_session = {
                        let mut sessions = state.sessions.lock().await;
                        if let Some(entry) = sessions.get_mut(session_id) {
                            super::pending::mark_pending_response_card_patched_if_current(
                                entry,
                                pending_card_id,
                            );
                            Some(entry.clone())
                        } else {
                            None
                        }
                    };
                    let snapshot = {
                        let sessions = state.sessions.lock().await;
                        sessions.clone()
                    };
                    persist_sessions(state, &snapshot).await?;
                    super::pending::clear_pending_response_patch_marker(&state.paths, session_id)
                        .await?;
                    commit_delivered_final_output(state, session_id, content, turn_id).await?;
                    if let Some(updated_session) = updated_session
                        && updated_session.quote_target_id.as_deref().is_some()
                        && updated_session.last_patched_response_card_id.as_deref()
                            == Some(pending_card_id)
                        && let Some(quote_target_id) = updated_session.quote_target_id.as_deref()
                        && let Err(err) = lark_add_reaction(
                            state,
                            bot,
                            quote_target_id,
                            COMPLETED_REACTION_EMOJI_TYPE,
                        )
                        .await
                    {
                        warn!(
                            "failed to add completion reaction to {}: {}",
                            quote_target_id, err
                        );
                    }
                    return Ok(());
                }
                Err(err) => {
                    let _ = super::pending::clear_pending_response_patch_marker(
                        &state.paths,
                        session_id,
                    )
                    .await;
                    match fallback_reply().await {
                        Ok(()) => {
                            let snapshot = {
                                let mut sessions = state.sessions.lock().await;
                                if let Some(entry) = sessions.get_mut(session_id) {
                                    super::pending::mark_pending_response_card_patched_if_current(
                                        entry,
                                        pending_card_id,
                                    );
                                }
                                sessions.clone()
                            };
                            persist_sessions(state, &snapshot).await?;
                            commit_delivered_final_output(state, session_id, content, turn_id)
                                .await?;
                            return Ok(());
                        }
                        Err(fallback_err) => {
                            if is_lark_message_withdrawn_error(&fallback_err) {
                                return Err(fallback_err);
                            }
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    fallback_reply().await?;
    commit_delivered_final_output(state, session_id, content, turn_id).await
}
