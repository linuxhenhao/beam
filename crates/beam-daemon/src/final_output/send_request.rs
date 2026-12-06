//! Explicit turn identity and frozen reply-context resolution for `beam send`.
//!
//! PR4 wires the reliable explicit path: the request names a turn (directly or
//! through an immutable context), the daemon loads the authoritative
//! `TurnRecord`, and delivery uses that record's frozen `TurnReplyContext`.
//! Final sends never fall back to the session's current turn.

use std::path::PathBuf;

use anyhow::Context;
use beam_core::{ResponseKind, SendSource, TurnContext, read_turn_record};

use crate::*;

/// Reply routing used by one send. Built from the session projection for the
/// legacy path and from the frozen turn record for the explicit path.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedSendContext {
    pub(crate) source: SendSource,
    pub(crate) turn_id: Option<String>,
    pub(crate) lark_app_id: String,
    pub(crate) chat_id: String,
    pub(crate) root_message_id: Option<String>,
    pub(crate) quote_message_id: Option<String>,
    pub(crate) sender_open_id: Option<String>,
    pub(crate) owner_fallback_open_id: Option<String>,
    pub(crate) scope: SessionScope,
}

impl ResolvedSendContext {
    pub(crate) fn from_session(session: &Session) -> Self {
        Self {
            source: SendSource::LegacyUnbound,
            turn_id: None,
            lark_app_id: session.lark_app_id.clone(),
            chat_id: session.chat_id.clone(),
            root_message_id: (!session.root_message_id.is_empty())
                .then(|| session.root_message_id.clone()),
            quote_message_id: session.quote_target_id.clone(),
            sender_open_id: session.quote_target_sender_open_id.clone(),
            owner_fallback_open_id: session.owner_open_id.clone(),
            scope: session.scope,
        }
    }

    pub(crate) fn from_turn(record: &TurnRecord) -> Self {
        Self {
            source: SendSource::ExplicitTurn,
            turn_id: Some(record.turn_id.clone()),
            lark_app_id: record.reply.lark_app_id.clone(),
            chat_id: record.reply.chat_id.clone(),
            root_message_id: record
                .reply
                .root_message_id
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string),
            quote_message_id: record
                .reply
                .quote_message_id
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string),
            sender_open_id: record.reply.sender_open_id.clone(),
            owner_fallback_open_id: record.reply.owner_fallback_open_id.clone(),
            scope: record.reply.scope,
        }
    }
}

/// Resolve a request's send context.
///
/// Order: explicit turn id / immutable context file, then a native verified
/// adapter/tool/hook binding (not wired into the HTTP send path in PR4), then
/// the legacy session projection. A `final` request without a reliable turn is
/// rejected instead of binding to whatever turn is current.
pub(crate) async fn resolve_send_context(
    state: &AppState,
    session_id: &str,
    session: &Session,
    req: &FinalOutputRequest,
) -> Result<ResolvedSendContext> {
    let explicit = explicit_turn_identity(state, session_id, req).await?;
    match explicit {
        Some((turn_id, supplied_context)) => {
            if req.response_kind.is_none() {
                anyhow::bail!(
                    "--response-kind is required when --turn-id or --turn-context-file is supplied"
                );
            }
            let record = load_authoritative_turn(state, session_id, &turn_id).await?;
            if let Some(context) = supplied_context
                && context.reply != record.reply
            {
                anyhow::bail!(
                    "turn context does not match the authoritative turn record for \"{}\"",
                    turn_id
                );
            }
            Ok(ResolvedSendContext::from_turn(&record))
        }
        None => match req.response_kind {
            Some(ResponseKind::Final) => {
                // Native verified adapter/tool/hook identity is not supplied on
                // this HTTP path yet. Refuse to guess from the current turn.
                anyhow::bail!(
                    "response_kind=final requires --turn-id or --turn-context-file; \
                     refusing to bind the final response to the session's current turn"
                )
            }
            _ => Ok(ResolvedSendContext::from_session(session)),
        },
    }
}

async fn load_authoritative_turn(
    state: &AppState,
    session_id: &str,
    turn_id: &str,
) -> Result<TurnRecord> {
    let paths = state.paths.clone();
    let session_id = session_id.to_string();
    let turn_id = turn_id.to_string();
    let lookup_id = turn_id.clone();
    let record =
        tokio::task::spawn_blocking(move || read_turn_record(&paths, &session_id, &lookup_id))
            .await
            .context("turn record read task failed")??;
    record.with_context(|| {
        format!(
            "unknown turn \"{}\"; provide a valid --turn-id or --turn-context-file",
            turn_id
        )
    })
}

async fn explicit_turn_identity(
    state: &AppState,
    session_id: &str,
    req: &FinalOutputRequest,
) -> Result<Option<(String, Option<TurnContext>)>> {
    let mut chosen = match req.turn_id.as_deref() {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                anyhow::bail!("turn_id must not be empty");
            }
            Some(trimmed.to_string())
        }
        None => None,
    };
    let mut supplied_context: Option<TurnContext> = None;

    if let Some(context) = req.turn_context.as_ref() {
        merge_context(
            session_id,
            context,
            &mut chosen,
            &mut supplied_context,
            "turn_context",
        )?;
    }

    if let Some(raw_path) = req.turn_context_file.as_deref() {
        if raw_path.trim().is_empty() {
            anyhow::bail!("turn_context_file must not be empty");
        }
        let context = read_turn_context_file(state, raw_path).await?;
        merge_context(
            session_id,
            &context,
            &mut chosen,
            &mut supplied_context,
            "turn_context_file",
        )?;
    }

    Ok(chosen.map(|turn_id| (turn_id, supplied_context)))
}

fn merge_context(
    session_id: &str,
    context: &TurnContext,
    chosen: &mut Option<String>,
    supplied_context: &mut Option<TurnContext>,
    label: &str,
) -> Result<()> {
    context.validate()?;
    if context.session_id != session_id {
        anyhow::bail!(
            "{} session_id \"{}\" does not match request session \"{}\"",
            label,
            context.session_id,
            session_id
        );
    }
    match chosen {
        Some(existing) if existing != &context.turn_id => {
            anyhow::bail!(
                "conflicting turn identity: {} says \"{}\" but the request says \"{}\"",
                label,
                context.turn_id,
                existing
            );
        }
        Some(_) => {}
        None => *chosen = Some(context.turn_id.clone()),
    }
    if let Some(existing) = supplied_context {
        if existing.turn_id != context.turn_id || existing.reply != context.reply {
            anyhow::bail!(
                "conflicting {} values for turn \"{}\"",
                label,
                context.turn_id
            );
        }
    } else {
        *supplied_context = Some(context.clone());
    }
    Ok(())
}

async fn read_turn_context_file(state: &AppState, raw_path: &str) -> Result<TurnContext> {
    let path = PathBuf::from(raw_path);
    let canonical = tokio::fs::canonicalize(&path)
        .await
        .with_context(|| format!("failed to resolve turn context file: {}", path.display()))?;
    let root = state.paths.root();
    let canonical_root = tokio::fs::canonicalize(root)
        .await
        .unwrap_or_else(|_| root.to_path_buf());
    if !canonical.starts_with(&canonical_root) {
        anyhow::bail!(
            "turn_context_file must be under BEAM home ({}): {}",
            canonical_root.display(),
            canonical.display()
        );
    }
    let bytes = tokio::fs::read(&canonical)
        .await
        .with_context(|| format!("failed to read turn context file: {}", canonical.display()))?;
    let context: TurnContext = serde_json::from_slice(&bytes)
        .with_context(|| format!("failed to parse turn context file: {}", canonical.display()))?;
    context.validate()?;
    Ok(context)
}

/// Resolve the mention-back target open_id from the legacy session projection.
#[cfg(test)]
pub(crate) fn resolve_mention_back_target(session: &Session) -> Result<String> {
    resolve_mention_back_from(
        session.quote_target_sender_open_id.as_deref(),
        session.owner_open_id.as_deref(),
    )
}

/// Resolve mention-back from the send context, preferring the frozen sender.
pub(crate) fn resolve_mention_back_target_from(context: &ResolvedSendContext) -> Result<String> {
    resolve_mention_back_from(
        context.sender_open_id.as_deref(),
        context.owner_fallback_open_id.as_deref(),
    )
}

fn resolve_mention_back_from(
    sender_open_id: Option<&str>,
    owner_fallback_open_id: Option<&str>,
) -> Result<String> {
    sender_open_id
        .or(owner_fallback_open_id)
        .filter(|value| !value.trim().is_empty())
        .map(|value| value.trim().to_string())
        .with_context(|| {
            "--mention-back requires a sender to mention, but the send context has no \
             sender_open_id (quote_target_sender_open_id) or owner_fallback_open_id \
             (owner_open_id). \
             Use --mention <open_id[:name]> or --no-mention instead."
        })
}

/// Resolve where to send the message from the frozen context and request flags.
pub(crate) fn resolve_send_target(
    context: &ResolvedSendContext,
    req: &FinalOutputRequest,
) -> Result<(String, Option<String>, bool)> {
    let chat_id = req
        .chat_id
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .map(|value| value.trim().to_string())
        .unwrap_or_else(|| context.chat_id.clone());

    if let Some(ref into_id) = req.into {
        let into_id = into_id.trim().to_string();
        if into_id.is_empty() {
            anyhow::bail!("--into requires a non-empty message_id");
        }
        return Ok((chat_id, Some(into_id), true));
    }

    if req.top_level {
        return Ok((chat_id, None, false));
    }

    match context.scope {
        SessionScope::Thread => match context.root_message_id.as_deref() {
            Some(root_message_id) if !root_message_id.is_empty() => {
                Ok((chat_id, Some(root_message_id.to_string()), true))
            }
            _ => Ok((chat_id, None, false)),
        },
        SessionScope::Chat => {
            let quote_target = if req.no_quote {
                None
            } else if let Some(ref explicit_quote) = req.quote {
                Some(explicit_quote.trim().to_string())
            } else {
                context
                    .quote_message_id
                    .as_deref()
                    .filter(|value| !value.trim().is_empty())
                    .map(|value| value.trim().to_string())
            };

            match quote_target {
                Some(target_msg_id) if !target_msg_id.is_empty() => {
                    Ok((chat_id, Some(target_msg_id), false))
                }
                _ => Ok((chat_id, None, false)),
            }
        }
    }
}

/// Only final sends may consume the pending response card, and an explicit
/// turn may only do so when the card belongs to that turn. This keeps a delayed
/// A response from patching B's pending card while still allowing A's own card
/// to be completed after B starts.
pub(crate) fn turn_allows_pending_patch(context: &ResolvedSendContext, session: &Session) -> bool {
    match context.turn_id.as_deref() {
        Some(turn_id) => {
            super::pending::claim_pending_response_card_for_turn(session, Some(turn_id)).is_some()
        }
        None => super::pending::claim_pending_response_card(session).is_some(),
    }
}

pub(crate) fn publication_id_for_request(req: &FinalOutputRequest) -> Result<String> {
    match req.publication_id.as_deref() {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                anyhow::bail!("publication_id must not be empty");
            }
            Ok(trimmed.to_string())
        }
        None => Ok(format!("pub_{}", Uuid::new_v4().simple())),
    }
}

/// Reply with an interactive card, falling back to plain text when the target
/// was withdrawn. Returns the delivered message id.
pub(crate) async fn reply_card_or_fallback_plain_on_withdrawn(
    state: &AppState,
    bot: &BotConfig,
    chat_id: &str,
    message_id: &str,
    card_json: &str,
    plain_content: &str,
    reply_in_thread: bool,
) -> Result<String> {
    match lark_reply_card_with_opts(state, bot, message_id, card_json, reply_in_thread).await {
        Ok(message_id) => Ok(message_id),
        Err(err) if should_fallback_to_plain_on_withdrawn(&err) => {
            warn!(
                "reply card target message withdrawn, falling back to plain chat message: {}",
                err
            );
            lark_send_chat_message(state, bot, chat_id, plain_content).await
        }
        Err(err) => Err(err),
    }
}
