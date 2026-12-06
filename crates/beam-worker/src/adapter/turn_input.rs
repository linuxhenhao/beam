use std::collections::VecDeque;
use std::path::PathBuf;

use beam_core::{FinalOutputKind, TurnOrigin};

/// Immutable identity of the input being written. Adapters with a reliable
/// transcript occurrence model use this to bind a completed assistant output
/// back to the turn that submitted it; adapters without one ignore it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnInputContext {
    pub turn_id: String,
    pub origin: TurnOrigin,
    pub context_path: Option<PathBuf>,
}

/// Where a completed output came from. `Bound` is the only variant the
/// runtime may use to tag output with a model turn; `Unattributed` keeps the
/// legacy current-turn fallback so adapters without bindings still reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputAttribution {
    Bound { turn_id: String, source_key: String },
    Local { source_key: String },
    Unattributed { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedOutput {
    pub content: String,
    pub attribution: OutputAttribution,
    pub kind: Option<FinalOutputKind>,
    pub user_text: Option<String>,
}

/// Binding of an assistant output to the input occurrence it answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TurnBinding {
    Bound { turn_id: String },
    Local { user_text: Option<String> },
    Unattributed { reason: String },
}

/// One input occurrence submitted by the daemon, recorded just before the
/// adapter typed it. `boundary` is a transcript byte offset captured before
/// submission so a later drain can reject identical text from older turns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingInputOccurrence {
    pub turn_id: String,
    pub normalized_text: String,
    pub boundary: Option<u64>,
}

/// Bound on queued occurrences so a transcript that never echoes input cannot
/// grow the adapter state without limit.
pub(crate) const MAX_PENDING_INPUTS: usize = 64;

pub(crate) fn push_pending_input(
    pending: &mut VecDeque<PendingInputOccurrence>,
    occurrence: PendingInputOccurrence,
) {
    if pending.len() >= MAX_PENDING_INPUTS
        && let Some(dropped) = pending.pop_front()
    {
        tracing::warn!(
            turn = %dropped.turn_id,
            "dropping oldest pending input occurrence without a transcript match"
        );
    }
    pending.push_back(occurrence);
}

/// Take the earliest submitted occurrence that matches `normalized_text` and
/// is at/after its captured boundary. Taking by insertion order keeps
/// identical A/B input text distinct, and a stale boundary cannot claim a
/// later occurrence.
pub(crate) fn take_matching_pending_input(
    pending: &mut VecDeque<PendingInputOccurrence>,
    normalized_text: &str,
    offset: u64,
) -> Option<PendingInputOccurrence> {
    let index = pending.iter().position(|occurrence| {
        occurrence.normalized_text == normalized_text
            && occurrence
                .boundary
                .map(|boundary| offset >= boundary)
                .unwrap_or(true)
    })?;
    pending.remove(index)
}

pub(crate) fn completed_output_for_binding(
    content: String,
    binding: TurnBinding,
    source_key: String,
) -> CompletedOutput {
    match binding {
        TurnBinding::Bound { turn_id } => CompletedOutput {
            content,
            attribution: OutputAttribution::Bound {
                turn_id,
                source_key,
            },
            kind: None,
            user_text: None,
        },
        TurnBinding::Local {
            user_text: Some(user_text),
        } => CompletedOutput {
            content,
            attribution: OutputAttribution::Local { source_key },
            kind: Some(FinalOutputKind::LocalTurn),
            user_text: Some(user_text),
        },
        TurnBinding::Local { user_text: None } => CompletedOutput {
            content,
            attribution: OutputAttribution::Local { source_key },
            kind: Some(FinalOutputKind::LocalTurnHeadless),
            user_text: None,
        },
        TurnBinding::Unattributed { reason } => CompletedOutput {
            content,
            attribution: OutputAttribution::Unattributed { reason },
            kind: None,
            user_text: None,
        },
    }
}
