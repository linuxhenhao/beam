use super::*;

/// Stable turn key for a local terminal output. It deliberately does not use
/// the session's current IM turn: local output must not claim a remote turn.
pub(crate) fn local_output_turn_id(source_key: &str) -> String {
    let digest = Sha256::digest(source_key.as_bytes());
    let mut hex = String::with_capacity(16);
    use std::fmt::Write as _;
    for byte in digest.iter().take(8) {
        let _ = write!(hex, "{byte:02x}");
    }
    format!("local-{hex}")
}

/// Turn a poll result into final-output IPC messages.
///
/// Bound outputs use their own turn id. Local outputs get a stable local turn
/// key. Unattributed output is dropped with a warning; adapters without a
/// binding model report completed output through `PollResult::final_output`
/// instead.
pub(crate) fn poll_final_output_messages(
    poll: &PollResult,
    current_turn_id: &str,
    session_id: &str,
) -> Vec<WorkerToDaemon> {
    if !poll.completed_outputs.is_empty() {
        let mut messages = Vec::with_capacity(poll.completed_outputs.len());
        for output in &poll.completed_outputs {
            let (turn_id, kind, user_text) = match &output.attribution {
                OutputAttribution::Bound { turn_id, .. } => {
                    (turn_id.clone(), output.kind, output.user_text.clone())
                }
                OutputAttribution::Local { source_key } => {
                    let kind = output
                        .kind
                        .or(Some(beam_core::FinalOutputKind::LocalTurnHeadless));
                    (
                        local_output_turn_id(source_key),
                        kind,
                        output.user_text.clone(),
                    )
                }
                OutputAttribution::Unattributed { reason } => {
                    warn!(
                        session = %session_id,
                        turn = %current_turn_id,
                        reason = %reason,
                        "dropping unattributed adapter output"
                    );
                    continue;
                }
            };
            messages.push(WorkerToDaemon::FinalOutput {
                content: output.content.clone(),
                turn_id,
                kind,
                user_text,
            });
        }
        return messages;
    }
    match &poll.final_output {
        Some(content) => vec![WorkerToDaemon::FinalOutput {
            content: content.clone(),
            turn_id: current_turn_id.to_string(),
            kind: poll.final_output_kind,
            user_text: poll.final_output_user_text.clone(),
        }],
        None => Vec::new(),
    }
}
