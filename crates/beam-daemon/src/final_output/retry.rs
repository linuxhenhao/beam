//! Retry scheduling, deduplication markers, and persistence helpers.

use crate::*;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;

fn marker_mutex() -> &'static AsyncMutex<()> {
    static MUTEX: OnceLock<AsyncMutex<()>> = OnceLock::new();
    MUTEX.get_or_init(|| AsyncMutex::new(()))
}

// ---------------------------------------------------------------------------
// retry delay & markers
// ---------------------------------------------------------------------------

pub(crate) fn next_final_output_retry_delay_ms(attempt: usize) -> Option<u64> {
    FINAL_OUTPUT_RETRY_BACKOFF_MS.get(attempt).copied()
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct FinalOutputRetryMarker {
    pub(crate) session_id: String,
    pub(crate) content: String,
    pub(crate) turn_id: Option<String>,
    pub(crate) kind: Option<FinalOutputKind>,
    pub(crate) user_text: Option<String>,
    pub(crate) attempt: usize,
    pub(crate) created_at: String,
    pub(crate) publication_id: Option<String>,
    pub(crate) step: Option<String>,
}

fn load_final_output_retry_markers_sync(paths: &BeamPaths) -> Vec<FinalOutputRetryMarker> {
    match beam_core::persist::read_json::<Vec<FinalOutputRetryMarker>>(
        &paths.final_output_retries_json(),
    ) {
        Ok(Some(markers)) => markers,
        Ok(None) | Err(_) => Vec::new(),
    }
}

fn save_final_output_retry_markers_sync(paths: &BeamPaths, markers: &[FinalOutputRetryMarker]) {
    if markers.is_empty() {
        let _ = std::fs::remove_file(paths.final_output_retries_json());
        return;
    }
    let _ = beam_core::persist::atomic_write_json(
        &paths.final_output_retries_json(),
        &markers.to_vec(),
    );
}

pub(crate) async fn persist_final_output_retry_marker(
    state: &AppState,
    marker: FinalOutputRetryMarker,
) {
    let _guard = marker_mutex().lock().await;
    let mut markers = load_final_output_retry_markers_sync(&state.paths);
    // Replace existing marker for this (session_id, turn_id) pair
    let turn_id_str = marker.turn_id.as_deref().unwrap_or("");
    markers.retain(|m| {
        !(m.session_id == marker.session_id && m.turn_id.as_deref().unwrap_or("") == turn_id_str)
    });
    markers.push(marker);
    save_final_output_retry_markers_sync(&state.paths, &markers);
}

pub(crate) async fn clear_final_output_retry(
    state: &AppState,
    session_id: &str,
    turn_id: Option<&str>,
) {
    let _guard = marker_mutex().lock().await;
    let mut markers = load_final_output_retry_markers_sync(&state.paths);
    let before = markers.len();
    let turn_id_str = turn_id.unwrap_or("");
    markers.retain(|m| {
        !(m.session_id == session_id && m.turn_id.as_deref().unwrap_or("") == turn_id_str)
    });
    if markers.len() != before {
        save_final_output_retry_markers_sync(&state.paths, &markers);
    }
}

// ---------------------------------------------------------------------------
// turn key & dedupe
// ---------------------------------------------------------------------------

pub(crate) fn final_output_turn_key(session_id: &str, turn_id: &str) -> Option<String> {
    if turn_id.is_empty() {
        None
    } else {
        Some(format!("{}:{}", session_id, turn_id))
    }
}

pub(crate) fn should_skip_worker_final_output(session: &Session, turn_id: &str) -> bool {
    if !turn_id.is_empty() && session.last_final_output_turn_id.as_deref() == Some(turn_id) {
        return true;
    }
    false
}

// ---------------------------------------------------------------------------
// abort check
// ---------------------------------------------------------------------------

pub(crate) fn should_abort_final_output_delivery(session: Option<&Session>) -> bool {
    session
        .map(|session| session.status == SessionStatus::Closed)
        .unwrap_or(true)
}

// ---------------------------------------------------------------------------
// scheduled delivery with retry
// ---------------------------------------------------------------------------

pub(crate) fn schedule_final_output_delivery(
    state: AppState,
    session_id: String,
    content: String,
    turn_id: Option<String>,
    kind: Option<FinalOutputKind>,
    user_text: Option<String>,
    attempt: usize,
) {
    let Some(delay_ms) = next_final_output_retry_delay_ms(attempt) else {
        return;
    };
    tokio::spawn(async move {
        // Persist retry marker so daemon restart can resume delivery.
        persist_final_output_retry_marker(
            &state,
            FinalOutputRetryMarker {
                session_id: session_id.clone(),
                content: content.clone(),
                turn_id: turn_id.clone(),
                kind,
                user_text: user_text.clone(),
                attempt,
                created_at: chrono::Utc::now().to_rfc3339(),
                publication_id: turn_id.as_deref().map(|turn_id| {
                    format!("auto_{}_{}", turn_id, super::ledger::digest_text(&content))
                }),
                step: Some("main".to_string()),
            },
        )
        .await;
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        let turn_key = turn_id
            .as_deref()
            .and_then(|turn_id| final_output_turn_key(&session_id, turn_id));

        let session_closed = {
            let sessions = state.sessions.lock().await;
            should_abort_final_output_delivery(sessions.get(&session_id))
        };
        if session_closed {
            if let Some(turn_key) = turn_key.as_deref() {
                state
                    .inflight_final_output_turns
                    .lock()
                    .await
                    .remove(turn_key);
            }
            return;
        }

        match super::delivery::deliver_final_output_once(
            &state,
            &session_id,
            &content,
            turn_id.as_deref(),
            kind,
            user_text.as_deref(),
        )
        .await
        {
            Ok(()) => {
                clear_final_output_retry(&state, &session_id, turn_id.as_deref()).await;
                if let Some(turn_key) = turn_key.as_deref() {
                    state
                        .inflight_final_output_turns
                        .lock()
                        .await
                        .remove(turn_key);
                }
            }
            Err(err) => {
                if is_lark_message_withdrawn_error(&err) {
                    warn!(
                        "final output delivery for {} aborted because the root message was withdrawn",
                        session_id
                    );
                    if let Some(turn_key) = turn_key.as_deref() {
                        state
                            .inflight_final_output_turns
                            .lock()
                            .await
                            .remove(turn_key);
                    }
                    let _ = close_session(State(state.clone()), AxumPath(session_id.clone())).await;
                    return;
                }
                let next = attempt + 1;
                let Some(next_delay_ms) = next_final_output_retry_delay_ms(next) else {
                    clear_final_output_retry(&state, &session_id, turn_id.as_deref()).await;
                    if let Some(turn_key) = turn_key.as_deref() {
                        state
                            .inflight_final_output_turns
                            .lock()
                            .await
                            .remove(turn_key);
                    }
                    warn!(
                        "final output delivery gave up for {} after {} attempts: {}",
                        session_id, next, err
                    );
                    return;
                };
                warn!(
                    "final output delivery attempt {} failed for {}: {}; retrying in {}ms",
                    next, session_id, err, next_delay_ms
                );
                schedule_final_output_delivery(
                    state, session_id, content, turn_id, kind, user_text, next,
                );
            }
        }
    });
}

// ---------------------------------------------------------------------------
// durable publication recovery
// ---------------------------------------------------------------------------

/// Schedule a retry for an existing publication using the historical backoff.
pub(crate) fn schedule_publication_retry(
    state: AppState,
    session_id: String,
    turn_id: String,
    publication_id: String,
    attempt: usize,
) {
    let Some(delay_ms) = next_final_output_retry_delay_ms(attempt) else {
        warn!(
            "final publication {} for {} turn {} exhausted retries",
            publication_id, session_id, turn_id
        );
        return;
    };
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        let session_closed = {
            let sessions = state.sessions.lock().await;
            should_abort_final_output_delivery(sessions.get(&session_id))
        };
        if session_closed {
            return;
        }
        match super::ledger_runner::resume_publication(
            &state,
            &session_id,
            &turn_id,
            &publication_id,
        )
        .await
        {
            Ok(outcome) => match outcome.status {
                super::ledger::DeliveryStatus::Retryable => {
                    schedule_publication_retry(
                        state,
                        session_id,
                        turn_id,
                        publication_id,
                        attempt + 1,
                    );
                }
                super::ledger::DeliveryStatus::Unknown | super::ledger::DeliveryStatus::Failed => {
                    warn!(
                        "final publication {} for {} turn {} stopped with {:?}: {}",
                        publication_id,
                        session_id,
                        turn_id,
                        outcome.status,
                        outcome.reason.unwrap_or_default()
                    );
                }
                _ => {}
            },
            Err(err) => warn!(
                "failed to resume final publication {} for {} turn {}: {}",
                publication_id, session_id, turn_id, err
            ),
        }
    });
}

fn publication_needs_recovery(publication: &super::ledger::Publication) -> bool {
    let has_in_flight = matches!(
        publication.main.state,
        super::ledger::DeliveryState::InFlight
    ) || publication
        .attachments
        .iter()
        .any(|step| matches!(step.state, super::ledger::DeliveryState::InFlight));
    if has_in_flight {
        // Normalize crashed in-flight evidence before deciding whether to
        // resume; a main that becomes Unknown must not be resent.
        return true;
    }
    if matches!(
        publication.main.state,
        super::ledger::DeliveryState::Unknown { .. } | super::ledger::DeliveryState::Failed { .. }
    ) {
        return false;
    }
    if publication.main.state.is_confirmed() {
        return publication.has_retryable_steps();
    }
    true
}

/// Recover durable publications after daemon startup: turn crashed InFlight
/// steps into Unknown, and resume only retryable/unconfirmed work for active
/// sessions.
pub(crate) async fn recover_final_output_deliveries(state: &AppState) {
    let active_sessions: HashSet<String> = {
        let sessions = state.sessions.lock().await;
        sessions
            .values()
            .filter(|session| session.status == SessionStatus::Active)
            .map(|session| session.session_id.clone())
            .collect()
    };
    let root = state.paths.turn_deliveries_dir();
    let session_dirs = match std::fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return,
        Err(err) => {
            warn!("failed to scan turn delivery ledgers: {}", err);
            return;
        }
    };
    for session_dir in session_dirs.flatten() {
        let dir = session_dir.path();
        if !dir.is_dir() {
            continue;
        }
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                continue;
            }
            let ledger =
                match beam_core::persist::read_json::<super::ledger::TurnDeliveryLedger>(&path) {
                    Ok(Some(ledger)) => ledger,
                    Ok(None) => continue,
                    Err(err) => {
                        warn!("failed to read delivery ledger {}: {}", path.display(), err);
                        continue;
                    }
                };
            if !active_sessions.contains(&ledger.session_id) {
                continue;
            }
            for publication in &ledger.publications {
                if publication.response_kind != beam_core::ResponseKind::Final {
                    continue;
                }
                if !publication_needs_recovery(publication) {
                    continue;
                }
                if let Err(err) = super::ledger::normalize_in_flight_steps(
                    &state.paths,
                    &ledger.session_id,
                    &ledger.turn_id,
                    &publication.publication_id,
                )
                .await
                {
                    warn!(
                        "failed to normalize in-flight steps for {} turn {}: {}",
                        ledger.session_id, ledger.turn_id, err
                    );
                    continue;
                }
                let refreshed = super::ledger::read_publication(
                    &state.paths,
                    &ledger.session_id,
                    &ledger.turn_id,
                    &publication.publication_id,
                )
                .await
                .ok()
                .flatten();
                let Some(refreshed) = refreshed else {
                    continue;
                };
                if !publication_needs_recovery(&refreshed) {
                    continue;
                }
                info!(
                    "resuming final publication {} for {} turn {}",
                    publication.publication_id, ledger.session_id, ledger.turn_id
                );
                schedule_publication_retry(
                    state.clone(),
                    ledger.session_id.clone(),
                    ledger.turn_id.clone(),
                    publication.publication_id.clone(),
                    0,
                );
            }
        }
    }
}
