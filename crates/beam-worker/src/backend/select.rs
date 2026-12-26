//! Backend selection from `InitConfig` — multiplexer-agnostic.

use std::sync::Arc;
use std::time::Duration;

use beam_core::{BackendKind, InitConfig, WorkerToDaemon};
use tokio::sync::{Mutex, RwLock};

use super::{
    HerdrBackend, HerdrCoreObserveBackend, HerdrObserveBackend, SessionBackend, ZellijBackend,
    ZellijObserveBackend,
};
use crate::worker_runtime::{PromptRuntime, PromptSource, detect_blocked_prompt};

/// Resolve the mux identity to report in `WorkerToDaemon::Ready`.
///
/// Managed Herdr sessions learn their ids from the handle that created the
/// workspace. Adopted sessions instead attach to an already-running pane
/// through an observe-only backend that has **no** handle, so their identity can
/// only come from the adopt record. Reporting `None` there is not harmless: the
/// daemon treats the herdr ids as its readiness latch (startup-timeout watchdog
/// and turn-card gate), so a `None` both fires a bogus startup timeout and stops
/// new stream cards from being created.
pub(crate) fn ready_herdr_identity(
    managed: Option<(String, String)>,
    adopted_from: Option<&beam_core::AdoptedFrom>,
) -> (Option<String>, Option<String>) {
    if let Some((workspace_id, pane_id)) = managed {
        return (Some(workspace_id), Some(pane_id));
    }
    match adopted_from {
        Some(adopted) => (
            adopted.herdr_workspace_id.clone(),
            adopted.herdr_pane_id.clone(),
        ),
        None => (None, None),
    }
}

/// Resolve the `herdr-core` terminal address to report in
/// `WorkerToDaemon::Ready`.
pub(crate) fn ready_herdr_core_identity(
    init_terminal: Option<&str>,
    adopted_from: Option<&beam_core::AdoptedFrom>,
) -> Option<String> {
    init_terminal
        .map(ToOwned::to_owned)
        .or_else(|| adopted_from.and_then(|adopted| adopted.herdr_core_terminal.clone()))
}

/// The selected backend plus a human label for error messages. For Herdr
/// managed sessions a concrete handle is returned so `run_loop` can read the
/// workspace/pane ids back for `Ready`.
pub(crate) fn select_backend(
    init: &InitConfig,
    session_name: &str,
) -> (
    Arc<dyn SessionBackend>,
    &'static str,
    Option<Arc<HerdrBackend>>,
) {
    if init.backend_kind == BackendKind::Herdr {
        return select_herdr(init, session_name);
    }
    if init.backend_kind == BackendKind::HerdrCore {
        return select_herdr_core(init);
    }
    if let Some(adopted) = init.adopted_from.as_ref()
        && let Some(pane_id) = adopted.zellij_pane_id.clone()
    {
        let session = adopted
            .zellij_session
            .clone()
            .unwrap_or_else(|| session_name.to_string());
        let observe = ZellijObserveBackend::new(
            session,
            pane_id,
            u32::try_from(adopted.original_cli_pid).ok(),
        );
        return (Arc::new(observe), "observe", None);
    }
    let zellij = ZellijBackend::new(session_name.to_string());
    (Arc::new(zellij), "spawn", None)
}

fn select_herdr(
    init: &InitConfig,
    session_name: &str,
) -> (
    Arc<dyn SessionBackend>,
    &'static str,
    Option<Arc<HerdrBackend>>,
) {
    if let Some(adopted) = init.adopted_from.as_ref()
        && let Some(pane_id) = adopted.herdr_pane_id.clone()
    {
        let workspace_id = adopted.herdr_workspace_id.clone().unwrap_or_default();
        let observe = HerdrObserveBackend::new(
            workspace_id,
            pane_id,
            u32::try_from(adopted.original_cli_pid).ok(),
        );
        return (Arc::new(observe), "herdr observe", None);
    }
    let herdr = Arc::new(HerdrBackend::new(
        session_name.to_string(),
        init.working_dir.clone(),
    ));
    let handle = herdr.clone();
    (herdr, "herdr spawn", Some(handle))
}

fn select_herdr_core(
    init: &InitConfig,
) -> (
    Arc<dyn SessionBackend>,
    &'static str,
    Option<Arc<HerdrBackend>>,
) {
    let terminal = init
        .adopted_from
        .as_ref()
        .and_then(|adopted| adopted.herdr_core_terminal.clone())
        .or_else(|| init.herdr_core_terminal.clone())
        .unwrap_or_default();
    let child_pid = init
        .adopted_from
        .as_ref()
        .and_then(|adopted| u32::try_from(adopted.original_cli_pid).ok());
    let observe = HerdrCoreObserveBackend::new(terminal, child_pid);
    (Arc::new(observe), "herdr-core observe", None)
}

/// Context needed by the mux agent-state poller to turn `blocked`
/// transitions into immediate `TuiPrompt` cards.
pub(crate) struct MuxPollerContext {
    pub(crate) backend: Arc<dyn SessionBackend>,
    pub(crate) latest_raw_screen: Arc<RwLock<String>>,
    pub(crate) prompt_runtime: Arc<RwLock<PromptRuntime>>,
    pub(crate) herdr_pane_id: Option<String>,
    pub(crate) herdr_core_terminal: Option<String>,
}

async fn handle_polled_mux_state(
    state: String,
    pane_id: String,
    was_blocked: &mut bool,
    ctx: &MuxPollerContext,
    stdout: &Arc<Mutex<tokio::io::Stdout>>,
) -> Result<(), ()> {
    let is_blocked = state.eq_ignore_ascii_case("blocked");
    crate::worker_runtime::send_message(
        stdout,
        &WorkerToDaemon::MuxAgentState {
            state,
            agent_name: None,
            pane_id,
            message: None,
        },
    )
    .await
    .map_err(|_| ())?;

    if is_blocked && !*was_blocked {
        *was_blocked = true;
        if !ctx
            .prompt_runtime
            .write()
            .await
            .activate(PromptSource::MuxBlocked)
        {
            return Ok(());
        }
        let screen = match ctx.backend.capture_viewport().await {
            Ok(s) if !s.trim().is_empty() => s,
            _ => ctx.latest_raw_screen.read().await.clone(),
        };
        let detected = detect_blocked_prompt(&screen);
        let _ = crate::worker_runtime::send_message(
            stdout,
            &WorkerToDaemon::TuiPrompt {
                description: detected.description,
                options: detected.options,
                multi_select: detected.multi_select,
            },
        )
        .await;
    } else if !is_blocked && *was_blocked {
        *was_blocked = false;
        if ctx
            .prompt_runtime
            .write()
            .await
            .clear_if(PromptSource::MuxBlocked)
        {
            let _ = crate::worker_runtime::send_message(
                stdout,
                &WorkerToDaemon::TuiPromptResolved {
                    selected_text: None,
                },
            )
            .await;
        }
    }
    Ok(())
}

/// Spawn mux agent-state polling on `worker_joins` for backends that expose
/// agent lifecycle state (`Herdr` and `HerdrCore`), emitting
/// `WorkerToDaemon::MuxAgentState` and immediate `TuiPrompt` cards on `blocked`.
pub(crate) fn spawn_mux_agent_state_poller(
    worker_joins: &mut tokio::task::JoinSet<()>,
    stdout: &Arc<Mutex<tokio::io::Stdout>>,
    backend_kind: BackendKind,
    ctx: MuxPollerContext,
) {
    if backend_kind == BackendKind::Herdr
        && let Some(pane_id) = ctx.herdr_pane_id.clone()
    {
        let agent_stdout = stdout.clone();
        worker_joins.spawn(async move {
            let mut was_blocked = false;
            loop {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let Some(state) = crate::backend::herdr::cli::agent_get(&pane_id)
                    .await
                    .ok()
                    .and_then(|payload| crate::backend::herdr::cli::parse_agent_state(&payload))
                else {
                    continue;
                };
                if handle_polled_mux_state(
                    state,
                    pane_id.clone(),
                    &mut was_blocked,
                    &ctx,
                    &agent_stdout,
                )
                .await
                .is_err()
                {
                    break;
                }
            }
        });
    } else if backend_kind == BackendKind::HerdrCore
        && let Some(terminal) = ctx.herdr_core_terminal.clone()
    {
        let agent_stdout = stdout.clone();
        worker_joins.spawn(async move {
            let mut was_blocked = false;
            loop {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let Some(state) = crate::backend::herdr_core::cli::terminal_get(&terminal)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|term| term.status)
                else {
                    continue;
                };
                if handle_polled_mux_state(
                    state,
                    terminal.clone(),
                    &mut was_blocked,
                    &ctx,
                    &agent_stdout,
                )
                .await
                .is_err()
                {
                    break;
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::{ready_herdr_core_identity, ready_herdr_identity};

    fn adopted_herdr(workspace_id: &str, pane_id: &str) -> beam_core::AdoptedFrom {
        beam_core::AdoptedFrom {
            backend_kind: beam_core::BackendKind::Herdr,
            tmux_target: None,
            zellij_session: None,
            zellij_pane_id: None,
            herdr_workspace_id: Some(workspace_id.to_string()),
            herdr_pane_id: Some(pane_id.to_string()),
            herdr_core_terminal: None,
            original_cli_pid: 4242,
            session_id: None,
            cli_id: Some("traex".to_string()),
            cwd: "/tmp/project".to_string(),
            pane_cols: None,
            pane_rows: None,
        }
    }

    #[test]
    fn managed_herdr_ready_uses_handle_ids() {
        let adopted = adopted_herdr("w1", "w1:p1");
        assert_eq!(
            ready_herdr_identity(
                Some(("w9".to_string(), "w9:p2".to_string())),
                Some(&adopted)
            ),
            (Some("w9".to_string()), Some("w9:p2".to_string())),
            "a managed spawn must report the pane it created"
        );
    }

    #[test]
    fn adopted_herdr_ready_falls_back_to_adopt_record() {
        // Observe-only adopted sessions have no managed handle; without this
        // fallback Ready reports None and the daemon drops the adopt identity.
        let adopted = adopted_herdr("w8", "w8:p1");
        assert_eq!(
            ready_herdr_identity(None, Some(&adopted)),
            (Some("w8".to_string()), Some("w8:p1".to_string()))
        );
    }

    #[test]
    fn non_adopted_ready_without_handle_reports_no_ids() {
        assert_eq!(ready_herdr_identity(None, None), (None, None));
    }

    #[test]
    fn herdr_core_ready_identity_prefers_init_and_falls_back_to_adopt() {
        let mut adopted = adopted_herdr("w1", "w1:p1");
        adopted.backend_kind = beam_core::BackendKind::HerdrCore;
        adopted.herdr_workspace_id = None;
        adopted.herdr_pane_id = None;
        adopted.herdr_core_terminal = Some("t7".to_string());

        assert_eq!(
            ready_herdr_core_identity(Some("vps/t3"), Some(&adopted)).as_deref(),
            Some("vps/t3")
        );
        assert_eq!(
            ready_herdr_core_identity(None, Some(&adopted)).as_deref(),
            Some("t7")
        );
        assert_eq!(ready_herdr_core_identity(None, None), None);
    }
}
