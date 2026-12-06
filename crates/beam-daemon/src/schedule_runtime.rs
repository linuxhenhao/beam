//! Claimed schedule runs and terminal settlement.
//!
//! The scan is intentionally a plain 30-second loop. Claiming, spawning and
//! settlement are injected so tests can use a fake clock/executor without a
//! live worker.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use beam_core::{
    ClaimOutcome, ClaimRequest, ClaimTrigger, FrozenExecutionConfig, RunDeliveryState,
    RunExecutionState, RunSettlement, ScheduleRun, SessionScope, claim_run, mark_run_spawned,
    reconcile_control_and_map, settle_run_if_current,
};
use chrono::{DateTime, Utc};
use tracing::{debug, info, warn};

use crate::*;

const SCHEDULE_RUN_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const SCAN_INTERVAL: Duration = Duration::from_secs(30);

pub(crate) trait ScheduleClock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

pub(crate) struct SystemClock;

impl ScheduleClock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// Executes one claimed run and returns terminal execution/delivery evidence.
#[async_trait]
pub(crate) trait ScheduleExecutor: Send + Sync {
    async fn execute(&self, state: &AppState, run: &ScheduleRun) -> Result<RunSettlement>;
}

pub(crate) struct LiveScheduleExecutor;

#[async_trait]
impl ScheduleExecutor for LiveScheduleExecutor {
    async fn execute(&self, state: &AppState, run: &ScheduleRun) -> Result<RunSettlement> {
        execute_live_run(state, run).await
    }
}

/// Start the background scan. Each tick claims due occurrences and spawns at
/// most one execution per task.
pub(crate) fn spawn_schedule_loop(state: AppState) {
    tokio::spawn(async move {
        let executor: Arc<dyn ScheduleExecutor> = Arc::new(LiveScheduleExecutor);
        let clock = SystemClock;
        loop {
            tokio::time::sleep(SCAN_INTERVAL).await;
            if let Err(err) = scan_once(&state, &clock, executor.clone()).await {
                warn!("schedule scan failed: {}", err);
            }
        }
    });
}

/// One scan pass with an injected clock and executor. Returns how many runs
/// were spawned.
pub(crate) async fn scan_once(
    state: &AppState,
    clock: &dyn ScheduleClock,
    executor: Arc<dyn ScheduleExecutor>,
) -> Result<usize> {
    reconcile_control_and_map(&state.paths)?;
    let controls = beam_core::list_controls(&state.paths)?;
    let now = clock.now();
    let mut spawned = 0;
    for control in controls {
        // A crash between the terminal run write and the control update leaves
        // the run in `Settling`; retry the same settlement idempotently.
        if let Some(active_run_id) = control.active_run_id.as_deref()
            && let Some(run) = beam_core::get_run(&state.paths, active_run_id)?
            && matches!(run.settlement, beam_core::SettlementState::Settling)
        {
            let settlement = RunSettlement {
                execution: run.execution.clone(),
                delivery: run.delivery.clone(),
                output: run.output.clone(),
                output_path: run.output_path.clone(),
                output_digest: run.output_digest.clone(),
                terminal_reason: run.terminal_reason.clone(),
            };
            if let Err(err) =
                settle_run_if_current(&state.paths, &run.run_id, run.claim_revision, settlement)
            {
                warn!(run = %run.run_id, "schedule settlement retry failed: {}", err);
            }
        }
        if control.deleted || !control.task.enabled {
            continue;
        }
        let Some(next_run_at) = control.task.next_run_at.as_deref() else {
            continue;
        };
        let Ok(scheduled_for) = DateTime::parse_from_rfc3339(next_run_at) else {
            warn!(
                task = %control.task_id,
                next_run_at,
                "schedule task has invalid next_run_at"
            );
            continue;
        };
        if scheduled_for.with_timezone(&Utc) > now {
            continue;
        }
        let execution_config = match freeze_execution_config(state, &control.task) {
            Ok(config) => config,
            Err(err) => {
                warn!(task = %control.task_id, "schedule execution config unavailable: {}", err);
                continue;
            }
        };
        let request = ClaimRequest {
            task_id: control.task_id.clone(),
            trigger: ClaimTrigger::Automatic,
            execution_config,
            session_id: Uuid::new_v4().to_string(),
            turn_id: crate::session_creation::next_session_turn_id(),
        };
        match claim_run(&state.paths, request, now)? {
            ClaimOutcome::Claimed(result) => {
                if let Some(err) = result.projection_error {
                    warn!(run = %result.run.run_id, "schedule map projection failed: {}", err);
                }
                if result.needs_spawn {
                    spawn_claimed_run(state.clone(), executor.clone(), result.run);
                    spawned += 1;
                }
            }
            ClaimOutcome::Existing(result) => {
                if result.needs_spawn {
                    spawn_claimed_run(state.clone(), executor.clone(), result.run);
                    spawned += 1;
                }
            }
            ClaimOutcome::Blocked(blocked) => {
                debug!(
                    task = %control.task_id,
                    reason = %blocked.reason,
                    active_run = ?blocked.active_run_id,
                    "schedule occurrence not claimed"
                );
            }
        }
    }
    Ok(spawned)
}

/// Claim and spawn one manual run. The response carries the stable run id.
pub(crate) async fn start_manual_run(
    state: &AppState,
    executor: Arc<dyn ScheduleExecutor>,
    task_id: &str,
    request_id: &str,
    now: DateTime<Utc>,
) -> Result<ClaimOutcome> {
    reconcile_control_and_map(&state.paths)?;
    let Some(control) = beam_core::get_control(&state.paths, task_id)? else {
        return Ok(ClaimOutcome::Blocked(beam_core::ClaimBlocked {
            reason: "missing_task".to_string(),
            active_run_id: None,
            run_id: None,
        }));
    };
    if control.deleted {
        return Ok(ClaimOutcome::Blocked(beam_core::ClaimBlocked {
            reason: "deleted".to_string(),
            active_run_id: control.active_run_id,
            run_id: None,
        }));
    }
    let execution_config = freeze_execution_config(state, &control.task)?;
    let request = ClaimRequest {
        task_id: task_id.to_string(),
        trigger: ClaimTrigger::Manual {
            request_id: request_id.to_string(),
        },
        execution_config,
        session_id: Uuid::new_v4().to_string(),
        turn_id: crate::session_creation::next_session_turn_id(),
    };
    let outcome = claim_run(&state.paths, request, now)?;
    match &outcome {
        ClaimOutcome::Claimed(result) if result.needs_spawn => {
            spawn_claimed_run(state.clone(), executor, result.run.clone());
        }
        ClaimOutcome::Existing(result) if result.needs_spawn => {
            spawn_claimed_run(state.clone(), executor, result.run.clone());
        }
        _ => {}
    }
    Ok(outcome)
}

fn spawn_claimed_run(state: AppState, executor: Arc<dyn ScheduleExecutor>, run: ScheduleRun) {
    let run_id = run.run_id.clone();
    let claim_revision = run.claim_revision;
    match mark_run_spawned(&state.paths, &run_id, claim_revision) {
        Ok(true) => {}
        Ok(false) => {
            debug!(run = %run_id, "schedule run was already spawned or settled");
            return;
        }
        Err(err) => {
            warn!(run = %run_id, "failed to persist schedule run spawn: {}", err);
            return;
        }
    }
    info!(run = %run_id, task = %run.task_id, "schedule run spawned");
    tokio::spawn(async move {
        let settlement = match executor.execute(&state, &run).await {
            Ok(settlement) => settlement,
            Err(err) => RunSettlement {
                execution: RunExecutionState::Unknown {
                    reason: Some(format!("schedule executor failed: {err}")),
                },
                delivery: RunDeliveryState::Unknown {
                    reason: format!("schedule executor failed: {err}"),
                },
                output: None,
                output_path: None,
                output_digest: None,
                terminal_reason: Some(err.to_string()),
            },
        };
        match settle_run_if_current(&state.paths, &run_id, claim_revision, settlement) {
            Ok(outcome) => {
                info!(run = %run_id, outcome = ?outcome, "schedule run settled");
            }
            Err(err) => {
                warn!(run = %run_id, "schedule run settlement failed: {}", err);
            }
        }
    });
}

fn freeze_execution_config(
    state: &AppState,
    task: &beam_core::ScheduledTask,
) -> Result<FrozenExecutionConfig> {
    let deliver = task.deliver.clone();
    let bot_id = task
        .lark_app_id
        .clone()
        .unwrap_or_else(|| "local".to_string());
    let bot = state
        .bots
        .get(&bot_id)
        .or_else(|| state.bots.get("local"))
        .with_context(|| format!("bot {bot_id} not configured for schedule {}", task.id))?;
    let lark_app_id = if matches!(deliver, beam_core::ScheduleDeliver::Local) {
        "local".to_string()
    } else {
        bot.lark_app_id.clone()
    };
    Ok(FrozenExecutionConfig {
        lark_app_id,
        cli_id: bot.cli_id.clone(),
        cli_bin: bot.cli_bin.clone().unwrap_or_else(|| bot.cli_id.clone()),
        cli_args: bot.cli_args.clone(),
        model: bot.model.clone(),
        cgroup_slice: bot.cgroup_slice.clone(),
        backend: bot.backend,
        working_dir: task.working_dir.clone(),
        prompt: task.prompt.clone(),
        chat_id: task.chat_id.clone(),
        root_message_id: task.root_message_id.clone(),
        scope: task.scope.clone(),
        chat_type: task.chat_type.clone(),
        deliver,
    })
}

async fn execute_live_run(state: &AppState, run: &ScheduleRun) -> Result<RunSettlement> {
    let spec = frozen_session_spec(state, run);
    let created = crate::session_creation::create_session_internal_with_ids(
        state,
        spec,
        run.session_id.clone(),
        Some(run.turn_id.clone()),
    )
    .await;
    if let Err(err) = created {
        return Ok(RunSettlement {
            execution: RunExecutionState::Failed {
                reason: err.to_string(),
            },
            delivery: RunDeliveryState::NotRequired,
            output: None,
            output_path: None,
            output_digest: None,
            terminal_reason: Some(err.to_string()),
        });
    }
    let deadline = tokio::time::Instant::now() + SCHEDULE_RUN_TIMEOUT;
    let completion = crate::session_creation::await_turn_completion(
        state,
        &run.session_id,
        &run.turn_id,
        deadline,
        None,
    )
    .await;
    let completion = match completion {
        Ok(completion) => completion,
        Err(err) => {
            return Ok(RunSettlement {
                execution: RunExecutionState::Unknown {
                    reason: Some(err.to_string()),
                },
                delivery: RunDeliveryState::Unknown {
                    reason: err.to_string(),
                },
                output: None,
                output_path: None,
                output_digest: None,
                terminal_reason: Some(err.to_string()),
            });
        }
    };

    let mut delivery = completion.delivery.clone();
    let mut output_path = None;
    let mut output_digest = None;
    let execution = completion.execution.clone();
    match &execution {
        RunExecutionState::OutputReady { .. } if run.execution_config.is_local() => {
            match completion.output.as_deref() {
                Some(output) => {
                    match beam_core::save_local_output(&state.paths, &run.run_id, output) {
                        Ok((path, digest)) => {
                            delivery = RunDeliveryState::LocalSaved {
                                path: path.clone(),
                                digest: digest.clone(),
                            };
                            output_path = Some(path);
                            output_digest = Some(digest);
                        }
                        Err(err) => {
                            delivery = RunDeliveryState::Failed {
                                reason: err.to_string(),
                            };
                        }
                    }
                }
                None => {
                    delivery = RunDeliveryState::Failed {
                        reason: "local run reported output-ready without output".to_string(),
                    };
                }
            }
        }
        RunExecutionState::Failed { .. } | RunExecutionState::Cancelled => {
            delivery = RunDeliveryState::NotRequired;
        }
        _ => {}
    }
    let terminal_reason = match &execution {
        RunExecutionState::Failed { reason } => Some(reason.clone()),
        RunExecutionState::Unknown { reason } => reason.clone(),
        RunExecutionState::Timeout => Some("schedule run timed out".to_string()),
        _ => match &delivery {
            RunDeliveryState::Failed { reason } | RunDeliveryState::Unknown { reason } => {
                Some(reason.clone())
            }
            _ => None,
        },
    };
    Ok(RunSettlement {
        execution,
        delivery,
        output: completion.output,
        output_path,
        output_digest,
        terminal_reason,
    })
}

fn frozen_session_spec(state: &AppState, run: &ScheduleRun) -> SessionCreateSpec {
    let config = &run.execution_config;
    let scope = match config.scope.as_deref().unwrap_or("chat") {
        "thread" => SessionScope::Thread,
        _ => SessionScope::Chat,
    };
    let chat_type = config.chat_type.as_ref().map(|chat_type| match chat_type {
        beam_core::ScheduleChatType::Group => "group".to_string(),
        beam_core::ScheduleChatType::P2p => "p2p".to_string(),
        beam_core::ScheduleChatType::TopicGroup => "topicGroup".to_string(),
    });
    let title = format!("schedule:{}", run.task_id);
    let root_message_id = config
        .root_message_id
        .clone()
        .unwrap_or_else(|| config.chat_id.clone());
    let mut spec = if let Some(bot) = state.bots.get(&config.lark_app_id) {
        crate::session_creation::build_session_create_spec_from_bot(
            bot,
            title,
            config.chat_id.clone(),
            chat_type,
            root_message_id,
            None,
            scope,
            None,
            config.working_dir.clone(),
            config.prompt.clone(),
            config.lark_app_id.clone(),
            None,
            None,
            None,
        )
    } else {
        SessionCreateSpec {
            title,
            chat_id: config.chat_id.clone(),
            chat_type,
            root_message_id,
            quote_target_id: None,
            scope,
            thread_id: None,
            working_dir: config.working_dir.clone(),
            cli_id: config.cli_id.clone(),
            cli_bin: config.cli_bin.clone(),
            cgroup_slice: config.cgroup_slice.clone(),
            cli_args: config.cli_args.clone(),
            prompt: config.prompt.clone(),
            lark_app_id: config.lark_app_id.clone(),
            owner_open_id: None,
            locale: None,
            adopted_from: None,
            backend_override: None,
        }
    };
    // Freeze the claimed bot config instead of reading later changes.
    spec.cli_id = config.cli_id.clone();
    spec.cli_bin = config.cli_bin.clone();
    spec.cli_args = config.cli_args.clone();
    spec.cgroup_slice = config.cgroup_slice.clone();
    spec.backend_override = config.backend;
    spec
}

#[cfg(test)]
#[path = "schedule_runtime_tests.rs"]
mod tests;
