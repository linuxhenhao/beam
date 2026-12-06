//! Terminal settlement for claimed schedule runs.
//!
//! Split from `schedule_run_store.rs` so the claim path and the settlement CAS
//! stay reviewable.

use super::*;

pub fn settle_run_if_current(
    paths: &BeamPaths,
    run_id: &str,
    claim_revision: u64,
    result: RunSettlement,
) -> Result<SettlementOutcome, ScheduleStoreError> {
    settle_run_if_current_at(paths, run_id, claim_revision, result, Utc::now())
}

/// Settlement with an explicit terminal timestamp. The public entrypoint uses
/// the wall clock; tests inject a timestamp to verify Cron advancement.
pub(crate) fn settle_run_if_current_at(
    paths: &BeamPaths,
    run_id: &str,
    claim_revision: u64,
    result: RunSettlement,
    now: DateTime<Utc>,
) -> Result<SettlementOutcome, ScheduleStoreError> {
    let _guard = lock_schedule_store();
    let Some(mut run) = get_run(paths, run_id)? else {
        return Ok(SettlementOutcome::MissingRun);
    };
    if run.claim_revision != claim_revision {
        return Ok(SettlementOutcome::OldClaim);
    }
    if run.settlement.is_terminal() {
        return Ok(SettlementOutcome::Duplicate);
    }

    run.execution = result.execution;
    run.delivery = result.delivery;
    run.output = result.output;
    run.output_path = result.output_path;
    run.output_digest = result.output_digest;
    run.terminal_reason = result.terminal_reason;
    run.updated_at = now;

    let retained_reason = if !run.execution.is_terminal() {
        Some("execution did not reach a terminal state".to_string())
    } else if run.execution.is_unknown() {
        Some("execution unknown".to_string())
    } else if run.delivery.is_unknown() {
        Some("delivery unknown".to_string())
    } else if !run.delivery.is_settleable() {
        Some("delivery still pending".to_string())
    } else {
        None
    };
    if let Some(reason) = retained_reason {
        run.settlement = SettlementState::Retained {
            reason: reason.clone(),
        };
        save_run_locked(paths, &run)?;
        if let Some(mut control) = load_control_locked(paths, &run.task_id)?
            && control.incarnation == run.task_incarnation
            && control.active_run_id.as_deref() == Some(run_id)
            && control.active_claim_revision == Some(claim_revision)
        {
            apply_display_projection(&mut control.task, &run, &run.settlement.clone());
            control.updated_at = now_rfc3339();
            save_control_locked(paths, &control)?;
            let mut tasks = load_tasks_locked(paths)?;
            tasks.insert(control.task_id.clone(), control.task.clone());
            if save_map_locked(paths, &tasks).is_err() {
                return Ok(SettlementOutcome::Retained { run });
            }
        }
        return Ok(SettlementOutcome::Retained { run });
    }

    // Record the terminal result first, but keep the run resumable so a
    // control write failure can be retried without double counting.
    run.settlement = SettlementState::Settling;
    save_run_locked(paths, &run)?;

    let Some(mut control) = load_control_locked(paths, &run.task_id)? else {
        run.settlement = SettlementState::Settled;
        save_run_locked(paths, &run)?;
        return Ok(SettlementOutcome::Settled {
            run,
            projection_error: Some("control record missing".to_string()),
        });
    };
    if control.incarnation != run.task_incarnation {
        run.settlement = SettlementState::Settled;
        save_run_locked(paths, &run)?;
        return Ok(SettlementOutcome::OldIncarnation { run });
    }

    let already_settled = control.settled_run_ids.iter().any(|id| id == run_id);
    if !already_settled
        && control
            .active_run_id
            .as_deref()
            .is_some_and(|active| active != run_id)
    {
        // Another run replaced this claim within the same incarnation. Save
        // this run's history but leave the new active run's control untouched.
        run.settlement = SettlementState::Settled;
        save_run_locked(paths, &run)?;
        return Ok(SettlementOutcome::Superseded { run });
    }
    if !already_settled {
        // Ownership release only needs the incarnation + active run + claim.
        let was_active = control.active_run_id.as_deref() == Some(run_id)
            && control.active_claim_revision == Some(claim_revision);
        if was_active {
            control.active_run_id = None;
            control.active_claim_revision = None;
            control.task.active_run_id = None;
        }
        // Business projection additionally requires the claimed task revision.
        if !control.deleted && control.revision == run.task_revision && was_active {
            apply_business_projection(&mut control.task, &run);
            let repeat_exhausted = control.task.repeat.as_ref().is_some_and(|repeat| {
                matches!(repeat.times, Some(times) if times > 0 && repeat.completed >= times)
            });
            if repeat_exhausted {
                // Remove the task only after the terminal run history was
                // persisted above; the control remains as a tombstone.
                control.task.enabled = false;
                control.deleted = true;
            }
        }
        control.settled_run_ids.push(run_id.to_string());
        if control.settled_run_ids.len() > 256 {
            let drain = control.settled_run_ids.len() - 256;
            control.settled_run_ids.drain(0..drain);
        }
    }
    apply_display_projection(&mut control.task, &run, &SettlementState::Settled);
    control.updated_at = now_rfc3339();

    // Run stays in Settling on error; a retry takes the same path.
    save_control_locked(paths, &control)?;

    run.settlement = SettlementState::Settled;
    run.updated_at = now;
    save_run_locked(paths, &run)?;

    let mut projection_error = None;
    let mut tasks = load_tasks_locked(paths)?;
    if control.deleted {
        tasks.remove(&control.task_id);
    } else {
        tasks.insert(control.task_id.clone(), control.task.clone());
    }
    if let Err(err) = save_map_locked(paths, &tasks) {
        projection_error = Some(err.to_string());
    }
    Ok(SettlementOutcome::Settled {
        run,
        projection_error,
    })
}

fn apply_business_projection(task: &mut ScheduledTask, run: &ScheduleRun) {
    if let Some(repeat) = task.repeat.as_mut() {
        repeat.completed = repeat.completed.saturating_add(1);
        if matches!(repeat.times, Some(times) if times > 0 && repeat.completed >= times) {
            task.enabled = false;
        }
    }
    task.last_run_at = Some(run.updated_at.to_rfc3339_opts(SecondsFormat::Millis, true));
    match task.parsed.kind {
        ParsedScheduleKind::Once => {
            task.enabled = false;
            task.next_run_at = None;
        }
        ParsedScheduleKind::Interval => {
            if let Some(minutes) = task.parsed.minutes {
                task.next_run_at = Some(
                    (run.updated_at + chrono::Duration::minutes(minutes as i64))
                        .to_rfc3339_opts(SecondsFormat::Millis, true),
                );
            }
        }
        ParsedScheduleKind::Cron => match task.parsed.expr.as_deref() {
            Some(expr) => {
                match crate::schedule_cron::next_utc_occurrence_rfc3339(expr, run.updated_at) {
                    Ok(next) => task.next_run_at = Some(next),
                    Err(err) => task.last_error = Some(err),
                }
            }
            None => {
                task.last_error = Some("cron schedule is missing parsed.expr".to_string());
            }
        },
    }
}

fn apply_display_projection(
    task: &mut ScheduledTask,
    run: &ScheduleRun,
    settlement: &SettlementState,
) {
    task.last_run_id = Some(run.run_id.clone());
    task.last_execution = Some(run.execution.clone());
    task.last_delivery = Some(run.delivery.clone());
    task.last_settlement = Some(settlement.clone());
    task.last_status = Some(display_status(run));
    task.last_error = execution_error(&run.execution);
    task.last_delivery_error = delivery_error(&run.delivery);
    if matches!(settlement, SettlementState::Settled) {
        task.active_run_id = None;
    }
}

fn display_status(run: &ScheduleRun) -> String {
    match (&run.execution, &run.delivery) {
        (RunExecutionState::Failed { .. }, _) => "error".to_string(),
        (RunExecutionState::Cancelled, _) => "cancelled".to_string(),
        (RunExecutionState::Timeout, _) => "timeout".to_string(),
        (RunExecutionState::Unknown { .. }, _) => "unknown".to_string(),
        (_, RunDeliveryState::Delivered | RunDeliveryState::LocalSaved { .. })
        | (_, RunDeliveryState::NotRequired) => "ok".to_string(),
        (_, RunDeliveryState::Partial { .. }) => "partial".to_string(),
        (_, RunDeliveryState::Failed { .. }) => "delivery_error".to_string(),
        (_, RunDeliveryState::Unknown { .. }) => "delivery_unknown".to_string(),
        _ => "running".to_string(),
    }
}

fn execution_error(execution: &RunExecutionState) -> Option<String> {
    match execution {
        RunExecutionState::Failed { reason } => Some(reason.clone()),
        RunExecutionState::Unknown { reason } => reason.clone(),
        _ => None,
    }
}

fn delivery_error(delivery: &RunDeliveryState) -> Option<String> {
    match delivery {
        RunDeliveryState::Failed { reason } | RunDeliveryState::Unknown { reason } => {
            Some(reason.clone())
        }
        RunDeliveryState::Partial { reason } => reason.clone(),
        _ => None,
    }
}

/// Persist a Local run's output at a stable per-run path with a content digest.
pub fn save_local_output(
    paths: &BeamPaths,
    run_id: &str,
    content: &str,
) -> Result<(String, String), ScheduleStoreError> {
    let path = paths.schedule_run_output_path(run_id);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&path, content)?;
    Ok((path.display().to_string(), digest_text(content)))
}
