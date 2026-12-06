use super::*;
use crate::tests::test_helpers::{make_bot, make_state, maybe_remove_dir, temp_paths};
use beam_core::{
    CreateTaskInput, ParsedSchedule, ParsedScheduleKind, ScheduleDeliver, ScheduleRepeat,
    create_task, get_control, get_run, list_tasks,
};
use chrono::{DateTime, TimeZone, Utc};
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use tokio::sync::Semaphore;

struct FakeClock(Arc<AtomicI64>);

impl ScheduleClock for FakeClock {
    fn now(&self) -> DateTime<Utc> {
        Utc.timestamp_millis_opt(self.0.load(Ordering::SeqCst))
            .single()
            .expect("valid timestamp")
    }
}

struct BlockingExecutor {
    started: Arc<Semaphore>,
    release: Arc<Semaphore>,
    calls: AtomicUsize,
    settlement: RunSettlement,
}

impl BlockingExecutor {
    fn new(settlement: RunSettlement) -> Arc<Self> {
        Arc::new(Self {
            started: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
            calls: AtomicUsize::new(0),
            settlement,
        })
    }
}

#[async_trait]
impl ScheduleExecutor for BlockingExecutor {
    async fn execute(&self, _state: &AppState, _run: &ScheduleRun) -> Result<RunSettlement> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.add_permits(1);
        let _permit = self.release.acquire().await?;
        Ok(self.settlement.clone())
    }
}

fn local_output_settlement(output: &str) -> RunSettlement {
    RunSettlement {
        execution: RunExecutionState::OutputReady { output_ref: None },
        delivery: RunDeliveryState::LocalSaved {
            path: format!("/tmp/{output}.md"),
            digest: beam_core::schedule_run_store::digest_text(output),
        },
        output: Some(output.to_string()),
        output_path: Some(format!("/tmp/{output}.md")),
        output_digest: None,
        terminal_reason: None,
    }
}

fn due_task(id: &str) -> CreateTaskInput {
    CreateTaskInput {
        id: Some(id.to_string()),
        name: "every 10 min".to_string(),
        schedule: "every 10 min".to_string(),
        parsed: ParsedSchedule {
            kind: ParsedScheduleKind::Interval,
            run_at: None,
            minutes: Some(10),
            expr: None,
            display: "every 10 min".to_string(),
        },
        prompt: "do work".to_string(),
        working_dir: "/tmp".to_string(),
        chat_id: "local".to_string(),
        root_message_id: None,
        scope: Some("chat".to_string()),
        chat_type: None,
        lark_app_id: None,
        creator_chat_id: None,
        creator_root_message_id: None,
        creator_lark_app_id: None,
        next_run_at: Some("2026-01-01T00:00:00.000Z".to_string()),
        repeat: Some(ScheduleRepeat {
            times: Some(5),
            completed: 0,
        }),
        deliver: Some(ScheduleDeliver::Local),
        enabled: None,
    }
}

fn local_state(label: &str) -> (BeamPaths, AppState, Arc<AtomicI64>) {
    let paths = temp_paths(label);
    maybe_remove_dir(&paths.root().to_path_buf());
    let bots = HashMap::from([("local".to_string(), make_bot("local"))]);
    let state = make_state(paths.clone(), bots);
    let clock = Arc::new(AtomicI64::new(
        Utc.with_ymd_and_hms(2026, 1, 2, 0, 0, 0)
            .single()
            .unwrap()
            .timestamp_millis(),
    ));
    (paths, state, clock)
}

fn create_due(paths: &BeamPaths, id: &str) {
    create_task(paths, due_task(id)).expect("create task");
}

async fn wait_for<F: Fn() -> bool>(label: &str, check: F) {
    for _ in 0..300 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {label}");
}

#[tokio::test]
async fn two_scans_with_blocked_executor_claim_once() {
    let (paths, state, clock_ms) = local_state("runtime-once");
    create_due(&paths, "task-1");
    let executor = BlockingExecutor::new(local_output_settlement("one"));
    let clock = FakeClock(clock_ms.clone());

    let spawned = scan_once(&state, &clock, executor.clone())
        .await
        .expect("first scan");
    assert_eq!(spawned, 1);
    let _ = executor.started.acquire().await.expect("started");

    let second = scan_once(&state, &clock, executor.clone())
        .await
        .expect("second scan");
    assert_eq!(second, 0, "a blocked active run must not be claimed again");
    assert_eq!(executor.calls.load(Ordering::SeqCst), 1);

    let control = get_control(&paths, "task-1").unwrap().unwrap();
    let run_id = control.active_run_id.clone().expect("active run");
    executor.release.add_permits(1);
    wait_for("settlement", || {
        get_run(&paths, &run_id)
            .unwrap()
            .map(|run| matches!(run.settlement, beam_core::SettlementState::Settled))
            .unwrap_or(false)
    })
    .await;
    let task = list_tasks(&paths).unwrap().remove(0);
    assert_eq!(task.repeat.as_ref().unwrap().completed, 1);
    assert_eq!(task.last_status.as_deref(), Some("ok"));
    let _ = std::fs::remove_dir_all(paths.root());
}

#[tokio::test]
async fn restarted_cron_skips_missed_occurrences_and_stays_enabled() {
    let (paths, state, clock_ms) = local_state("runtime-cron-missed");
    let mut input = due_task("task-1");
    input.name = "cron task".to_string();
    input.schedule = "0 9 * * *".to_string();
    input.parsed = ParsedSchedule {
        kind: ParsedScheduleKind::Cron,
        run_at: None,
        minutes: None,
        expr: Some("0 9 * * *".to_string()),
        display: "0 9 * * * (UTC)".to_string(),
    };
    // Many daily occurrences are already missed when the daemon restarts.
    input.next_run_at = Some("2025-12-01T09:00:00.000Z".to_string());
    input.repeat = None;
    create_task(&paths, input).expect("create cron task");
    let executor = BlockingExecutor::new(local_output_settlement("cron"));
    let clock = FakeClock(clock_ms);

    assert_eq!(
        scan_once(&state, &clock, executor.clone())
            .await
            .expect("cron claim"),
        1,
        "only one catch-up run is claimed"
    );
    let _ = executor.started.acquire().await.expect("started");
    let run_id = get_control(&paths, "task-1")
        .unwrap()
        .unwrap()
        .active_run_id
        .expect("active run");
    executor.release.add_permits(1);
    wait_for("cron settlement", || {
        get_run(&paths, &run_id)
            .unwrap()
            .map(|run| matches!(run.settlement, beam_core::SettlementState::Settled))
            .unwrap_or(false)
    })
    .await;

    let task = list_tasks(&paths).unwrap().remove(0);
    assert!(task.enabled, "cron must not self-disable");
    let next = DateTime::parse_from_rfc3339(task.next_run_at.as_deref().expect("next occurrence"))
        .unwrap()
        .with_timezone(&Utc);
    assert!(next > clock.now(), "next occurrence must be in the future");
    assert_eq!(
        scan_once(&state, &clock, executor.clone())
            .await
            .expect("scan after settlement"),
        0,
        "missed occurrences are not replayed"
    );
    let _ = std::fs::remove_dir_all(paths.root());
}

#[tokio::test]
async fn pause_completion_resume_then_next_occurrence() {
    let (paths, state, clock_ms) = local_state("runtime-pause");
    create_due(&paths, "task-1");
    let executor = BlockingExecutor::new(local_output_settlement("paused"));
    let clock = FakeClock(clock_ms.clone());

    assert_eq!(
        scan_once(&state, &clock, executor.clone())
            .await
            .expect("claim"),
        1
    );
    let _ = executor.started.acquire().await.expect("started");
    let first_run_id = get_control(&paths, "task-1")
        .unwrap()
        .unwrap()
        .active_run_id
        .expect("active run");

    beam_core::update_task(
        &paths,
        "task-1",
        beam_core::ScheduleTaskUpdate {
            enabled: Some(false),
            ..Default::default()
        },
    )
    .expect("pause");
    beam_core::update_task(
        &paths,
        "task-1",
        beam_core::ScheduleTaskUpdate {
            enabled: Some(true),
            ..Default::default()
        },
    )
    .expect("resume before completion");

    // Resume before completion stays blocked by the active run.
    assert_eq!(
        scan_once(&state, &clock, executor.clone())
            .await
            .expect("scan while active"),
        0
    );
    assert_eq!(executor.calls.load(Ordering::SeqCst), 1);

    executor.release.add_permits(1);
    wait_for("paused settlement", || {
        get_run(&paths, &first_run_id)
            .unwrap()
            .map(|run| matches!(run.settlement, beam_core::SettlementState::Settled))
            .unwrap_or(false)
    })
    .await;
    let after_pause = list_tasks(&paths).unwrap().remove(0);
    assert_eq!(after_pause.repeat.as_ref().unwrap().completed, 0);
    assert!(after_pause.enabled);

    // The settled occurrence is advanced, not replayed.
    assert_eq!(
        scan_once(&state, &clock, executor.clone())
            .await
            .expect("advance"),
        0
    );
    let after_advance = list_tasks(&paths).unwrap().remove(0);
    let next = after_advance.next_run_at.expect("next run");
    let next = DateTime::parse_from_rfc3339(&next)
        .unwrap()
        .with_timezone(&Utc);
    assert!(next > clock.now());
    clock_ms.store(
        (next + chrono::Duration::seconds(1)).timestamp_millis(),
        Ordering::SeqCst,
    );

    assert_eq!(
        scan_once(&state, &clock, executor.clone())
            .await
            .expect("next occurrence"),
        1
    );
    let _ = executor.started.acquire().await.expect("second started");
    let second_run_id = get_control(&paths, "task-1")
        .unwrap()
        .unwrap()
        .active_run_id
        .expect("second active run");
    assert_ne!(first_run_id, second_run_id);
    executor.release.add_permits(1);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[tokio::test]
async fn terminal_failure_counts_once_and_never_writes_ok_on_spawn() {
    let (paths, state, clock_ms) = local_state("runtime-failure");
    create_due(&paths, "task-1");
    let executor = BlockingExecutor::new(RunSettlement {
        execution: RunExecutionState::Failed {
            reason: "model failed".to_string(),
        },
        delivery: RunDeliveryState::NotRequired,
        output: None,
        output_path: None,
        output_digest: None,
        terminal_reason: Some("model failed".to_string()),
    });
    let clock = FakeClock(clock_ms);
    assert_eq!(
        scan_once(&state, &clock, executor.clone())
            .await
            .expect("claim"),
        1
    );
    let _ = executor.started.acquire().await.expect("started");
    let run_id = get_control(&paths, "task-1")
        .unwrap()
        .unwrap()
        .active_run_id
        .expect("active run");
    let task = list_tasks(&paths).unwrap().remove(0);
    assert_ne!(task.last_status.as_deref(), Some("ok"));
    executor.release.add_permits(1);
    wait_for("failure settlement", || {
        get_run(&paths, &run_id)
            .unwrap()
            .map(|run| matches!(run.settlement, beam_core::SettlementState::Settled))
            .unwrap_or(false)
    })
    .await;
    let task = list_tasks(&paths).unwrap().remove(0);
    assert_eq!(task.repeat.as_ref().unwrap().completed, 1);
    assert_eq!(task.last_status.as_deref(), Some("error"));
    let _ = std::fs::remove_dir_all(paths.root());
}

#[tokio::test]
async fn output_ready_with_failed_delivery_keeps_output_and_does_not_rerun() {
    let (paths, state, clock_ms) = local_state("runtime-delivery-failed");
    create_due(&paths, "task-1");
    let executor = BlockingExecutor::new(RunSettlement {
        execution: RunExecutionState::OutputReady { output_ref: None },
        delivery: RunDeliveryState::Failed {
            reason: "origin send rejected".to_string(),
        },
        output: Some("model output kept".to_string()),
        output_path: None,
        output_digest: None,
        terminal_reason: Some("origin send rejected".to_string()),
    });
    let clock = FakeClock(clock_ms);
    assert_eq!(
        scan_once(&state, &clock, executor.clone())
            .await
            .expect("claim"),
        1
    );
    let _ = executor.started.acquire().await.expect("started");
    let run_id = get_control(&paths, "task-1")
        .unwrap()
        .unwrap()
        .active_run_id
        .expect("active run");
    executor.release.add_permits(1);
    wait_for("delivery failed settlement", || {
        get_run(&paths, &run_id)
            .unwrap()
            .map(|run| matches!(run.settlement, beam_core::SettlementState::Settled))
            .unwrap_or(false)
    })
    .await;
    let run = get_run(&paths, &run_id).unwrap().unwrap();
    assert_eq!(run.output.as_deref(), Some("model output kept"));
    assert!(matches!(
        run.execution,
        RunExecutionState::OutputReady { .. }
    ));
    assert!(matches!(run.delivery, RunDeliveryState::Failed { .. }));
    assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[tokio::test]
async fn unknown_delivery_stays_reviewable_and_blocks_automatic_rerun() {
    let (paths, state, clock_ms) = local_state("runtime-unknown");
    create_due(&paths, "task-1");
    let executor = BlockingExecutor::new(RunSettlement {
        execution: RunExecutionState::OutputReady { output_ref: None },
        delivery: RunDeliveryState::Unknown {
            reason: "provider outcome unknown".to_string(),
        },
        output: Some("kept".to_string()),
        output_path: None,
        output_digest: None,
        terminal_reason: Some("provider outcome unknown".to_string()),
    });
    let clock = FakeClock(clock_ms);
    assert_eq!(
        scan_once(&state, &clock, executor.clone())
            .await
            .expect("claim"),
        1
    );
    let _ = executor.started.acquire().await.expect("started");
    let run_id = get_control(&paths, "task-1")
        .unwrap()
        .unwrap()
        .active_run_id
        .expect("active run");
    executor.release.add_permits(1);
    wait_for("unknown settlement", || {
        get_run(&paths, &run_id)
            .unwrap()
            .map(|run| matches!(run.settlement, beam_core::SettlementState::Retained { .. }))
            .unwrap_or(false)
    })
    .await;
    assert_eq!(
        scan_once(&state, &clock, executor.clone())
            .await
            .expect("scan after unknown"),
        0
    );
    let run = get_run(&paths, &run_id).unwrap().unwrap();
    assert_eq!(run.output.as_deref(), Some("kept"));
    assert!(matches!(
        run.settlement,
        beam_core::SettlementState::Retained { .. }
    ));
    assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn local_run_spec_has_no_human_owner_and_no_origin_route() {
    let (paths, state, _clock) = local_state("runtime-local-spec");
    create_due(&paths, "task-1");
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    let config = freeze_execution_config(&state, &control.task).expect("frozen config");
    let run = ScheduleRun {
        schema_version: 1,
        run_id: "run-local".to_string(),
        task_id: "task-1".to_string(),
        scheduled_for: Utc::now(),
        task_incarnation: control.incarnation.clone(),
        task_revision: control.revision,
        claim_revision: 1,
        execution_config: config,
        session_id: "session-local".to_string(),
        turn_id: "turn-local".to_string(),
        trigger: beam_core::RunTrigger::Automatic,
        execution: RunExecutionState::Prepared,
        delivery: RunDeliveryState::Pending,
        settlement: beam_core::SettlementState::Prepared,
        output: None,
        output_path: None,
        output_digest: None,
        terminal_reason: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let spec = frozen_session_spec(&state, &run);
    assert_eq!(spec.lark_app_id, "local");
    assert!(spec.owner_open_id.is_none());
    assert_eq!(spec.chat_id, "local");
    assert_eq!(spec.cli_id, "codex");

    let (path, digest) = beam_core::save_local_output(&paths, "run-local", "local output")
        .expect("save local output");
    assert!(std::path::Path::new(&path).exists());
    assert_eq!(
        digest,
        beam_core::schedule_run_store::digest_text("local output")
    );
    let _ = std::fs::remove_dir_all(paths.root());
}

#[cfg(unix)]
#[tokio::test]
async fn live_local_run_delivers_output_without_owner_or_origin_send() {
    use std::os::unix::fs::PermissionsExt;

    let (paths, mut state, clock_ms) = local_state("runtime-live-local");
    std::fs::create_dir_all(paths.root()).unwrap();
    let script = paths.root().join("fake-worker.sh");
    std::fs::write(
        &script,
        r#"#!/bin/sh
init=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--init-path" ]; then init="$2"; shift 2; else shift; fi
done
turn=$(sed -n 's/.*"prompt_turn_id": "\([^"]*\)".*/\1/p' "$init" | head -1)
gen=$(sed -n 's/.*"worker_generation": \([0-9]*\).*/\1/p' "$init" | head -1)
printf '{"generation":%s,"payload":{"type":"final_output","content":"local schedule output","turn_id":"%s"}}\n' "${gen:-0}" "$turn"
"#,
    )
    .unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    state.options.worker_exe = script;
    create_due(&paths, "task-1");

    let clock = FakeClock(clock_ms);
    let executor: Arc<dyn ScheduleExecutor> = Arc::new(LiveScheduleExecutor);
    assert_eq!(scan_once(&state, &clock, executor).await.expect("scan"), 1);
    wait_for("live local settlement", || {
        list_tasks(&paths)
            .unwrap()
            .first()
            .map(|task| {
                task.last_settlement.as_ref().is_some_and(|settlement| {
                    matches!(settlement, beam_core::SettlementState::Settled)
                })
            })
            .unwrap_or(false)
    })
    .await;
    let task = list_tasks(&paths).unwrap().remove(0);
    let run_id = task.last_run_id.expect("last run id");
    let run = get_run(&paths, &run_id).unwrap().unwrap();
    assert!(matches!(
        run.execution,
        RunExecutionState::OutputReady { .. }
    ));
    assert!(matches!(run.delivery, RunDeliveryState::LocalSaved { .. }));
    assert_eq!(run.output.as_deref(), Some("local schedule output"));
    assert!(std::path::Path::new(run.output_path.as_deref().unwrap()).exists());
    let session = state
        .sessions
        .lock()
        .await
        .get(&run.session_id)
        .cloned()
        .expect("session");
    assert_eq!(session.lark_app_id, "local");
    assert!(session.owner_open_id.is_none());
    let _ = std::fs::remove_dir_all(paths.root());
}
