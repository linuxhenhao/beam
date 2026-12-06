use super::*;
use crate::schedule_store::{
    CreateTaskInput, ParsedSchedule, ParsedScheduleKind, ScheduleRepeat, create_task, get_task,
    list_tasks, remove_task,
};
use std::sync::{Mutex, MutexGuard, OnceLock};

fn serial() -> MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let guard = LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    crate::schedule_run_store::test_failpoints::reset();
    guard
}

fn temp_paths(label: &str) -> BeamPaths {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    BeamPaths::from_root(std::env::temp_dir().join(format!(
        "beam-schedule-run-{label}-{nanos}-{}",
        std::process::id()
    )))
}

fn interval_input(id: &str) -> CreateTaskInput {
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
        repeat: None,
        deliver: Some(ScheduleDeliver::Local),
        enabled: None,
    }
}

fn once_input(id: &str) -> CreateTaskInput {
    CreateTaskInput {
        id: Some(id.to_string()),
        name: "run once".to_string(),
        schedule: "once".to_string(),
        parsed: ParsedSchedule {
            kind: ParsedScheduleKind::Once,
            run_at: None,
            minutes: None,
            expr: None,
            display: "once".to_string(),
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
        repeat: None,
        deliver: Some(ScheduleDeliver::Local),
        enabled: None,
    }
}

fn config() -> FrozenExecutionConfig {
    FrozenExecutionConfig {
        lark_app_id: "local".to_string(),
        cli_id: "codex".to_string(),
        cli_bin: "codex".to_string(),
        cli_args: Vec::new(),
        model: None,
        cgroup_slice: None,
        backend: None,
        working_dir: "/tmp".to_string(),
        prompt: "do work".to_string(),
        chat_id: "local".to_string(),
        root_message_id: None,
        scope: Some("chat".to_string()),
        chat_type: None,
        deliver: ScheduleDeliver::Local,
    }
}

fn automatic_request(task_id: &str) -> ClaimRequest {
    ClaimRequest {
        task_id: task_id.to_string(),
        trigger: ClaimTrigger::Automatic,
        execution_config: config(),
        session_id: "session-1".to_string(),
        turn_id: "turn-1".to_string(),
    }
}

fn settled(output: &str) -> RunSettlement {
    RunSettlement {
        execution: RunExecutionState::OutputReady { output_ref: None },
        delivery: RunDeliveryState::LocalSaved {
            path: "/tmp/out.md".to_string(),
            digest: digest_text(output),
        },
        output: Some(output.to_string()),
        output_path: Some("/tmp/out.md".to_string()),
        output_digest: Some(digest_text(output)),
        terminal_reason: None,
    }
}

fn claim(paths: &BeamPaths, request: ClaimRequest, now: DateTime<Utc>) -> ClaimResult {
    match claim_run(paths, request, now).expect("claim") {
        ClaimOutcome::Claimed(result) => result,
        other => panic!("expected claim, got {other:?}"),
    }
}

#[test]
fn claim_persists_run_control_and_map_before_spawn() {
    let _guard = serial();
    let paths = temp_paths("claim");
    create_task(&paths, interval_input("task-1")).expect("create");
    let now = Utc::now();
    let result = claim(&paths, automatic_request("task-1"), now);
    assert!(result.needs_spawn);
    assert!(mark_run_spawned(&paths, &result.run.run_id, result.run.claim_revision).unwrap());
    assert!(paths.schedule_run_json(&result.run.run_id).exists());
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    assert_eq!(
        control.active_run_id.as_deref(),
        Some(result.run.run_id.as_str())
    );
    assert_eq!(control.active_claim_revision, Some(1));
    let task = get_task(&paths, "task-1").unwrap().unwrap();
    assert_eq!(
        task.active_run_id.as_deref(),
        Some(result.run.run_id.as_str())
    );
    assert_ne!(task.last_status.as_deref(), Some("ok"));

    // A second scan cannot claim while the first run owns the task.
    let existing = claim_run(&paths, automatic_request("task-1"), now).unwrap();
    assert!(matches!(existing, ClaimOutcome::Existing(ref result) if !result.needs_spawn));
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn task_without_control_is_not_auto_imported() {
    let _guard = serial();
    let paths = temp_paths("no-control");
    create_task(&paths, interval_input("task-1")).expect("create");
    std::fs::remove_file(paths.schedule_control_json("task-1")).expect("remove control");

    reconcile_control_and_map(&paths).expect("reconcile");
    assert!(get_control(&paths, "task-1").unwrap().is_none());

    let blocked = claim_run(&paths, automatic_request("task-1"), Utc::now()).unwrap();
    assert!(
        matches!(blocked, ClaimOutcome::Blocked(ref blocked) if blocked.reason == "missing_task")
    );
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn settlement_counts_repeat_once_and_duplicate_is_noop() {
    let _guard = serial();
    let paths = temp_paths("settle");
    let mut input = interval_input("task-1");
    input.repeat = Some(ScheduleRepeat {
        times: Some(5),
        completed: 0,
    });
    create_task(&paths, input).expect("create");
    let result = claim(&paths, automatic_request("task-1"), Utc::now());
    let outcome = settle_run_if_current(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        settled("hello"),
    )
    .unwrap();
    assert!(matches!(outcome, SettlementOutcome::Settled { .. }));
    let task = get_task(&paths, "task-1").unwrap().unwrap();
    assert_eq!(task.repeat.as_ref().unwrap().completed, 1);
    assert_eq!(task.last_status.as_deref(), Some("ok"));
    assert!(task.active_run_id.is_none());
    assert!(task.next_run_at.is_some());

    let duplicate = settle_run_if_current(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        settled("hello"),
    )
    .unwrap();
    assert!(matches!(duplicate, SettlementOutcome::Duplicate));
    let task = get_task(&paths, "task-1").unwrap().unwrap();
    assert_eq!(task.repeat.as_ref().unwrap().completed, 1);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn once_settlement_disables_and_clears_next_run() {
    let _guard = serial();
    let paths = temp_paths("once-settle");
    create_task(&paths, once_input("task-1")).expect("create");
    let result = claim(&paths, automatic_request("task-1"), Utc::now());
    let outcome = settle_run_if_current(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        settled("once done"),
    )
    .unwrap();
    assert!(matches!(outcome, SettlementOutcome::Settled { .. }));
    let task = get_task(&paths, "task-1").unwrap().unwrap();
    assert!(!task.enabled);
    assert!(task.next_run_at.is_none());
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn pause_revision_preserves_timing_but_still_releases_ownership() {
    let _guard = serial();
    let paths = temp_paths("pause");
    let mut input = interval_input("task-1");
    input.repeat = Some(ScheduleRepeat {
        times: Some(5),
        completed: 0,
    });
    create_task(&paths, input).expect("create");
    let result = claim(&paths, automatic_request("task-1"), Utc::now());
    let before = get_task(&paths, "task-1").unwrap().unwrap();
    crate::schedule_store::update_task(
        &paths,
        "task-1",
        crate::schedule_store::ScheduleTaskUpdate {
            enabled: Some(false),
            ..Default::default()
        },
    )
    .expect("pause");
    let paused = get_task(&paths, "task-1").unwrap().unwrap();
    assert_eq!(paused.repeat.as_ref().unwrap().completed, 0);
    assert_eq!(paused.next_run_at, before.next_run_at);

    let outcome = settle_run_if_current(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        settled("paused run"),
    )
    .unwrap();
    assert!(matches!(outcome, SettlementOutcome::Settled { .. }));
    let after = get_task(&paths, "task-1").unwrap().unwrap();
    assert!(!after.enabled);
    assert_eq!(after.repeat.as_ref().unwrap().completed, 0);
    assert_eq!(after.next_run_at, paused.next_run_at);
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    assert!(control.active_run_id.is_none());
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn unknown_delivery_retains_ownership_and_blocks_next_claim() {
    let _guard = serial();
    let paths = temp_paths("unknown");
    create_task(&paths, interval_input("task-1")).expect("create");
    let result = claim(&paths, automatic_request("task-1"), Utc::now());
    let outcome = settle_run_if_current(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        RunSettlement {
            execution: RunExecutionState::OutputReady { output_ref: None },
            delivery: RunDeliveryState::Unknown {
                reason: "send outcome unknown".to_string(),
            },
            output: Some("kept output".to_string()),
            output_path: None,
            output_digest: None,
            terminal_reason: Some("send outcome unknown".to_string()),
        },
    )
    .unwrap();
    assert!(matches!(outcome, SettlementOutcome::Retained { .. }));
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    assert_eq!(
        control.active_run_id.as_deref(),
        Some(result.run.run_id.as_str())
    );
    let blocked = claim_run(&paths, automatic_request("task-1"), Utc::now()).unwrap();
    assert!(
        matches!(blocked, ClaimOutcome::Blocked(ref blocked) if blocked.reason == "already_settled")
    );
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn delete_and_recreate_uses_new_incarnation_and_old_run_only_saves_history() {
    let _guard = serial();
    let paths = temp_paths("incarnation");
    create_task(&paths, interval_input("task-1")).expect("create");
    let old_control = get_control(&paths, "task-1").unwrap().unwrap();
    let result = claim(&paths, automatic_request("task-1"), Utc::now());
    remove_task(&paths, "task-1").expect("delete");
    create_task(&paths, interval_input("task-1")).expect("recreate");
    let new_control = get_control(&paths, "task-1").unwrap().unwrap();
    assert_ne!(old_control.incarnation, new_control.incarnation);

    let outcome = settle_run_if_current(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        settled("old task output"),
    )
    .unwrap();
    assert!(matches!(outcome, SettlementOutcome::OldIncarnation { .. }));
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    assert!(control.active_run_id.is_none());
    assert!(
        list_tasks(&paths)
            .unwrap()
            .iter()
            .any(|task| task.id == "task-1")
    );
    let old_run = get_run(&paths, &result.run.run_id).unwrap().unwrap();
    assert!(matches!(old_run.settlement, SettlementState::Settled));
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn control_write_failure_leaves_orphan_run_without_claim() {
    let _guard = serial();
    let paths = temp_paths("control-fail");
    create_task(&paths, interval_input("task-1")).expect("create");
    crate::schedule_run_store::test_failpoints::FAIL_CONTROL_WRITE
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let err = claim_run(&paths, automatic_request("task-1"), Utc::now()).expect_err("claim fails");
    assert!(err.to_string().contains("injected control write"), "{err}");
    crate::schedule_run_store::test_failpoints::FAIL_CONTROL_WRITE
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    assert!(control.active_run_id.is_none());
    let run_id = automatic_run_id(
        "task-1",
        &control.incarnation,
        DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc),
    );
    assert!(get_run(&paths, &run_id).unwrap().is_some());
    assert!(!mark_run_spawned(&paths, &run_id, 1).unwrap());
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn map_write_failure_still_commits_claim_once() {
    let _guard = serial();
    let paths = temp_paths("map-fail");
    create_task(&paths, interval_input("task-1")).expect("create");
    crate::schedule_run_store::test_failpoints::FAIL_MAP_WRITE
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let result = claim(&paths, automatic_request("task-1"), Utc::now());
    assert!(result.projection_error.is_some());
    assert!(mark_run_spawned(&paths, &result.run.run_id, result.run.claim_revision).unwrap());
    crate::schedule_run_store::test_failpoints::FAIL_MAP_WRITE
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    assert_eq!(
        control.active_run_id.as_deref(),
        Some(result.run.run_id.as_str())
    );
    let existing = claim_run(&paths, automatic_request("task-1"), Utc::now()).unwrap();
    assert!(matches!(existing, ClaimOutcome::Existing(ref result) if !result.needs_spawn));
    reconcile_control_and_map(&paths).unwrap();
    let task = get_task(&paths, "task-1").unwrap().unwrap();
    assert_eq!(
        task.active_run_id.as_deref(),
        Some(result.run.run_id.as_str())
    );
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn manual_identity_is_stable_across_requests() {
    let _guard = serial();
    let paths = temp_paths("manual");
    create_task(&paths, interval_input("task-1")).expect("create");
    let request = |request_id: &str| ClaimRequest {
        task_id: "task-1".to_string(),
        trigger: ClaimTrigger::Manual {
            request_id: request_id.to_string(),
        },
        execution_config: config(),
        session_id: "session-manual".to_string(),
        turn_id: "turn-manual".to_string(),
    };
    let first = claim(&paths, request("req-1"), Utc::now());
    let existing = match claim_run(&paths, request("req-1"), Utc::now()).unwrap() {
        ClaimOutcome::Existing(result) => result,
        other => panic!("expected existing, got {other:?}"),
    };
    assert_eq!(first.run.run_id, existing.run.run_id);
    assert_ne!(
        first.run.run_id,
        manual_run_id("task-1", "other-incarnation", "req-1")
    );
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn control_write_failure_during_settlement_retries_without_double_counting() {
    let _guard = serial();
    let paths = temp_paths("settle-control-fail");
    let mut input = interval_input("task-1");
    input.repeat = Some(ScheduleRepeat {
        times: Some(5),
        completed: 0,
    });
    create_task(&paths, input).expect("create");
    let result = claim(&paths, automatic_request("task-1"), Utc::now());
    assert!(mark_run_spawned(&paths, &result.run.run_id, result.run.claim_revision).unwrap());
    crate::schedule_run_store::test_failpoints::FAIL_CONTROL_WRITE
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let err = settle_run_if_current(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        settled("hello"),
    )
    .expect_err("control write fails");
    assert!(err.to_string().contains("injected control write"), "{err}");
    crate::schedule_run_store::test_failpoints::FAIL_CONTROL_WRITE
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let run = get_run(&paths, &result.run.run_id).unwrap().unwrap();
    assert!(matches!(run.settlement, SettlementState::Settling));

    let retry = settle_run_if_current(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        settled("hello"),
    )
    .expect("retry settlement");
    assert!(matches!(retry, SettlementOutcome::Settled { .. }));
    let task = get_task(&paths, "task-1").unwrap().unwrap();
    assert_eq!(task.repeat.as_ref().unwrap().completed, 1);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn stale_claim_revision_cannot_settle_or_release_ownership() {
    let _guard = serial();
    let paths = temp_paths("stale-claim");
    let mut input = interval_input("task-1");
    input.repeat = Some(ScheduleRepeat {
        times: Some(5),
        completed: 0,
    });
    create_task(&paths, input).expect("create");
    let result = claim(&paths, automatic_request("task-1"), Utc::now());
    assert!(mark_run_spawned(&paths, &result.run.run_id, result.run.claim_revision).unwrap());
    let outcome = settle_run_if_current(
        &paths,
        &result.run.run_id,
        result.run.claim_revision + 1,
        settled("stale"),
    )
    .unwrap();
    assert!(matches!(outcome, SettlementOutcome::OldClaim));
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    assert_eq!(
        control.active_run_id.as_deref(),
        Some(result.run.run_id.as_str())
    );
    let task = get_task(&paths, "task-1").unwrap().unwrap();
    assert_eq!(task.repeat.as_ref().unwrap().completed, 0);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn replaced_active_run_is_not_mutated_by_the_old_settlement() {
    let _guard = serial();
    let paths = temp_paths("superseded");
    let mut input = interval_input("task-1");
    input.repeat = Some(ScheduleRepeat {
        times: Some(5),
        completed: 0,
    });
    create_task(&paths, input).expect("create");
    let result = claim(&paths, automatic_request("task-1"), Utc::now());
    assert!(mark_run_spawned(&paths, &result.run.run_id, result.run.claim_revision).unwrap());
    let mut control = load_control_locked(&paths, "task-1").unwrap().unwrap();
    control.active_run_id = Some("new-run".to_string());
    control.active_claim_revision = Some(7);
    save_control_locked(&paths, &control).unwrap();

    let outcome = settle_run_if_current(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        settled("old output"),
    )
    .unwrap();
    assert!(matches!(outcome, SettlementOutcome::Superseded { .. }));
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    assert_eq!(control.active_run_id.as_deref(), Some("new-run"));
    assert_eq!(control.active_claim_revision, Some(7));
    assert_eq!(control.task.repeat.as_ref().unwrap().completed, 0);
    let _ = std::fs::remove_dir_all(paths.root());
}

fn cron_input(id: &str, expr: &str, next_run_at: &str) -> CreateTaskInput {
    CreateTaskInput {
        id: Some(id.to_string()),
        name: "cron task".to_string(),
        schedule: expr.to_string(),
        parsed: ParsedSchedule {
            kind: ParsedScheduleKind::Cron,
            run_at: None,
            minutes: None,
            expr: Some(expr.to_string()),
            display: format!("{expr} (UTC)"),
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
        next_run_at: Some(next_run_at.to_string()),
        repeat: None,
        deliver: Some(ScheduleDeliver::Local),
        enabled: None,
    }
}

fn utc(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value)
        .expect("valid rfc3339")
        .with_timezone(&Utc)
}

fn next_run(task: &ScheduledTask) -> DateTime<Utc> {
    utc(task.next_run_at.as_deref().expect("next_run_at"))
}

#[test]
fn cron_two_occurrences_stay_enabled_and_advance_strictly_forward() {
    let _guard = serial();
    let paths = temp_paths("cron-two");
    create_task(
        &paths,
        cron_input("task-1", "0 9 * * *", "2026-01-01T09:00:00.000Z"),
    )
    .expect("create");

    let first_now = utc("2026-01-01T10:00:00Z");
    let first = claim(&paths, automatic_request("task-1"), first_now);
    let first_outcome = super::schedule_run_settle::settle_run_if_current_at(
        &paths,
        &first.run.run_id,
        first.run.claim_revision,
        settled("first"),
        first_now,
    )
    .expect("first settlement");
    assert!(matches!(first_outcome, SettlementOutcome::Settled { .. }));
    let after_first = get_task(&paths, "task-1").unwrap().unwrap();
    assert!(after_first.enabled, "cron must stay enabled");
    assert_eq!(next_run(&after_first), utc("2026-01-02T09:00:00Z"));
    assert!(next_run(&after_first) > first_now);

    let second_now = utc("2026-01-02T10:00:00Z");
    let second = claim(&paths, automatic_request("task-1"), second_now);
    assert_ne!(first.run.run_id, second.run.run_id);
    let second_outcome = super::schedule_run_settle::settle_run_if_current_at(
        &paths,
        &second.run.run_id,
        second.run.claim_revision,
        settled("second"),
        second_now,
    )
    .expect("second settlement");
    assert!(matches!(second_outcome, SettlementOutcome::Settled { .. }));
    let after_second = get_task(&paths, "task-1").unwrap().unwrap();
    assert!(after_second.enabled, "cron must stay enabled");
    assert_eq!(next_run(&after_second), utc("2026-01-03T09:00:00Z"));
    assert!(next_run(&after_second) > second_now);
    assert!(next_run(&after_second) > next_run(&after_first));
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn cron_pause_settlement_does_not_advance_or_reenable() {
    let _guard = serial();
    let paths = temp_paths("cron-pause");
    create_task(
        &paths,
        cron_input("task-1", "0 9 * * *", "2026-01-01T09:00:00.000Z"),
    )
    .expect("create");
    let now = utc("2026-01-01T10:00:00Z");
    let result = claim(&paths, automatic_request("task-1"), now);
    crate::schedule_store::update_task(
        &paths,
        "task-1",
        crate::schedule_store::ScheduleTaskUpdate {
            enabled: Some(false),
            ..Default::default()
        },
    )
    .expect("pause");
    let paused = get_task(&paths, "task-1").unwrap().unwrap();
    assert!(!paused.enabled);

    let outcome = super::schedule_run_settle::settle_run_if_current_at(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        settled("paused"),
        now,
    )
    .unwrap();
    assert!(matches!(outcome, SettlementOutcome::Settled { .. }));
    let after = get_task(&paths, "task-1").unwrap().unwrap();
    assert!(!after.enabled, "a paused task must not re-enable itself");
    assert_eq!(after.next_run_at, paused.next_run_at);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn cron_delete_settlement_does_not_resurrect_or_advance() {
    let _guard = serial();
    let paths = temp_paths("cron-delete");
    create_task(
        &paths,
        cron_input("task-1", "0 9 * * *", "2026-01-01T09:00:00.000Z"),
    )
    .expect("create");
    let now = utc("2026-01-01T10:00:00Z");
    let result = claim(&paths, automatic_request("task-1"), now);
    let before_delete = get_task(&paths, "task-1").unwrap().unwrap();
    remove_task(&paths, "task-1").expect("delete");

    let outcome = super::schedule_run_settle::settle_run_if_current_at(
        &paths,
        &result.run.run_id,
        result.run.claim_revision,
        settled("deleted"),
        now,
    )
    .unwrap();
    assert!(matches!(outcome, SettlementOutcome::Settled { .. }));
    assert!(get_task(&paths, "task-1").unwrap().is_none());
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    assert!(control.deleted);
    assert!(!control.task.enabled);
    assert_eq!(control.task.next_run_at, before_delete.next_run_at);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn advance_past_settled_cron_skips_missed_occurrences() {
    let _guard = serial();
    let paths = temp_paths("cron-missed");
    create_task(
        &paths,
        cron_input("task-1", "0 9 * * *", "2026-01-01T09:00:00.000Z"),
    )
    .expect("create");
    let mut control = load_control_locked(&paths, "task-1").unwrap().unwrap();
    let now = utc("2026-06-15T12:00:00Z");
    advance_past_settled_locked(&paths, &mut control, now).expect("advance");
    assert!(control.task.enabled, "cron must stay enabled");
    assert_eq!(
        control.task.next_run_at.as_deref(),
        Some("2026-06-16T09:00:00.000Z")
    );
    let stored = get_control(&paths, "task-1").unwrap().unwrap();
    assert_eq!(stored.task.next_run_at, control.task.next_run_at);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn cron_finite_repeat_counts_once_per_terminal_settlement() {
    let _guard = serial();
    let paths = temp_paths("cron-repeat");
    let mut input = cron_input("task-1", "0 9 * * *", "2026-01-01T09:00:00.000Z");
    input.repeat = Some(ScheduleRepeat {
        times: Some(2),
        completed: 0,
    });
    create_task(&paths, input).expect("create");

    let first_now = utc("2026-01-01T10:00:00Z");
    let first = claim(&paths, automatic_request("task-1"), first_now);
    super::schedule_run_settle::settle_run_if_current_at(
        &paths,
        &first.run.run_id,
        first.run.claim_revision,
        settled("first"),
        first_now,
    )
    .unwrap();
    let after_first = get_task(&paths, "task-1").unwrap().unwrap();
    assert_eq!(after_first.repeat.as_ref().unwrap().completed, 1);
    assert!(after_first.enabled);

    let second_now = utc("2026-01-02T10:00:00Z");
    let second = claim(&paths, automatic_request("task-1"), second_now);
    let outcome = super::schedule_run_settle::settle_run_if_current_at(
        &paths,
        &second.run.run_id,
        second.run.claim_revision,
        settled("second"),
        second_now,
    )
    .unwrap();
    assert!(matches!(outcome, SettlementOutcome::Settled { .. }));
    assert!(
        get_task(&paths, "task-1").unwrap().is_none(),
        "finite repeat removes the task after the last settlement"
    );
    let control = get_control(&paths, "task-1").unwrap().unwrap();
    assert!(control.deleted);
    assert_eq!(control.task.repeat.as_ref().unwrap().completed, 2);

    let duplicate = super::schedule_run_settle::settle_run_if_current_at(
        &paths,
        &second.run.run_id,
        second.run.claim_revision,
        settled("second"),
        second_now,
    )
    .unwrap();
    assert!(matches!(duplicate, SettlementOutcome::Duplicate));
    let _ = std::fs::remove_dir_all(paths.root());
}
