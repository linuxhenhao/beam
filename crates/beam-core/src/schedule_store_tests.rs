use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_paths(label: &str) -> BeamPaths {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    BeamPaths::from_root(std::env::temp_dir().join(format!(
        "beam-schedule-store-{label}-{nanos}-{}",
        std::process::id()
    )))
}

fn parsed_cron() -> ParsedSchedule {
    ParsedSchedule {
        kind: ParsedScheduleKind::Cron,
        run_at: None,
        minutes: None,
        expr: Some("0 9 * * *".to_string()),
        display: "0 9 * * *".to_string(),
    }
}

#[test]
fn create_task_returns_existing_when_canonical_input_matches() {
    let paths = temp_paths("identical");
    let input = CreateTaskInput {
        id: Some("wf_task".to_string()),
        name: "schedule-demo daily 9am".to_string(),
        schedule: "0 9 * * *".to_string(),
        parsed: parsed_cron(),
        prompt: "Schedule demo: run workflow self-check.".to_string(),
        working_dir: "/tmp/beam-schedule-demo".to_string(),
        chat_id: "oc_workflow_demo".to_string(),
        root_message_id: None,
        scope: Some("thread".to_string()),
        chat_type: None,
        lark_app_id: None,
        creator_chat_id: None,
        creator_root_message_id: None,
        creator_lark_app_id: None,
        next_run_at: None,
        repeat: None,
        deliver: None,
        enabled: None,
    };
    let created = create_task(&paths, input.clone()).expect("create");
    let returned = create_task(&paths, input).expect("create existing");
    assert_eq!(created.id, "wf_task");
    assert_eq!(returned.id, "wf_task");
    assert_eq!(list_tasks(&paths).expect("list").len(), 1);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn create_task_conflicts_when_canonical_input_differs() {
    let paths = temp_paths("conflict");
    let input = CreateTaskInput {
        id: Some("wf_task".to_string()),
        name: "schedule-demo daily 9am".to_string(),
        schedule: "0 9 * * *".to_string(),
        parsed: parsed_cron(),
        prompt: "Schedule demo: run workflow self-check.".to_string(),
        working_dir: "/tmp/beam-schedule-demo".to_string(),
        chat_id: "oc_workflow_demo".to_string(),
        root_message_id: None,
        scope: Some("thread".to_string()),
        chat_type: None,
        lark_app_id: None,
        creator_chat_id: None,
        creator_root_message_id: None,
        creator_lark_app_id: None,
        next_run_at: None,
        repeat: None,
        deliver: None,
        enabled: None,
    };
    let _ = create_task(&paths, input).expect("create");
    let changed = CreateTaskInput {
        id: Some("wf_task".to_string()),
        name: "schedule-demo daily 9am".to_string(),
        schedule: "0 9 * * *".to_string(),
        parsed: parsed_cron(),
        prompt: "changed prompt".to_string(),
        working_dir: "/tmp/beam-schedule-demo".to_string(),
        chat_id: "oc_workflow_demo".to_string(),
        root_message_id: None,
        scope: Some("thread".to_string()),
        chat_type: None,
        lark_app_id: None,
        creator_chat_id: None,
        creator_root_message_id: None,
        creator_lark_app_id: None,
        next_run_at: None,
        repeat: None,
        deliver: None,
        enabled: None,
    };
    let err = create_task(&paths, changed).expect_err("conflict");
    assert!(matches!(
        err,
        ScheduleStoreError::IdempotencyConflict { .. }
    ));
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn mark_run_removes_finite_repeat_after_completion() {
    let paths = temp_paths("mark");
    let input = CreateTaskInput {
        id: Some("wf_task".to_string()),
        name: "schedule-demo daily 9am".to_string(),
        schedule: "0 9 * * *".to_string(),
        parsed: parsed_cron(),
        prompt: "Schedule demo: run workflow self-check.".to_string(),
        working_dir: "/tmp/beam-schedule-demo".to_string(),
        chat_id: "oc_workflow_demo".to_string(),
        root_message_id: None,
        scope: Some("thread".to_string()),
        chat_type: None,
        lark_app_id: None,
        creator_chat_id: None,
        creator_root_message_id: None,
        creator_lark_app_id: None,
        next_run_at: None,
        repeat: Some(ScheduleRepeat {
            times: Some(1),
            completed: 0,
        }),
        deliver: None,
        enabled: None,
    };
    let _ = create_task(&paths, input).expect("create");
    mark_run(&paths, "wf_task", true, None, None).expect("mark run");
    assert!(get_task(&paths, "wf_task").expect("get").is_none());
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn mark_run_interval_advances_next_run_at() {
    let paths = temp_paths("interval-advance");
    let input = CreateTaskInput {
        id: Some("int_task".to_string()),
        name: "every 10 min".to_string(),
        schedule: "every 10 min".to_string(),
        parsed: ParsedSchedule {
            kind: ParsedScheduleKind::Interval,
            run_at: None,
            minutes: Some(10),
            expr: None,
            display: "every 10 min".to_string(),
        },
        prompt: "interval test".to_string(),
        working_dir: "/tmp".to_string(),
        chat_id: "oc_test".to_string(),
        root_message_id: None,
        scope: Some("thread".to_string()),
        chat_type: None,
        lark_app_id: None,
        creator_chat_id: None,
        creator_root_message_id: None,
        creator_lark_app_id: None,
        next_run_at: Some("2026-01-01T00:00:00.000Z".to_string()),
        repeat: None,
        deliver: None,
        enabled: None,
    };
    let _ = create_task(&paths, input).expect("create");
    mark_run(&paths, "int_task", true, None, None).expect("mark");
    let task = get_task(&paths, "int_task")
        .expect("get")
        .expect("task exists");
    assert!(task.enabled, "interval should stay enabled");
    assert!(task.next_run_at.is_some(), "should have next_run_at");
    let next = task.next_run_at.unwrap();
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    assert!(next > now, "next_run_at={} should be > now={}", next, now);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn mark_run_once_disables() {
    let paths = temp_paths("once-disable");
    let input = CreateTaskInput {
        id: Some("once_task".to_string()),
        name: "run once".to_string(),
        schedule: "once".to_string(),
        parsed: ParsedSchedule {
            kind: ParsedScheduleKind::Once,
            run_at: None,
            minutes: None,
            expr: None,
            display: "run once".to_string(),
        },
        prompt: "once test".to_string(),
        working_dir: "/tmp".to_string(),
        chat_id: "oc_test".to_string(),
        root_message_id: None,
        scope: Some("thread".to_string()),
        chat_type: None,
        lark_app_id: None,
        creator_chat_id: None,
        creator_root_message_id: None,
        creator_lark_app_id: None,
        next_run_at: Some("2026-01-01T00:00:00.000Z".to_string()),
        repeat: None,
        deliver: None,
        enabled: None,
    };
    let _ = create_task(&paths, input).expect("create");
    mark_run(&paths, "once_task", true, None, None).expect("mark");
    let task = get_task(&paths, "once_task")
        .expect("get")
        .expect("task exists");
    assert!(!task.enabled, "once should be disabled after run");
    assert!(task.next_run_at.is_none(), "once should clear next_run_at");
    let _ = std::fs::remove_dir_all(paths.root());
}

fn cron_input(id: &str, expr: &str, next_run_at: Option<String>) -> CreateTaskInput {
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
        prompt: "cron test".to_string(),
        working_dir: "/tmp".to_string(),
        chat_id: "local".to_string(),
        root_message_id: None,
        scope: Some("chat".to_string()),
        chat_type: None,
        lark_app_id: None,
        creator_chat_id: None,
        creator_root_message_id: None,
        creator_lark_app_id: None,
        next_run_at,
        repeat: None,
        deliver: None,
        enabled: None,
    }
}

#[test]
fn create_cron_computes_first_utc_occurrence() {
    let paths = temp_paths("cron-create");
    let before = chrono::Utc::now();
    let task = create_task(&paths, cron_input("cron_task", "0 0 1 1 *", None)).expect("create");
    let expected =
        crate::schedule_cron::next_utc_occurrence_rfc3339("0 0 1 1 *", before).expect("next");
    assert_eq!(task.next_run_at.as_deref(), Some(expected.as_str()));
    assert!(task.enabled);
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn create_rejects_six_field_cron() {
    let paths = temp_paths("cron-invalid");
    let err = create_task(&paths, cron_input("cron_task", "0 0 9 * * *", None))
        .expect_err("six-field cron is not accepted");
    assert!(matches!(err, ScheduleStoreError::InvalidInput(_)));
    let _ = std::fs::remove_dir_all(paths.root());
}

#[test]
fn mark_run_cron_advances_without_disabling() {
    let paths = temp_paths("cron-mark");
    let input = cron_input(
        "cron_task",
        "0 9 * * *",
        Some("2020-01-01T09:00:00.000Z".to_string()),
    );
    let _ = create_task(&paths, input).expect("create");
    let before = chrono::Utc::now();
    mark_run(&paths, "cron_task", true, None, None).expect("mark run");
    let task = get_task(&paths, "cron_task")
        .expect("get")
        .expect("task exists");
    assert!(task.enabled, "cron must stay enabled after a run");
    let next = task.next_run_at.expect("cron keeps a next occurrence");
    let next = chrono::DateTime::parse_from_rfc3339(&next)
        .expect("next is rfc3339")
        .with_timezone(&chrono::Utc);
    assert!(next > before, "next={next} must be after {before}");
    assert_eq!(task.last_error, None);
    let _ = std::fs::remove_dir_all(paths.root());
}
