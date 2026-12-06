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
