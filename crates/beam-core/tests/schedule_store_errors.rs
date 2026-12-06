use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use beam_core::{
    BeamPaths, CreateTaskInput, ParsedSchedule, ParsedScheduleKind, ScheduleStoreError,
    create_task, list_tasks,
};

fn temp_paths(label: &str) -> BeamPaths {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "beam-schedule-errors-{label}-{nanos}-{}",
        std::process::id()
    ));
    fs::create_dir_all(&root).unwrap();
    BeamPaths::from_root(root)
}

fn task_input(id: &str) -> CreateTaskInput {
    CreateTaskInput {
        id: Some(id.to_string()),
        name: "daily demo".to_string(),
        schedule: "0 9 * * *".to_string(),
        parsed: ParsedSchedule {
            kind: ParsedScheduleKind::Cron,
            run_at: None,
            minutes: None,
            expr: Some("0 9 * * *".to_string()),
            display: "0 9 * * *".to_string(),
        },
        prompt: "hello".to_string(),
        working_dir: "/tmp/beam-demo".to_string(),
        chat_id: "oc_demo".to_string(),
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
    }
}

fn assert_array_is_corrupt(error: ScheduleStoreError) {
    match error {
        ScheduleStoreError::Corrupt { message, .. } => {
            assert!(message.contains("object map"), "{message}");
        }
        other => panic!("expected corrupt store error, got {other}"),
    }
}

#[test]
fn array_shaped_schedule_store_is_rejected_without_rewriting_it() {
    let paths = temp_paths("array");
    let original = serde_json::to_string_pretty(&vec![serde_json::json!({
        "scheduleId": "sched-1",
        "content": "daily at 9am",
    })])
    .unwrap();
    fs::write(paths.schedules_json(), &original).unwrap();

    assert_array_is_corrupt(create_task(&paths, task_input("new-task")).expect_err("create"));
    assert_array_is_corrupt(list_tasks(&paths).expect_err("list"));
    assert_eq!(
        fs::read_to_string(paths.schedules_json()).unwrap(),
        original
    );
    let _ = fs::remove_dir_all(paths.root());
}

#[test]
fn corrupt_json_errors_and_is_not_replaced_with_an_empty_map() {
    let paths = temp_paths("corrupt");
    let original = "{ this is not json".to_string();
    fs::write(paths.schedules_json(), &original).unwrap();

    assert!(matches!(
        create_task(&paths, task_input("new-task")),
        Err(ScheduleStoreError::Corrupt { .. })
    ));
    assert!(matches!(
        list_tasks(&paths),
        Err(ScheduleStoreError::Corrupt { .. })
    ));
    assert_eq!(
        fs::read_to_string(paths.schedules_json()).unwrap(),
        original
    );
    let _ = fs::remove_dir_all(paths.root());
}
