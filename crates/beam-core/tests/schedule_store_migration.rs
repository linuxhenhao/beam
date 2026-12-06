use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use beam_core::{
    BeamPaths, CreateTaskInput, LegacyImportInput, ParsedSchedule, ParsedScheduleKind,
    ScheduleStoreError, ScheduleStoreShape, create_task, import_legacy_task,
    inspect_schedule_store, list_tasks,
};

fn temp_paths(label: &str) -> BeamPaths {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "beam-schedule-migration-{label}-{nanos}-{}",
        std::process::id()
    ));
    fs::create_dir_all(&root).unwrap();
    BeamPaths::from_root(root)
}

fn cron_parsed() -> ParsedSchedule {
    ParsedSchedule {
        kind: ParsedScheduleKind::Cron,
        run_at: None,
        minutes: None,
        expr: Some("0 9 * * *".to_string()),
        display: "0 9 * * *".to_string(),
    }
}

fn task_input(id: &str, prompt: &str) -> CreateTaskInput {
    CreateTaskInput {
        id: Some(id.to_string()),
        name: "daily demo".to_string(),
        schedule: "0 9 * * *".to_string(),
        parsed: cron_parsed(),
        prompt: prompt.to_string(),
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

fn legacy_array(ids: &[&str]) -> String {
    let records = ids
        .iter()
        .enumerate()
        .map(|(index, id)| {
            serde_json::json!({
                "scheduleId": id,
                "content": format!("legacy content {index}"),
                "createdAt": "2026-01-01T00:00:00Z",
                "status": "active",
            })
        })
        .collect::<Vec<_>>();
    serde_json::to_string_pretty(&records).unwrap()
}

#[test]
fn legacy_array_is_reported_and_never_overwritten() {
    let paths = temp_paths("legacy");
    let original = legacy_array(&["sched-1", "sched-2"]);
    fs::write(paths.schedules_json(), &original).unwrap();

    let inspection = inspect_schedule_store(&paths).expect("inspect");
    assert_eq!(inspection.store_state, ScheduleStoreShape::LegacyArray);
    assert!(inspection.migration_required);
    assert_eq!(inspection.legacy_records.len(), 2);
    assert!(
        inspection.legacy_records[0]
            .missing_fields
            .contains(&"schedule".to_string())
    );
    assert!(
        inspection.legacy_records[0]
            .missing_fields
            .contains(&"prompt".to_string())
    );

    let err = create_task(&paths, task_input("new-task", "hello")).expect_err("must not mutate");
    assert!(matches!(
        err,
        ScheduleStoreError::MigrationRequired {
            legacy_count: 2,
            ..
        }
    ));
    assert!(matches!(
        list_tasks(&paths),
        Err(ScheduleStoreError::MigrationRequired { .. })
    ));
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
        inspect_schedule_store(&paths),
        Err(ScheduleStoreError::Corrupt { .. })
    ));
    assert!(matches!(
        create_task(&paths, task_input("new-task", "hello")),
        Err(ScheduleStoreError::Corrupt { .. })
    ));
    assert_eq!(
        fs::read_to_string(paths.schedules_json()).unwrap(),
        original
    );
    let _ = fs::remove_dir_all(paths.root());
}

#[test]
fn import_requires_fields_archives_unchanged_and_starts_disabled() {
    let paths = temp_paths("import");
    let original = legacy_array(&["sched-1", "sched-2"]);
    fs::write(paths.schedules_json(), &original).unwrap();

    let input = LegacyImportInput {
        legacy_id: "sched-1".to_string(),
        task: task_input("sched-1", "explicit prompt"),
    };
    let task = import_legacy_task(&paths, input.clone()).expect("import");
    assert_eq!(task.id, "sched-1");
    assert!(!task.enabled, "imported tasks must start disabled");
    assert_eq!(
        fs::read_to_string(paths.schedules_legacy_json()).unwrap(),
        original
    );

    let tasks = list_tasks(&paths).expect("canonical map");
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].id, "sched-1");
    let inspection = inspect_schedule_store(&paths).expect("inspect after import");
    assert_eq!(inspection.store_state, ScheduleStoreShape::Canonical);
    assert!(inspection.migration_required);
    assert_eq!(inspection.legacy_records.len(), 1);
    assert_eq!(
        inspection.legacy_records[0].schedule_id.as_deref(),
        Some("sched-2")
    );

    let same = import_legacy_task(&paths, input).expect("idempotent import");
    assert_eq!(same.id, "sched-1");
    assert_eq!(list_tasks(&paths).expect("list").len(), 1);

    let unknown = LegacyImportInput {
        legacy_id: "missing".to_string(),
        task: task_input("missing", "prompt"),
    };
    assert!(matches!(
        import_legacy_task(&paths, unknown),
        Err(ScheduleStoreError::LegacyImport(_))
    ));
    let _ = fs::remove_dir_all(paths.root());
}

#[test]
fn import_rejects_missing_schedule_or_prompt_without_guessing() {
    let paths = temp_paths("missing-fields");
    let original = legacy_array(&["sched-1"]);
    fs::write(paths.schedules_json(), &original).unwrap();

    let mut input = LegacyImportInput {
        legacy_id: "sched-1".to_string(),
        task: task_input("sched-1", ""),
    };
    assert!(matches!(
        import_legacy_task(&paths, input.clone()),
        Err(ScheduleStoreError::InvalidInput(_))
    ));
    input.task.prompt = "prompt".to_string();
    input.task.schedule.clear();
    assert!(matches!(
        import_legacy_task(&paths, input),
        Err(ScheduleStoreError::InvalidInput(_))
    ));
    assert_eq!(
        fs::read_to_string(paths.schedules_json()).unwrap(),
        original
    );
    assert!(!paths.schedules_legacy_json().exists());
    let _ = fs::remove_dir_all(paths.root());
}
