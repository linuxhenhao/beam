use super::*;
use beam_core::{
    CreateTaskInput, LegacyImportInput, ParsedSchedule, ParsedScheduleKind,
    ScheduleStoreInspection, ScheduleTaskUpdate, ScheduledTask,
};

fn task_input(id: &str, prompt: &str) -> CreateTaskInput {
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

fn body(input: &impl serde::Serialize) -> Json<Value> {
    Json(serde_json::to_value(input).unwrap())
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

#[tokio::test]
async fn schedule_http_and_core_share_canonical_map_and_idempotency() {
    let paths = temp_paths("schedule-shared");
    maybe_remove_dir(&paths.root().to_path_buf());
    let state = make_state(paths.clone(), HashMap::new());

    let input = task_input("shared-task", "hello");
    let (status, Json(created)) = create_schedule_api(State(state.clone()), body(&input))
        .await
        .expect("create schedule");
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["id"], "shared-task");

    let (status, Json(again)) = create_schedule_api(State(state.clone()), body(&input))
        .await
        .expect("same input is idempotent");
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(again["id"], "shared-task");

    // The workflow executor uses this same core path.
    let workflow = beam_core::create_task(&paths, input.clone()).expect("core create");
    assert_eq!(workflow.id, "shared-task");

    let conflict = task_input("shared-task", "different prompt");
    let (status, message) = create_schedule_api(State(state.clone()), body(&conflict))
        .await
        .expect_err("different input must conflict");
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(message.contains("IdempotencyConflict"), "{message}");

    let Json(listed) = list_schedules_api(State(state.clone()))
        .await
        .expect("list");
    let inspection: ScheduleStoreInspection =
        serde_json::from_value(listed.clone()).expect("inspection");
    assert!(!inspection.migration_required);
    assert_eq!(inspection.tasks.len(), 1);

    let Json(fetched) = get_schedule_api(State(state.clone()), AxumPath("shared-task".to_string()))
        .await
        .expect("get");
    assert_eq!(fetched["id"], "shared-task");

    let Json(patched) = patch_schedule_api(
        State(state.clone()),
        AxumPath("shared-task".to_string()),
        Json(ScheduleTaskUpdate {
            enabled: Some(false),
            ..Default::default()
        }),
    )
    .await
    .expect("patch");
    assert_eq!(patched["enabled"], false);

    let Json(deleted) =
        delete_schedule_api(State(state.clone()), AxumPath("shared-task".to_string()))
            .await
            .expect("delete");
    assert_eq!(deleted["ok"], true);
    assert!(
        get_schedule_api(State(state.clone()), AxumPath("shared-task".to_string()))
            .await
            .is_err()
    );
    let _ = std::fs::remove_dir_all(paths.root());
}

#[tokio::test]
async fn legacy_content_request_is_rejected_and_missing_run_is_not_found() {
    let paths = temp_paths("schedule-content");
    maybe_remove_dir(&paths.root().to_path_buf());
    let state = make_state(paths.clone(), HashMap::new());

    let (status, message) = create_schedule_api(
        State(state.clone()),
        Json(serde_json::json!({ "content": "daily at 9am" })),
    )
    .await
    .expect_err("content-only request must be rejected");
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        message.contains("legacy_content_requires_fields"),
        "{message}"
    );
    assert!(!paths.schedules_json().exists());

    let (status, Json(run)) = run_schedule_api(
        State(state.clone()),
        AxumPath("shared-task".to_string()),
        None,
    )
    .await
    .expect("missing schedule returns a blocked response");
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(run["ok"], false);
    assert_eq!(run["reason"], "missing_task");
    let _ = std::fs::remove_dir_all(paths.root());
}

#[tokio::test]
async fn legacy_and_corrupt_stores_are_preserved_and_reported() {
    let paths = temp_paths("schedule-legacy");
    maybe_remove_dir(&paths.root().to_path_buf());
    std::fs::create_dir_all(paths.root()).unwrap();
    let state = make_state(paths.clone(), HashMap::new());
    let original = legacy_array(&["sched-1", "sched-2"]);
    std::fs::write(paths.schedules_json(), &original).unwrap();

    let Json(listed) = list_schedules_api(State(state.clone()))
        .await
        .expect("list legacy");
    let inspection: ScheduleStoreInspection = serde_json::from_value(listed).expect("inspection");
    assert!(inspection.migration_required);
    assert_eq!(inspection.legacy_records.len(), 2);

    let (status, message) =
        create_schedule_api(State(state.clone()), body(&task_input("new", "hello")))
            .await
            .expect_err("legacy store must not be overwritten");
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(message.contains("MigrationRequired"), "{message}");
    assert_eq!(
        std::fs::read_to_string(paths.schedules_json()).unwrap(),
        original
    );

    std::fs::write(paths.schedules_json(), "{ not json").unwrap();
    let (status, message) = list_schedules_api(State(state.clone()))
        .await
        .expect_err("corrupt store must error");
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(message.contains("CorruptScheduleStore"), "{message}");
    assert_eq!(
        std::fs::read_to_string(paths.schedules_json()).unwrap(),
        "{ not json"
    );
    let _ = std::fs::remove_dir_all(paths.root());
}

#[tokio::test]
async fn explicit_legacy_import_archives_and_starts_disabled() {
    let paths = temp_paths("schedule-import");
    maybe_remove_dir(&paths.root().to_path_buf());
    std::fs::create_dir_all(paths.root()).unwrap();
    let state = make_state(paths.clone(), HashMap::new());
    let original = legacy_array(&["sched-1"]);
    std::fs::write(paths.schedules_json(), &original).unwrap();

    let import = LegacyImportInput {
        legacy_id: "sched-1".to_string(),
        task: task_input("sched-1", "explicit prompt"),
    };
    let (status, Json(imported)) = import_legacy_schedule_api(State(state.clone()), Json(import))
        .await
        .expect("import");
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(imported["task"]["id"], "sched-1");
    assert_eq!(imported["task"]["enabled"], false);
    assert_eq!(
        std::fs::read_to_string(paths.schedules_legacy_json()).unwrap(),
        original
    );

    let canonical: std::collections::BTreeMap<String, ScheduledTask> =
        serde_json::from_str(&std::fs::read_to_string(paths.schedules_json()).unwrap()).unwrap();
    assert_eq!(canonical.len(), 1);
    assert!(!canonical["sched-1"].enabled);
    let _ = std::fs::remove_dir_all(paths.root());
}
