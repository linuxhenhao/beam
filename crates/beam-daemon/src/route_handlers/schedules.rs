use super::*;
use beam_core::{
    CreateTaskInput, LegacyImportInput, ScheduleStoreError, ScheduleTaskUpdate, create_task,
    get_task, import_legacy_task, inspect_schedule_store, remove_task, update_task,
};

fn schedule_error(err: ScheduleStoreError) -> (StatusCode, String) {
    let status = match &err {
        ScheduleStoreError::IdempotencyConflict { .. }
        | ScheduleStoreError::MigrationRequired { .. } => StatusCode::CONFLICT,
        ScheduleStoreError::InvalidInput(_) | ScheduleStoreError::LegacyImport(_) => {
            StatusCode::BAD_REQUEST
        }
        ScheduleStoreError::Corrupt { .. }
        | ScheduleStoreError::Write(_)
        | ScheduleStoreError::Io(_)
        | ScheduleStoreError::Serde(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, err.to_string())
}

pub(crate) async fn list_schedules_api(
    State(state): State<AppState>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let inspection = inspect_schedule_store(&state.paths).map_err(schedule_error)?;
    let value = serde_json::to_value(inspection).map_err(internal_error)?;
    Ok(Json(value))
}

pub(crate) async fn create_schedule_api(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, String)> {
    if body.get("content").is_some()
        && (body.get("schedule").is_none()
            || body.get("parsed").is_none()
            || body.get("prompt").is_none())
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "legacy_content_requires_fields: POST /api/schedules no longer accepts \
             {content}; supply name, schedule, parsed, prompt, workingDir, and chatId"
                .to_string(),
        ));
    }
    let input: CreateTaskInput = serde_json::from_value(body).map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            format!("invalid_schedule_input: {err}"),
        )
    })?;
    let task = create_task(&state.paths, input).map_err(schedule_error)?;
    let value = serde_json::to_value(task).map_err(internal_error)?;
    Ok((StatusCode::CREATED, Json(value)))
}

pub(crate) async fn get_schedule_api(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let task = get_task(&state.paths, &id)
        .map_err(schedule_error)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, format!("schedule {id} not found")))?;
    let value = serde_json::to_value(task).map_err(internal_error)?;
    Ok(Json(value))
}

pub(crate) async fn patch_schedule_api(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Json(update): Json<ScheduleTaskUpdate>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let task = update_task(&state.paths, &id, update)
        .map_err(schedule_error)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, format!("schedule {id} not found")))?;
    let value = serde_json::to_value(task).map_err(internal_error)?;
    Ok(Json(value))
}

pub(crate) async fn delete_schedule_api(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let removed = remove_task(&state.paths, &id).map_err(schedule_error)?;
    if !removed {
        return Err((StatusCode::NOT_FOUND, format!("schedule {id} not found")));
    }
    Ok(Json(serde_json::json!({ "ok": true, "id": id })))
}

pub(crate) async fn import_legacy_schedule_api(
    State(state): State<AppState>,
    Json(input): Json<LegacyImportInput>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, String)> {
    let task = import_legacy_task(&state.paths, input).map_err(schedule_error)?;
    let inspection = inspect_schedule_store(&state.paths).map_err(schedule_error)?;
    let value = serde_json::json!({
        "task": task,
        "migrationRequired": inspection.migration_required,
    });
    Ok((StatusCode::CREATED, Json(value)))
}

/// Placeholder for the PR7 run contract. It is deliberately explicit so
/// callers never mistake an accepted request for a scheduled execution.
pub(crate) async fn run_schedule_unsupported(
    AxumPath(id): AxumPath<String>,
) -> (StatusCode, Json<Value>) {
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(serde_json::json!({
            "ok": false,
            "error": "run_unsupported",
            "scheduleId": id,
            "message": "schedule run is not supported until PR7 (claimed runs and terminal settlement)",
        })),
    )
}
