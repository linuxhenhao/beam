use super::*;
use beam_core::{
    ClaimOutcome, CreateTaskInput, LegacyImportInput, ScheduleStoreError, ScheduleTaskUpdate,
    create_task, get_task, import_legacy_task, inspect_schedule_store, remove_task, update_task,
};
use serde::Deserialize;
use std::sync::Arc;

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

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RunScheduleRequest {
    #[serde(default)]
    pub request_id: Option<String>,
}

fn run_json(outcome: &ClaimOutcome) -> Result<Value, (StatusCode, String)> {
    match outcome {
        ClaimOutcome::Claimed(result) | ClaimOutcome::Existing(result) => {
            let status = if matches!(outcome, ClaimOutcome::Claimed(_)) {
                "claimed"
            } else {
                "existing"
            };
            serde_json::to_value(serde_json::json!({
                "ok": true,
                "status": status,
                "taskId": result.run.task_id,
                "runId": result.run.run_id,
                "sessionId": result.run.session_id,
                "turnId": result.run.turn_id,
                "scheduledFor": result.run.scheduled_for,
            }))
            .map_err(internal_error)
        }
        ClaimOutcome::Blocked(blocked) => serde_json::to_value(serde_json::json!({
            "ok": false,
            "reason": blocked.reason,
            "activeRunId": blocked.active_run_id,
            "runId": blocked.run_id,
        }))
        .map_err(internal_error),
    }
}

pub(crate) async fn run_schedule_api(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<RunScheduleRequest>>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, String)> {
    let request_id = body
        .and_then(|Json(body)| body.request_id)
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let executor: Arc<dyn ScheduleExecutor> = Arc::new(LiveScheduleExecutor);
    let outcome = start_manual_run(&state, executor, &id, &request_id, Utc::now())
        .await
        .map_err(internal_error)?;
    let status = match &outcome {
        ClaimOutcome::Claimed(_) | ClaimOutcome::Existing(_) => StatusCode::ACCEPTED,
        ClaimOutcome::Blocked(blocked) => match blocked.reason.as_str() {
            "missing_task" | "deleted" => StatusCode::NOT_FOUND,
            _ => StatusCode::CONFLICT,
        },
    };
    Ok((status, Json(run_json(&outcome)?)))
}

pub(crate) async fn get_schedule_run_api(
    State(state): State<AppState>,
    AxumPath((id, run_id)): AxumPath<(String, String)>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let run = beam_core::get_run(&state.paths, &run_id)
        .map_err(schedule_error)?
        .filter(|run| run.task_id == id)
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                format!("schedule {id} run {run_id} not found"),
            )
        })?;
    let value = serde_json::to_value(run).map_err(internal_error)?;
    Ok(Json(value))
}
