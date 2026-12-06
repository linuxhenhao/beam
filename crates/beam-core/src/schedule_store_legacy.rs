//! Legacy array inventory and explicit import.

use super::*;

pub(super) fn parse_legacy_inventory(
    items: &[serde_json::Value],
    source: &str,
) -> Result<Vec<LegacyScheduleRecord>, ScheduleStoreError> {
    let mut records = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let Some(obj) = item.as_object() else {
            return Err(ScheduleStoreError::Corrupt {
                path: format!("{source}#{index}"),
                message: "legacy schedule record must be a JSON object".to_string(),
            });
        };
        let text = |key: &str| {
            obj.get(key)
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        };
        let schedule_id = text("scheduleId").or_else(|| text("id"));
        let content = text("content");
        let created_at = text("createdAt");
        let status = text("status");
        let mut missing_fields = Vec::new();
        if schedule_id.is_none() {
            missing_fields.push("scheduleId".to_string());
        }
        if text("schedule").is_none_or(|value| value.trim().is_empty()) {
            missing_fields.push("schedule".to_string());
        }
        if text("prompt").is_none_or(|value| value.trim().is_empty()) {
            missing_fields.push("prompt".to_string());
        }
        if text("workingDir").is_none_or(|value| value.trim().is_empty()) {
            missing_fields.push("workingDir".to_string());
        }
        if text("chatId").is_none_or(|value| value.trim().is_empty()) {
            missing_fields.push("chatId".to_string());
        }
        let route_missing = text("rootMessageId").is_none()
            && text("chatType").is_none()
            && text("larkAppId").is_none();
        if route_missing {
            missing_fields.push("route".to_string());
        }
        if text("nextRunAt").is_none() {
            missing_fields.push("nextRunAt".to_string());
        }
        records.push(LegacyScheduleRecord {
            index,
            source: source.to_string(),
            schedule_id,
            content,
            created_at,
            status,
            missing_fields,
        });
    }
    Ok(records)
}

/// Explicitly import one legacy array record. The original array is archived
/// byte-for-byte before the canonical map is written, and the imported task
/// starts disabled.
pub fn import_legacy_task(
    paths: &BeamPaths,
    input: LegacyImportInput,
) -> Result<ScheduledTask, ScheduleStoreError> {
    let _guard = lock_store();
    let schedules_path = paths.schedules_json();
    let archive_path = paths.schedules_legacy_json();
    let raw = read_optional(&schedules_path)?;
    let Some(raw) = raw.filter(|raw| !raw.trim().is_empty()) else {
        return Err(ScheduleStoreError::LegacyImport(
            "no legacy schedule array found".to_string(),
        ));
    };
    let value = parse_json(&schedules_path, &raw)?;
    let (mut tasks, legacy_records, legacy_raw) = match value {
        serde_json::Value::Array(items) => (
            BTreeMap::new(),
            parse_legacy_inventory(&items, "schedules.json")?,
            Some(raw),
        ),
        serde_json::Value::Object(_) => {
            let tasks = parse_canonical_map(&schedules_path, value)?;
            let Some(archive_raw) = read_optional(&archive_path)? else {
                return Err(ScheduleStoreError::LegacyImport(
                    "canonical schedule store has no legacy archive to import".to_string(),
                ));
            };
            let archive_value = parse_json(&archive_path, &archive_raw)?;
            let Some(items) = archive_value.as_array() else {
                return Err(corrupt_store(
                    &archive_path,
                    "legacy archive must remain a top-level array",
                ));
            };
            (
                tasks,
                parse_legacy_inventory(items, "schedules.legacy.json")?,
                None,
            )
        }
        _ => {
            return Err(corrupt_store(
                &schedules_path,
                "top-level JSON must be an object map or a legacy array",
            ));
        }
    };

    if !legacy_records
        .iter()
        .any(|record| record.schedule_id.as_deref() == Some(input.legacy_id.as_str()))
    {
        return Err(ScheduleStoreError::LegacyImport(format!(
            "legacy schedule {:?} not found; inspect the import inventory first",
            input.legacy_id
        )));
    }

    let mut task_input = input.task;
    if let Some(id) = &task_input.id
        && id != &input.legacy_id
    {
        return Err(ScheduleStoreError::InvalidInput(format!(
            "import task id {id:?} must match legacy id {:?}",
            input.legacy_id
        )));
    }
    task_input.id = Some(input.legacy_id.clone());
    task_input.enabled = Some(false);
    validate_create_task_input(&task_input)?;
    task_input.next_run_at = resolve_initial_next_run_at(
        &task_input.parsed,
        task_input.next_run_at.take(),
        chrono::Utc::now(),
    )?;

    if let Some(raw) = legacy_raw {
        match read_optional(&archive_path)? {
            Some(existing) if existing != raw => {
                return Err(ScheduleStoreError::LegacyImport(format!(
                    "{} already exists with different content; refusing to overwrite the archive",
                    archive_path.display()
                )));
            }
            Some(_) => {}
            None => {
                if let Some(parent) = archive_path.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::write(&archive_path, &raw)?;
            }
        }
    }

    if let Some(existing) = tasks.get(&input.legacy_id) {
        let existing_hash = compute_input_hash(&canonical_schedule_input(existing))?;
        let incoming_hash = compute_input_hash(&canonical_schedule_input_input(&task_input))?;
        if existing_hash == incoming_hash {
            return Ok(existing.clone());
        }
        return Err(ScheduleStoreError::IdempotencyConflict {
            task_id: input.legacy_id,
            existing_input_hash: existing_hash,
            incoming_input_hash: incoming_hash,
        });
    }

    let id = input.legacy_id.clone();
    let mut task = ScheduledTask {
        id: id.clone(),
        name: task_input.name,
        schedule: task_input.schedule,
        parsed: task_input.parsed,
        prompt: task_input.prompt,
        working_dir: task_input.working_dir,
        chat_id: task_input.chat_id,
        root_message_id: task_input.root_message_id,
        scope: task_input.scope,
        chat_type: task_input.chat_type,
        lark_app_id: task_input.lark_app_id,
        creator_chat_id: task_input.creator_chat_id,
        creator_root_message_id: task_input.creator_root_message_id,
        creator_lark_app_id: task_input.creator_lark_app_id,
        enabled: false,
        created_at: UtcNow::now(),
        last_run_at: None,
        next_run_at: task_input.next_run_at,
        last_status: None,
        last_error: None,
        last_delivery_error: None,
        repeat: task_input.repeat,
        deliver: task_input.deliver.unwrap_or_default(),
        active_run_id: None,
        last_run_id: None,
        last_execution: None,
        last_delivery: None,
        last_settlement: None,
    };
    if matches!(task.parsed.kind, ParsedScheduleKind::Cron) {
        task.parsed.display = crate::schedule_cron::display_with_utc(&task.parsed.display);
    }
    tasks.insert(id, task.clone());
    crate::schedule_run_store::create_control_locked(paths, &task)?;
    save_tasks(paths, &tasks)?;
    Ok(task)
}
