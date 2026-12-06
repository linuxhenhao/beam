use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use anyhow::Result;
use chrono::SecondsFormat;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

use crate::BeamPaths;
use crate::persist::atomic_write_json;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ParsedScheduleKind {
    Once,
    Interval,
    Cron,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ParsedSchedule {
    pub kind: ParsedScheduleKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minutes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expr: Option<String>,
    pub display: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleRepeat {
    pub times: Option<u64>,
    #[serde(default)]
    pub completed: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ScheduleChatType {
    Group,
    P2p,
    TopicGroup,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[derive(Default)]
pub enum ScheduleDeliver {
    #[default]
    Origin,
    Local,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduledTask {
    pub id: String,
    pub name: String,
    pub schedule: String,
    pub parsed: ParsedSchedule,
    pub prompt: String,
    pub working_dir: String,
    pub chat_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_type: Option<ScheduleChatType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lark_app_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_chat_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_root_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_lark_app_id: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_delivery_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeat: Option<ScheduleRepeat>,
    #[serde(default)]
    pub deliver: ScheduleDeliver,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CreateTaskInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub name: String,
    pub schedule: String,
    pub parsed: ParsedSchedule,
    pub prompt: String,
    pub working_dir: String,
    pub chat_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_type: Option<ScheduleChatType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lark_app_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_chat_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_root_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_lark_app_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeat: Option<ScheduleRepeat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deliver: Option<ScheduleDeliver>,
    /// New canonical tasks default to enabled. Explicit legacy imports force
    /// this to `false` so an import cannot start executing by accident.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleTaskUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parsed: Option<ParsedSchedule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_status: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_delivery_error: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeat: Option<Option<ScheduleRepeat>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_message_id: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_type: Option<Option<ScheduleChatType>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deliver: Option<ScheduleDeliver>,
}

/// Explicit request to import one legacy array record into the canonical map.
/// The caller must supply every field the legacy record could not describe.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LegacyImportInput {
    pub legacy_id: String,
    pub task: CreateTaskInput,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ScheduleStoreShape {
    Missing,
    Canonical,
    LegacyArray,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LegacyScheduleRecord {
    pub index: usize,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    /// Canonical information absent from the legacy record. Import also needs
    /// an explicit prompt/schedule split, route, and first occurrence.
    pub missing_fields: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleStoreInspection {
    pub store_state: ScheduleStoreShape,
    pub migration_required: bool,
    pub tasks: Vec<ScheduledTask>,
    pub legacy_records: Vec<LegacyScheduleRecord>,
}

#[derive(Debug, Error)]
pub enum ScheduleStoreError {
    #[error(
        "IdempotencyConflict: schedule task {task_id} exists with different canonical input (existing={existing_input_hash}…, incoming={incoming_input_hash}…)"
    )]
    IdempotencyConflict {
        task_id: String,
        existing_input_hash: String,
        incoming_input_hash: String,
    },
    #[error(
        "MigrationRequired: {path} is a legacy array with {legacy_count} record(s); import explicitly before mutating it"
    )]
    MigrationRequired { path: String, legacy_count: usize },
    #[error("CorruptScheduleStore: {path}: {message}")]
    Corrupt { path: String, message: String },
    #[error("InvalidScheduleInput: {0}")]
    InvalidInput(String),
    #[error("LegacyScheduleImport: {0}")]
    LegacyImport(String),
    #[error("ScheduleStoreWrite: {0}")]
    Write(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Serde(#[from] serde_json::Error),
}

pub fn create_task(
    paths: &BeamPaths,
    input: CreateTaskInput,
) -> Result<ScheduledTask, ScheduleStoreError> {
    let _guard = lock_store();
    validate_create_task_input(&input)?;
    let mut tasks = load_canonical_tasks(paths)?;
    if let Some(id) = &input.id
        && let Some(existing) = tasks.get(id)
    {
        let existing_hash = compute_input_hash(&canonical_schedule_input(existing))?;
        let incoming_hash = compute_input_hash(&canonical_schedule_input_input(&input))?;
        if existing_hash == incoming_hash {
            return Ok(existing.clone());
        }
        return Err(ScheduleStoreError::IdempotencyConflict {
            task_id: id.clone(),
            existing_input_hash: existing_hash,
            incoming_input_hash: incoming_hash,
        });
    }

    let id = input.id.unwrap_or_else(|| {
        Uuid::new_v4()
            .simple()
            .to_string()
            .chars()
            .take(8)
            .collect()
    });
    let task = ScheduledTask {
        id: id.clone(),
        name: input.name,
        schedule: input.schedule,
        parsed: input.parsed,
        prompt: input.prompt,
        working_dir: input.working_dir,
        chat_id: input.chat_id,
        root_message_id: input.root_message_id,
        scope: input.scope,
        chat_type: input.chat_type,
        lark_app_id: input.lark_app_id,
        creator_chat_id: input.creator_chat_id,
        creator_root_message_id: input.creator_root_message_id,
        creator_lark_app_id: input.creator_lark_app_id,
        enabled: input.enabled.unwrap_or(true),
        created_at: UtcNow::now(),
        last_run_at: None,
        next_run_at: input.next_run_at,
        last_status: None,
        last_error: None,
        last_delivery_error: None,
        repeat: input.repeat,
        deliver: input.deliver.unwrap_or_default(),
    };
    tasks.insert(id, task.clone());
    save_tasks(paths, &tasks)?;
    Ok(task)
}

pub fn get_task(paths: &BeamPaths, id: &str) -> Result<Option<ScheduledTask>, ScheduleStoreError> {
    let tasks = load_canonical_tasks(paths)?;
    Ok(tasks.get(id).cloned())
}

pub fn remove_task(paths: &BeamPaths, id: &str) -> Result<bool, ScheduleStoreError> {
    let _guard = lock_store();
    let mut tasks = load_canonical_tasks(paths)?;
    let existed = tasks.remove(id).is_some();
    if existed {
        save_tasks(paths, &tasks)?;
    }
    Ok(existed)
}

pub fn update_task(
    paths: &BeamPaths,
    id: &str,
    updates: ScheduleTaskUpdate,
) -> Result<Option<ScheduledTask>, ScheduleStoreError> {
    let _guard = lock_store();
    if updates.schedule.is_some() != updates.parsed.is_some() {
        return Err(ScheduleStoreError::InvalidInput(
            "schedule and parsed must be updated together".to_string(),
        ));
    }
    let mut tasks = load_canonical_tasks(paths)?;
    let Some(task) = tasks.get_mut(id) else {
        return Ok(None);
    };
    {
        if let Some(name) = updates.name {
            task.name = name;
        }
        if let Some(schedule) = updates.schedule {
            task.schedule = schedule;
        }
        if let Some(parsed) = updates.parsed {
            task.parsed = parsed;
        }
        if let Some(prompt) = updates.prompt {
            task.prompt = prompt;
        }
        if let Some(working_dir) = updates.working_dir {
            task.working_dir = working_dir;
        }
        if let Some(chat_id) = updates.chat_id {
            task.chat_id = chat_id;
        }
        if let Some(enabled) = updates.enabled {
            task.enabled = enabled;
        }
        if let Some(last_run_at) = updates.last_run_at {
            task.last_run_at = Some(last_run_at);
        }
        if let Some(next_run_at) = updates.next_run_at {
            task.next_run_at = next_run_at;
        }
        if let Some(last_status) = updates.last_status {
            task.last_status = last_status;
        }
        if let Some(last_error) = updates.last_error {
            task.last_error = last_error;
        }
        if let Some(last_delivery_error) = updates.last_delivery_error {
            task.last_delivery_error = last_delivery_error;
        }
        if let Some(repeat) = updates.repeat {
            task.repeat = repeat;
        }
        if let Some(root_message_id) = updates.root_message_id {
            task.root_message_id = root_message_id;
        }
        if let Some(chat_type) = updates.chat_type {
            task.chat_type = chat_type;
        }
        if let Some(deliver) = updates.deliver {
            task.deliver = deliver;
        }
    }
    validate_scheduled_task(task)?;
    let updated = task.clone();
    save_tasks(paths, &tasks)?;
    Ok(Some(updated))
}

pub fn mark_run(
    paths: &BeamPaths,
    id: &str,
    success: bool,
    error: Option<&str>,
    delivery_error: Option<&str>,
) -> Result<(), ScheduleStoreError> {
    let _guard = lock_store();
    let mut tasks = load_canonical_tasks(paths)?;
    let Some(task) = tasks.get_mut(id) else {
        return Ok(());
    };

    task.last_run_at = Some(UtcNow::now());
    task.last_status = Some(if success {
        "ok".to_string()
    } else {
        "error".to_string()
    });
    task.last_error = if success {
        None
    } else {
        error.map(|s| s.to_string())
    };
    task.last_delivery_error = delivery_error.map(|s| s.to_string());

    if let Some(repeat) = task.repeat.as_mut() {
        repeat.completed = repeat.completed.saturating_add(1);
        if matches!(repeat.times, Some(times) if times > 0 && repeat.completed >= times) {
            tasks.remove(id);
            save_tasks(paths, &tasks)?;
            return Ok(());
        }
    }

    // Compute next_run_at based on schedule kind.
    let now = chrono::Utc::now();
    match task.parsed.kind {
        ParsedScheduleKind::Once => {
            task.enabled = false;
            task.next_run_at = None;
        }
        ParsedScheduleKind::Interval => {
            if let Some(minutes) = task.parsed.minutes {
                let next = now + chrono::Duration::minutes(minutes as i64);
                task.next_run_at = Some(next.to_rfc3339_opts(SecondsFormat::Millis, true));
            }
        }
        ParsedScheduleKind::Cron => {
            // Cron next-run computation requires a cron library.
            // For now, mark as unsupported to prevent repeated triggering.
            task.enabled = false;
            task.next_run_at = None;
            task.last_error = Some(
                "cron schedule auto-advance not supported; re-create the schedule to re-enable"
                    .to_string(),
            );
        }
    }

    save_tasks(paths, &tasks)?;
    Ok(())
}

pub fn list_tasks(paths: &BeamPaths) -> Result<Vec<ScheduledTask>, ScheduleStoreError> {
    let tasks = load_canonical_tasks(paths)?;
    Ok(tasks.values().cloned().collect())
}

/// Read-only view of the schedule store. Legacy arrays are reported with an
/// import inventory instead of being converted or overwritten.
pub fn inspect_schedule_store(
    paths: &BeamPaths,
) -> Result<ScheduleStoreInspection, ScheduleStoreError> {
    let path = paths.schedules_json();
    let raw = read_optional(&path)?;
    let (store_state, tasks, mut legacy_records) = match raw {
        None => (ScheduleStoreShape::Missing, BTreeMap::new(), Vec::new()),
        Some(raw) if raw.trim().is_empty() => {
            (ScheduleStoreShape::Missing, BTreeMap::new(), Vec::new())
        }
        Some(raw) => {
            let value = parse_json(&path, &raw)?;
            match value {
                serde_json::Value::Array(items) => (
                    ScheduleStoreShape::LegacyArray,
                    BTreeMap::new(),
                    parse_legacy_inventory(&items, "schedules.json")?,
                ),
                serde_json::Value::Object(_) => {
                    let tasks = parse_canonical_map(&path, value)?;
                    (ScheduleStoreShape::Canonical, tasks, Vec::new())
                }
                _ => {
                    return Err(corrupt_store(
                        &path,
                        "top-level JSON must be an object map or a legacy array",
                    ));
                }
            }
        }
    };

    if matches!(store_state, ScheduleStoreShape::Canonical)
        && let Some(archive_raw) = read_optional(&paths.schedules_legacy_json())?
        && !archive_raw.trim().is_empty()
    {
        let archive_path = paths.schedules_legacy_json();
        let value = parse_json(&archive_path, &archive_raw)?;
        let items = value.as_array().ok_or_else(|| {
            corrupt_store(
                &archive_path,
                "legacy archive must remain a top-level array",
            )
        })?;
        for record in parse_legacy_inventory(items, "schedules.legacy.json")? {
            let already_imported = match &record.schedule_id {
                Some(id) => tasks.contains_key(id),
                None => false,
            };
            if !already_imported {
                legacy_records.push(record);
            }
        }
    }

    Ok(ScheduleStoreInspection {
        store_state,
        migration_required: !legacy_records.is_empty(),
        tasks: tasks.into_values().collect(),
        legacy_records,
    })
}

pub fn append_output_log(
    paths: &BeamPaths,
    task_id: &str,
    content: &str,
) -> Result<PathBuf, ScheduleStoreError> {
    let dir = task_output_dir(paths, task_id);
    fs::create_dir_all(&dir)?;
    let fname = format!("{}.md", UtcNow::now().replace([':', '.'], "-"));
    let path = dir.join(fname);
    fs::write(&path, content)?;
    Ok(path)
}

fn load_canonical_tasks(
    paths: &BeamPaths,
) -> Result<BTreeMap<String, ScheduledTask>, ScheduleStoreError> {
    let path = paths.schedules_json();
    let Some(raw) = read_optional(&path)? else {
        return Ok(BTreeMap::new());
    };
    if raw.trim().is_empty() {
        return Ok(BTreeMap::new());
    }
    let value = parse_json(&path, &raw)?;
    match value {
        serde_json::Value::Array(items) => Err(ScheduleStoreError::MigrationRequired {
            path: path.display().to_string(),
            legacy_count: items.len(),
        }),
        serde_json::Value::Object(_) => parse_canonical_map(&path, value),
        _ => Err(corrupt_store(&path, "top-level JSON must be an object map")),
    }
}

fn save_tasks(
    paths: &BeamPaths,
    tasks: &BTreeMap<String, ScheduledTask>,
) -> Result<(), ScheduleStoreError> {
    let path = paths.schedules_json();
    atomic_write_json(&path, tasks).map_err(|err| ScheduleStoreError::Write(err.to_string()))
}

fn lock_store() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn read_optional(path: &std::path::Path) -> Result<Option<String>, ScheduleStoreError> {
    match fs::read_to_string(path) {
        Ok(raw) => Ok(Some(raw)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn parse_json(path: &std::path::Path, raw: &str) -> Result<serde_json::Value, ScheduleStoreError> {
    serde_json::from_str(raw).map_err(|err| corrupt_store(path, err.to_string()))
}

fn parse_canonical_map(
    path: &std::path::Path,
    value: serde_json::Value,
) -> Result<BTreeMap<String, ScheduledTask>, ScheduleStoreError> {
    serde_json::from_value(value).map_err(|err| corrupt_store(path, err.to_string()))
}

fn corrupt_store(path: &std::path::Path, message: impl Into<String>) -> ScheduleStoreError {
    ScheduleStoreError::Corrupt {
        path: path.display().to_string(),
        message: message.into(),
    }
}

fn parse_legacy_inventory(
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
    let task = ScheduledTask {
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
    };
    tasks.insert(id, task.clone());
    save_tasks(paths, &tasks)?;
    Ok(task)
}

pub fn validate_create_task_input(input: &CreateTaskInput) -> Result<(), ScheduleStoreError> {
    validate_schedule_fields(
        &input.name,
        &input.schedule,
        &input.parsed,
        &input.prompt,
        &input.working_dir,
        &input.chat_id,
    )
}

fn validate_scheduled_task(task: &ScheduledTask) -> Result<(), ScheduleStoreError> {
    validate_schedule_fields(
        &task.name,
        &task.schedule,
        &task.parsed,
        &task.prompt,
        &task.working_dir,
        &task.chat_id,
    )
}

fn validate_schedule_fields(
    name: &str,
    schedule: &str,
    parsed: &ParsedSchedule,
    prompt: &str,
    working_dir: &str,
    chat_id: &str,
) -> Result<(), ScheduleStoreError> {
    let required = [
        ("name", name),
        ("schedule", schedule),
        ("prompt", prompt),
        ("workingDir", working_dir),
        ("chatId", chat_id),
        ("parsed.display", parsed.display.as_str()),
    ];
    for (field, value) in required {
        if value.trim().is_empty() {
            return Err(ScheduleStoreError::InvalidInput(format!(
                "{field} must not be empty"
            )));
        }
    }
    Ok(())
}

fn canonical_schedule_input(task: &ScheduledTask) -> serde_json::Value {
    serde_json::json!({
        "name": task.name,
        "schedule": task.schedule,
        "parsed": {
            "kind": task.parsed.kind,
            "runAt": task.parsed.run_at,
            "minutes": task.parsed.minutes,
            "expr": task.parsed.expr,
        },
        "prompt": task.prompt,
        "workingDir": task.working_dir,
        "chatId": task.chat_id,
        "rootMessageId": task.root_message_id,
        "scope": task.scope,
        "larkAppId": task.lark_app_id,
        "repeat": task.repeat.as_ref().map(|repeat| serde_json::json!({ "times": repeat.times })),
        "deliver": match task.deliver {
            ScheduleDeliver::Origin => "origin",
            ScheduleDeliver::Local => "local",
        },
        "enabled": task.enabled,
    })
}

fn canonical_schedule_input_input(input: &CreateTaskInput) -> serde_json::Value {
    serde_json::json!({
        "name": input.name,
        "schedule": input.schedule,
        "parsed": {
            "kind": input.parsed.kind,
            "runAt": input.parsed.run_at,
            "minutes": input.parsed.minutes,
            "expr": input.parsed.expr,
        },
        "prompt": input.prompt,
        "workingDir": input.working_dir,
        "chatId": input.chat_id,
        "rootMessageId": input.root_message_id,
        "scope": input.scope,
        "larkAppId": input.lark_app_id,
        "repeat": input.repeat.as_ref().map(|repeat| serde_json::json!({ "times": repeat.times })),
        "deliver": match input.deliver.clone().unwrap_or_default() {
            ScheduleDeliver::Origin => "origin",
            ScheduleDeliver::Local => "local",
        },
        "enabled": input.enabled.unwrap_or(true),
    })
}

fn compute_input_hash(value: &serde_json::Value) -> Result<String, ScheduleStoreError> {
    let canonical = canonical_json(value);
    let mut hasher = Sha256::new();
    hasher.update(canonical.as_bytes());
    Ok(format!("sha256:{}", lower_hex(&hasher.finalize())))
}

fn lower_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn canonical_json(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => "null".to_string(),
        serde_json::Value::Bool(v) => if *v { "true" } else { "false" }.to_string(),
        serde_json::Value::Number(v) => v.to_string(),
        serde_json::Value::String(v) => serde_json::to_string(v).expect("string serializable"),
        serde_json::Value::Array(items) => {
            let mut out = String::from("[");
            let mut first = true;
            for item in items {
                if !first {
                    out.push(',');
                }
                first = false;
                out.push_str(&canonical_json(item));
            }
            out.push(']');
            out
        }
        serde_json::Value::Object(map) => {
            let mut keys: Vec<_> = map.keys().collect();
            keys.sort();
            let mut out = String::from("{");
            let mut first = true;
            for key in keys {
                if !first {
                    out.push(',');
                }
                first = false;
                out.push_str(&serde_json::to_string(key).expect("key serializable"));
                out.push(':');
                out.push_str(&canonical_json(&map[key]));
            }
            out.push('}');
            out
        }
    }
}

fn task_output_dir(paths: &BeamPaths, task_id: &str) -> PathBuf {
    paths.schedules_output_dir().join(task_id)
}

struct UtcNow;

impl UtcNow {
    fn now() -> String {
        chrono::Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
    }
}

fn default_true() -> bool {
    true
}

#[cfg(test)]
#[path = "schedule_store_tests.rs"]
mod tests;
