//! Authoritative schedule control records and claimed runs.
//!
//! The canonical `schedules.json` map is a projection. Control records under
//! `state/schedule-controls/` own configuration, pause/delete intent and
//! repeat/timing state. Run records under `state/schedule-runs/` own one
//! execution's frozen config, exact turn ids, execution/delivery outcome and
//! settlement evidence.
//!
//! All multi-file transitions (`run Prepared` -> control claim -> map
//! projection, and terminal settlement -> control release -> map projection)
//! run while holding the shared schedule write lock.

use std::collections::BTreeMap;

use anyhow::Result;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::persist::atomic_write_json;
use crate::schedule_store::{
    ParsedScheduleKind, ScheduleChatType, ScheduleDeliver, ScheduleStoreError, ScheduledTask,
    load_tasks_locked, lock_schedule_store, save_tasks_locked,
};
use crate::{BackendKind, BeamPaths};

#[path = "schedule_run_settle.rs"]
mod schedule_run_settle;
pub use schedule_run_settle::{save_local_output, settle_run_if_current};

fn schema_version() -> u32 {
    1
}

fn now_rfc3339() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn parse_rfc3339(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|value| value.with_timezone(&Utc))
}

fn short_digest(value: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(value.as_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(16);
    for byte in digest.iter().take(8) {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

pub fn digest_text(value: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(value.as_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    format!("sha256:{out}")
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FrozenExecutionConfig {
    pub lark_app_id: String,
    pub cli_id: String,
    pub cli_bin: String,
    #[serde(default)]
    pub cli_args: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup_slice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<BackendKind>,
    pub working_dir: String,
    pub prompt: String,
    pub chat_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_type: Option<ScheduleChatType>,
    pub deliver: ScheduleDeliver,
}

impl FrozenExecutionConfig {
    pub fn is_local(&self) -> bool {
        matches!(self.deliver, ScheduleDeliver::Local) || self.lark_app_id == "local"
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum RunTrigger {
    Automatic,
    Manual { request_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "state")]
pub enum RunExecutionState {
    Prepared,
    Spawned,
    Running,
    OutputReady {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output_ref: Option<String>,
    },
    Failed {
        reason: String,
    },
    Cancelled,
    Timeout,
    Unknown {
        #[serde(default)]
        reason: Option<String>,
    },
}

impl RunExecutionState {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::OutputReady { .. }
                | Self::Failed { .. }
                | Self::Cancelled
                | Self::Timeout
                | Self::Unknown { .. }
        )
    }

    pub fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "state")]
pub enum RunDeliveryState {
    NotRequired,
    LocalSaved {
        path: String,
        digest: String,
    },
    Pending,
    Delivered,
    Partial {
        #[serde(default)]
        reason: Option<String>,
    },
    Failed {
        reason: String,
    },
    Unknown {
        reason: String,
    },
}

impl RunDeliveryState {
    pub fn is_settleable(&self) -> bool {
        matches!(
            self,
            Self::NotRequired
                | Self::LocalSaved { .. }
                | Self::Delivered
                | Self::Partial { .. }
                | Self::Failed { .. }
        )
    }

    pub fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "state")]
pub enum SettlementState {
    Prepared,
    Claimed,
    Settling,
    Settled,
    Retained { reason: String },
}

impl SettlementState {
    fn is_terminal(&self) -> bool {
        matches!(self, Self::Settled | Self::Retained { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleRun {
    #[serde(default = "schema_version")]
    pub schema_version: u32,
    pub run_id: String,
    pub task_id: String,
    pub scheduled_for: DateTime<Utc>,
    pub task_incarnation: String,
    pub task_revision: u64,
    pub claim_revision: u64,
    pub execution_config: FrozenExecutionConfig,
    pub session_id: String,
    pub turn_id: String,
    pub trigger: RunTrigger,
    pub execution: RunExecutionState,
    pub delivery: RunDeliveryState,
    pub settlement: SettlementState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleControl {
    #[serde(default = "schema_version")]
    pub schema_version: u32,
    pub task_id: String,
    pub incarnation: String,
    pub revision: u64,
    pub task: ScheduledTask,
    pub deleted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_claim_revision: Option<u64>,
    #[serde(default)]
    pub settled_run_ids: Vec<String>,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Debug, Clone)]
pub enum ClaimTrigger {
    Automatic,
    Manual { request_id: String },
}

#[derive(Debug, Clone)]
pub struct ClaimRequest {
    pub task_id: String,
    pub trigger: ClaimTrigger,
    pub execution_config: FrozenExecutionConfig,
    pub session_id: String,
    pub turn_id: String,
}

#[derive(Debug, Clone)]
pub struct ClaimResult {
    pub run: ScheduleRun,
    pub needs_spawn: bool,
    pub projection_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ClaimBlocked {
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
}

#[derive(Debug, Clone)]
pub enum ClaimOutcome {
    Claimed(ClaimResult),
    Existing(ClaimResult),
    Blocked(ClaimBlocked),
}

#[derive(Debug, Clone)]
pub struct RunSettlement {
    pub execution: RunExecutionState,
    pub delivery: RunDeliveryState,
    pub output: Option<String>,
    pub output_path: Option<String>,
    pub output_digest: Option<String>,
    pub terminal_reason: Option<String>,
}

#[derive(Debug, Clone)]
pub enum SettlementOutcome {
    Settled {
        run: ScheduleRun,
        projection_error: Option<String>,
    },
    Retained {
        run: ScheduleRun,
    },
    Duplicate,
    OldClaim,
    OldIncarnation {
        run: ScheduleRun,
    },
    Superseded {
        run: ScheduleRun,
    },
    MissingRun,
}

/// Deterministic identity for an automatic occurrence.
pub fn automatic_run_id(task_id: &str, incarnation: &str, scheduled_for: DateTime<Utc>) -> String {
    let occurrence = scheduled_for.timestamp_millis();
    format!(
        "auto-{occurrence}-{}",
        short_digest(&format!("{task_id}:{incarnation}:{occurrence}"))
    )
}

/// Deterministic identity for a manual request.
pub fn manual_run_id(task_id: &str, incarnation: &str, request_id: &str) -> String {
    format!(
        "manual-{}",
        short_digest(&format!("{task_id}:{incarnation}:{request_id}"))
    )
}

pub fn get_run(paths: &BeamPaths, run_id: &str) -> Result<Option<ScheduleRun>, ScheduleStoreError> {
    read_json_store(&paths.schedule_run_json(run_id))
}

pub fn get_control(
    paths: &BeamPaths,
    task_id: &str,
) -> Result<Option<ScheduleControl>, ScheduleStoreError> {
    let _guard = lock_schedule_store();
    load_control_locked(paths, task_id)
}

pub fn list_controls(paths: &BeamPaths) -> Result<Vec<ScheduleControl>, ScheduleStoreError> {
    let _guard = lock_schedule_store();
    let dir = paths.schedule_controls_dir();
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    let mut controls = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
            continue;
        }
        if let Some(control) = read_json_store::<ScheduleControl>(&path)? {
            controls.push(control);
        }
    }
    controls.sort_by(|a, b| a.task_id.cmp(&b.task_id));
    Ok(controls)
}

/// Repair the canonical map from the control records. Controls are
/// authoritative for configuration, pause/delete intent and active ownership.
pub fn reconcile_control_and_map(paths: &BeamPaths) -> Result<(), ScheduleStoreError> {
    let _guard = lock_schedule_store();
    reconcile_locked(paths)
}

pub(crate) fn reconcile_control_and_map_locked(
    paths: &BeamPaths,
) -> Result<(), ScheduleStoreError> {
    reconcile_locked(paths)
}

fn reconcile_locked(paths: &BeamPaths) -> Result<(), ScheduleStoreError> {
    let mut tasks = load_tasks_locked(paths)?;
    let mut changed = false;
    let controls = load_controls_locked(paths)?;
    for control in &controls {
        if control.deleted {
            if tasks.remove(&control.task_id).is_some() {
                changed = true;
            }
            continue;
        }
        let projected = control.task.clone();
        if tasks.get(&control.task_id) != Some(&projected) {
            tasks.insert(control.task_id.clone(), projected);
            changed = true;
        }
    }
    for (task_id, task) in tasks.clone() {
        if controls.iter().any(|control| control.task_id == task_id) {
            continue;
        }
        let control = new_control(task);
        save_control_locked(paths, &control)?;
    }
    if changed {
        save_tasks_locked(paths, &tasks)?;
    }
    Ok(())
}

pub(crate) fn ensure_control_locked(
    paths: &BeamPaths,
    task: &ScheduledTask,
) -> Result<ScheduleControl, ScheduleStoreError> {
    if let Some(control) = load_control_locked(paths, &task.id)? {
        return Ok(control);
    }
    let control = new_control(task.clone());
    save_control_locked(paths, &control)?;
    Ok(control)
}

pub(crate) fn create_control_locked(
    paths: &BeamPaths,
    task: &ScheduledTask,
) -> Result<ScheduleControl, ScheduleStoreError> {
    let control = new_control(task.clone());
    save_control_locked(paths, &control)?;
    Ok(control)
}

pub(crate) fn update_control_locked(
    paths: &BeamPaths,
    task: &ScheduledTask,
) -> Result<ScheduleControl, ScheduleStoreError> {
    let existing = load_control_locked(paths, &task.id)?;
    let control = match existing {
        Some(mut control) => {
            control.task = task.clone();
            control.revision = control.revision.saturating_add(1);
            control.deleted = false;
            control.updated_at = now_rfc3339();
            control
        }
        None => new_control(task.clone()),
    };
    save_control_locked(paths, &control)?;
    Ok(control)
}

pub(crate) fn delete_control_locked(
    paths: &BeamPaths,
    task: &ScheduledTask,
) -> Result<ScheduleControl, ScheduleStoreError> {
    let existing = load_control_locked(paths, &task.id)?;
    let mut control = match existing {
        Some(control) => control,
        None => new_control(task.clone()),
    };
    control.task.enabled = false;
    control.deleted = true;
    control.revision = control.revision.saturating_add(1);
    control.updated_at = now_rfc3339();
    save_control_locked(paths, &control)?;
    Ok(control)
}

fn new_control(task: ScheduledTask) -> ScheduleControl {
    let now = now_rfc3339();
    ScheduleControl {
        schema_version: schema_version(),
        task_id: task.id.clone(),
        incarnation: Uuid::new_v4().simple().to_string(),
        revision: 1,
        task,
        deleted: false,
        active_run_id: None,
        active_claim_revision: None,
        settled_run_ids: Vec::new(),
        created_at: now.clone(),
        updated_at: now,
    }
}

fn load_control_locked(
    paths: &BeamPaths,
    task_id: &str,
) -> Result<Option<ScheduleControl>, ScheduleStoreError> {
    read_json_store(&paths.schedule_control_json(task_id))
}

fn load_controls_locked(paths: &BeamPaths) -> Result<Vec<ScheduleControl>, ScheduleStoreError> {
    let dir = paths.schedule_controls_dir();
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    let mut controls = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
            continue;
        }
        if let Some(control) = read_json_store::<ScheduleControl>(&path)? {
            controls.push(control);
        }
    }
    Ok(controls)
}

fn save_control_locked(
    paths: &BeamPaths,
    control: &ScheduleControl,
) -> Result<(), ScheduleStoreError> {
    if failpoint(Failpoint::Control) {
        return Err(ScheduleStoreError::Write(
            "injected control write failure".to_string(),
        ));
    }
    atomic_write_json(&paths.schedule_control_json(&control.task_id), control)
        .map_err(|err| ScheduleStoreError::Write(err.to_string()))
}

fn read_json_store<T: serde::de::DeserializeOwned>(
    path: &std::path::Path,
) -> Result<Option<T>, ScheduleStoreError> {
    crate::persist::read_json(path).map_err(|err| ScheduleStoreError::Corrupt {
        path: path.display().to_string(),
        message: err.to_string(),
    })
}

fn save_run_locked(paths: &BeamPaths, run: &ScheduleRun) -> Result<(), ScheduleStoreError> {
    if failpoint(Failpoint::Run) {
        return Err(ScheduleStoreError::Write(
            "injected run write failure".to_string(),
        ));
    }
    atomic_write_json(&paths.schedule_run_json(&run.run_id), run)
        .map_err(|err| ScheduleStoreError::Write(err.to_string()))
}

#[allow(unused_variables)]
fn failpoint(kind: Failpoint) -> bool {
    #[cfg(any(test, feature = "test-hooks"))]
    {
        use std::sync::atomic::Ordering;
        let flag = match kind {
            Failpoint::Control => &test_failpoints::FAIL_CONTROL_WRITE,
            Failpoint::Map => &test_failpoints::FAIL_MAP_WRITE,
            Failpoint::Run => &test_failpoints::FAIL_RUN_WRITE,
        };
        flag.load(Ordering::SeqCst)
    }
    #[cfg(not(any(test, feature = "test-hooks")))]
    {
        false
    }
}

#[derive(Clone, Copy)]
enum Failpoint {
    Control,
    Map,
    Run,
}

#[cfg(any(test, feature = "test-hooks"))]
pub mod test_failpoints {
    use std::sync::atomic::{AtomicBool, Ordering};

    pub static FAIL_CONTROL_WRITE: AtomicBool = AtomicBool::new(false);
    pub static FAIL_MAP_WRITE: AtomicBool = AtomicBool::new(false);
    pub static FAIL_RUN_WRITE: AtomicBool = AtomicBool::new(false);

    pub fn reset() {
        FAIL_CONTROL_WRITE.store(false, Ordering::SeqCst);
        FAIL_MAP_WRITE.store(false, Ordering::SeqCst);
        FAIL_RUN_WRITE.store(false, Ordering::SeqCst);
    }
}

fn save_map_locked(
    paths: &BeamPaths,
    tasks: &BTreeMap<String, ScheduledTask>,
) -> Result<(), ScheduleStoreError> {
    if failpoint(Failpoint::Map) {
        return Err(ScheduleStoreError::Write(
            "injected map write failure".to_string(),
        ));
    }
    save_tasks_locked(paths, tasks)
}

/// Claim one run. The run record is persisted before the control reference,
/// and the caller may only spawn after the control record references the run.
pub fn claim_run(
    paths: &BeamPaths,
    request: ClaimRequest,
    now: DateTime<Utc>,
) -> Result<ClaimOutcome, ScheduleStoreError> {
    let _guard = lock_schedule_store();
    reconcile_locked(paths)?;
    let mut tasks = load_tasks_locked(paths)?;
    let Some(mut control) = load_control_locked(paths, &request.task_id)? else {
        return Ok(ClaimOutcome::Blocked(ClaimBlocked {
            reason: "missing_task".to_string(),
            active_run_id: None,
            run_id: None,
        }));
    };
    if control.deleted {
        return Ok(ClaimOutcome::Blocked(ClaimBlocked {
            reason: "deleted".to_string(),
            active_run_id: control.active_run_id,
            run_id: None,
        }));
    }

    let (run_id, scheduled_for) = match &request.trigger {
        ClaimTrigger::Automatic => {
            if !control.task.enabled {
                return Ok(ClaimOutcome::Blocked(ClaimBlocked {
                    reason: "disabled".to_string(),
                    active_run_id: control.active_run_id,
                    run_id: None,
                }));
            }
            let Some(next_run_at) = control.task.next_run_at.as_deref() else {
                return Ok(ClaimOutcome::Blocked(ClaimBlocked {
                    reason: "not_due".to_string(),
                    active_run_id: control.active_run_id,
                    run_id: None,
                }));
            };
            let Some(scheduled_for) = parse_rfc3339(next_run_at) else {
                return Ok(ClaimOutcome::Blocked(ClaimBlocked {
                    reason: "invalid_next_run_at".to_string(),
                    active_run_id: control.active_run_id,
                    run_id: None,
                }));
            };
            if scheduled_for > now {
                return Ok(ClaimOutcome::Blocked(ClaimBlocked {
                    reason: "not_due".to_string(),
                    active_run_id: control.active_run_id,
                    run_id: None,
                }));
            }
            let run_id = automatic_run_id(&control.task_id, &control.incarnation, scheduled_for);
            if control.settled_run_ids.iter().any(|id| id == &run_id) {
                advance_past_settled_locked(paths, &mut control, now)?;
                return Ok(ClaimOutcome::Blocked(ClaimBlocked {
                    reason: "already_settled".to_string(),
                    active_run_id: control.active_run_id,
                    run_id: Some(run_id),
                }));
            }
            (run_id, scheduled_for)
        }
        ClaimTrigger::Manual { request_id } => {
            if request_id.trim().is_empty() {
                return Ok(ClaimOutcome::Blocked(ClaimBlocked {
                    reason: "invalid_request_id".to_string(),
                    active_run_id: control.active_run_id,
                    run_id: None,
                }));
            }
            (
                manual_run_id(&control.task_id, &control.incarnation, request_id),
                now,
            )
        }
    };

    if let Some(active_run_id) = control.active_run_id.clone() {
        if active_run_id != run_id {
            return Ok(ClaimOutcome::Blocked(ClaimBlocked {
                reason: "active_run".to_string(),
                active_run_id: Some(active_run_id),
                run_id: Some(run_id),
            }));
        }
        if let Some(run) = get_run(paths, &run_id)? {
            if run.settlement.is_terminal() {
                return Ok(ClaimOutcome::Blocked(ClaimBlocked {
                    reason: "already_settled".to_string(),
                    active_run_id: Some(active_run_id),
                    run_id: Some(run_id),
                }));
            }
            return Ok(ClaimOutcome::Existing(ClaimResult {
                needs_spawn: matches!(run.execution, RunExecutionState::Prepared),
                run,
                projection_error: None,
            }));
        }
    }

    let existing_run = get_run(paths, &run_id)?;
    let run = match existing_run {
        Some(run) if !run.settlement.is_terminal() => run,
        Some(run) => {
            return Ok(ClaimOutcome::Existing(ClaimResult {
                needs_spawn: false,
                run,
                projection_error: None,
            }));
        }
        None => ScheduleRun {
            schema_version: schema_version(),
            run_id: run_id.clone(),
            task_id: control.task_id.clone(),
            scheduled_for,
            task_incarnation: control.incarnation.clone(),
            task_revision: control.revision,
            claim_revision: 1,
            execution_config: request.execution_config.clone(),
            session_id: request.session_id.clone(),
            turn_id: request.turn_id.clone(),
            trigger: match &request.trigger {
                ClaimTrigger::Automatic => RunTrigger::Automatic,
                ClaimTrigger::Manual { request_id } => RunTrigger::Manual {
                    request_id: request_id.clone(),
                },
            },
            execution: RunExecutionState::Prepared,
            delivery: RunDeliveryState::Pending,
            settlement: SettlementState::Prepared,
            output: None,
            output_path: None,
            output_digest: None,
            terminal_reason: None,
            created_at: now,
            updated_at: now,
        },
    };

    // 1. Persist the run before any spawn can happen.
    save_run_locked(paths, &run)?;

    // 2. Persist the control claim reference.
    control.active_run_id = Some(run.run_id.clone());
    control.active_claim_revision = Some(run.claim_revision);
    control.task.active_run_id = Some(run.run_id.clone());
    control.task.last_status = Some("running".to_string());
    control.updated_at = now_rfc3339();
    save_control_locked(paths, &control)?;

    // 3. Project the canonical map. A failure here does not revoke the claim:
    // the control record already references the run, so recovery repairs it.
    let mut projection_error = None;
    tasks.insert(control.task_id.clone(), control.task.clone());
    if let Err(err) = save_map_locked(paths, &tasks) {
        projection_error = Some(err.to_string());
    }
    Ok(ClaimOutcome::Claimed(ClaimResult {
        run,
        needs_spawn: true,
        projection_error,
    }))
}

fn advance_past_settled_locked(
    paths: &BeamPaths,
    control: &mut ScheduleControl,
    now: DateTime<Utc>,
) -> Result<(), ScheduleStoreError> {
    match control.task.parsed.kind {
        ParsedScheduleKind::Once => {
            control.task.enabled = false;
            control.task.next_run_at = None;
        }
        ParsedScheduleKind::Interval => {
            if let Some(minutes) = control.task.parsed.minutes {
                control.task.next_run_at = Some(
                    (now + chrono::Duration::minutes(minutes as i64))
                        .to_rfc3339_opts(SecondsFormat::Millis, true),
                );
            }
        }
        ParsedScheduleKind::Cron => {
            let expr = control.task.parsed.expr.as_deref().ok_or_else(|| {
                ScheduleStoreError::InvalidInput("cron schedule is missing parsed.expr".to_string())
            })?;
            control.task.next_run_at = Some(
                crate::schedule_cron::next_utc_occurrence_rfc3339(expr, now)
                    .map_err(ScheduleStoreError::InvalidInput)?,
            );
        }
    }
    control.updated_at = now_rfc3339();
    save_control_locked(paths, control)?;
    let mut tasks = load_tasks_locked(paths)?;
    if control.deleted {
        tasks.remove(&control.task_id);
    } else {
        tasks.insert(control.task_id.clone(), control.task.clone());
    }
    save_map_locked(paths, &tasks)
}

/// Mark a claimed run as spawned. Returns false when another actor already
/// moved the run forward or the claim is stale.
pub fn mark_run_spawned(
    paths: &BeamPaths,
    run_id: &str,
    claim_revision: u64,
) -> Result<bool, ScheduleStoreError> {
    let _guard = lock_schedule_store();
    let Some(mut run) = get_run(paths, run_id)? else {
        return Ok(false);
    };
    if run.claim_revision != claim_revision
        || !matches!(run.execution, RunExecutionState::Prepared)
        || run.settlement.is_terminal()
    {
        return Ok(false);
    }
    let Some(control) = load_control_locked(paths, &run.task_id)? else {
        return Ok(false);
    };
    if control.deleted
        || control.incarnation != run.task_incarnation
        || control.active_run_id.as_deref() != Some(run_id)
        || control.active_claim_revision != Some(claim_revision)
    {
        // An orphan Prepared run must never spawn.
        return Ok(false);
    }
    run.execution = RunExecutionState::Spawned;
    run.settlement = SettlementState::Claimed;
    run.updated_at = Utc::now();
    save_run_locked(paths, &run)?;
    Ok(true)
}

/// Settle one run if it is still the current claim. Duplicate, old-claim and
/// old-incarnation events are no-ops. Unknown outcomes retain ownership.
#[cfg(test)]
#[path = "schedule_run_store_tests.rs"]
mod tests;
