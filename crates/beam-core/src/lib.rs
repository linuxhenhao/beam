pub mod api;
pub mod api_token;
pub mod ask;
pub mod backend_kind;
pub mod cli_specs;
pub mod config;
pub mod i18n;
pub mod ipc;
pub mod logging;
pub mod paths;
pub mod permissions;
pub mod persist;
pub mod schedule_cron;
pub mod schedule_parser;
pub mod schedule_run_store;
pub mod schedule_store;
pub mod session;
pub mod triggers;
pub mod turn;
pub mod turn_store;
pub mod workflow;
pub mod workflow_actions;
pub mod workflow_binding;
pub mod workflow_cold_scan;
pub mod workflow_definition;
pub mod workflow_orchestrator;
pub mod workflow_output;
pub mod workflow_projection;
pub mod workflow_resume;
pub mod workflow_run;
pub mod workflow_runtime;
pub mod workflow_sidecar;
pub mod workflow_snapshot;

/// Default terminal columns used by beam when creating zellij sessions
/// and for reset-to-default resize operations (reference: botmux 160×50).
pub const DEFAULT_TERMINAL_COLS: u16 = 160;

/// Default terminal rows used by beam when creating zellij sessions
/// and for reset-to-default resize operations.
pub const DEFAULT_TERMINAL_ROWS: u16 = 50;

pub use api::{
    ApiHealth, AttemptResumeEndResponse, AttemptResumeRequest, AttemptResumeStartResponse,
    AttentionRequest, BotSummary, CreateSessionRequest, DaemonOverview, DaemonRuntimeState,
    FinalOutputRequest, MentionTarget, ResponseKind, RestartSessionRequest, ResumeSessionRequest,
    SendResponse, SendSource, SessionGroup, SessionInputRequest, SessionLocateInfo, SessionSummary,
    TerminalInfo,
};
pub use ask::{AskOption, AskQuestion, AskRequest, AskResult, legacy_selected};
pub use backend_kind::BackendKind;
pub use cli_specs::{CLI_SPECS, CliSpec, cli_spec};
pub use config::{
    BotConfig, Config, CustomTrigger, DaemonConfig, HerdrConfig, LarkConfig, MessageQuotaConfig,
    OncallChatBinding, QuotaEntry, ScreenAnalyzerConfig, WebConfig,
};
pub use ipc::{
    CliUsageLimitKind, CliUsageLimitState, DaemonToWorker, DisplayMode, FinalOutputKind,
    InitConfig, ScreenStatus, TermActionKey, TranscriptChoice, TuiPromptOption,
    WorkerEventEnvelope, WorkerToDaemon,
};
pub use paths::BeamPaths;
pub use permissions::{
    TalkEvaluation, TalkReason, can_operate, evaluate_talk, get_owner_open_id, grant_restricted,
    is_owner,
};
pub use schedule_parser::{ParsedNaturalSchedule, parse_natural_schedule, parse_schedule};
pub use schedule_run_store::{
    ClaimBlocked, ClaimOutcome, ClaimRequest, ClaimResult, ClaimTrigger, FrozenExecutionConfig,
    RunDeliveryState, RunExecutionState, RunSettlement, RunTrigger, ScheduleControl, ScheduleRun,
    SettlementOutcome, SettlementState, automatic_run_id, claim_run, get_control, get_run,
    list_controls, manual_run_id, mark_run_spawned, reconcile_control_and_map, save_local_output,
    settle_run_if_current,
};
pub use schedule_store::{
    CreateTaskInput, LegacyImportInput, LegacyScheduleRecord, ParsedSchedule, ParsedScheduleKind,
    ScheduleChatType, ScheduleDeliver, ScheduleRepeat, ScheduleStoreError, ScheduleStoreInspection,
    ScheduleStoreShape, ScheduleTaskUpdate, ScheduledTask, append_output_log, create_task,
    get_task, import_legacy_task, inspect_schedule_store, list_tasks, mark_run, remove_task,
    update_task, validate_create_task_input,
};
pub use session::{
    AdoptedFrom, AgentAttention, ChatMode, PendingResponseCardState, Session, SessionScope,
    SessionStatus,
};
pub use triggers::{custom_trigger_rest, resolve_custom_trigger, resolve_trigger_message};
pub use turn::{
    DispatchState, TranscriptBinding, TurnContext, TurnExecutionState, TurnOrigin, TurnRecord,
    TurnReplyContext,
};
pub use turn_store::{
    read_turn_record, turn_record_path, turn_records_for_session, write_turn_record,
};
pub use workflow::{EventDraft, EventLog, WorkflowActor, WorkflowEventEnvelope};
pub use workflow_actions::{
    CompleteActivityCancelInput, CompleteNodeCancelInput, CompleteRunCancelInput, CreateWaitInput,
    DeliverCancelInput, ExpireWaitInput, RequestCancelInput, ResolveWaitInput, WaitKind,
    WaitOnTimeout, WaitResolution, complete_activity_cancel, complete_node_cancel,
    complete_run_cancel, create_wait, deliver_cancel, expire_wait, request_cancel, resolve_wait,
};
pub use workflow_binding::{
    BindingContext, BindingError, LoopContext, resolve_bindings, resolve_bound_string,
};
pub use workflow_cold_scan::{ColdScanStats, ColdWorkflowRun, scan_cold_workflow_runs};
pub use workflow_definition::{
    DecisionNode, HostExecutorNode, HumanGate, LoopNode, LoopOutputProjection, LoopTerminate,
    ParamDef, RetryPolicy, SubagentNode, WorkflowDefaults, WorkflowDefinition, WorkflowNode,
    parse_workflow_definition,
};
pub use workflow_orchestrator::{OrchestratorAction, decide_next_actions, topological_order};
pub use workflow_output::{
    WORKFLOW_OUTPUT_BEGIN, WORKFLOW_OUTPUT_END, parse_workflow_output,
    with_workflow_output_protocol,
};
pub use workflow_projection::{
    EventWindow, EventWindowOpts, event_seq_from_id, infer_run_status, read_event_window,
    read_run_events_pure,
};
pub use workflow_resume::{
    PriorReconcileRecoveryOutcome, ScheduleResumeOutcome, ScheduleResumeResult,
    recover_prior_reconcile_result, resume_schedule_dangling_effects,
};
pub use workflow_run::{
    BootstrapWorkflowRunInput, RunChatBinding, WorkflowOutputRef, WorkflowRunBootstrap,
    bootstrap_workflow_run, mint_workflow_run_id, normalize_workflow_params,
};
pub use workflow_runtime::{
    HostExecutorPrepareResult, RecoveryResult, RunLoopResult, RunLoopStopReason, RunTickResult,
    WorkflowDispatchOutcome, WorkflowDispatchRun, WorkflowDispatchSession, WorkflowExecutionHooks,
    WorkflowRuntimeContext, complete_node_failed, complete_node_succeeded, complete_run_failed,
    complete_run_succeeded, derive_workflow_idempotency_key, dispatch_gate, dispatch_work,
    finish_loop, finish_loop_iteration, get_host_executor_provider_meta, run_loop, run_tick,
    start_loop, start_loop_iteration,
};
pub use workflow_sidecar::{load_effect_input_sidecar, write_effect_input_sidecar};
pub use workflow_snapshot::{
    ActivityState, ActivityStatus, AttemptIODTO, AttemptState, AttemptTerminalDTO, BlobPreviewDTO,
    BotSnapshot, CancelIntent, DanglingSnapshot, EffectAttemptedState, LoopIterationState,
    LoopIterationStatus, LoopSnapshotDTO, LoopState, LoopStatus, NodeState, NodeStatus,
    ReconcileResultState, RunSnapshotDTO, RunState, RunStatus, WaitResolutionState, WaitState,
    read_run_snapshot,
};
