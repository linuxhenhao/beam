use serde::{Deserialize, Serialize};

use crate::{
    backend_kind::BackendKind, config::ScreenAnalyzerConfig, session::AdoptedFrom, turn::TurnOrigin,
};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DisplayMode {
    Hidden,
    Screenshot,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ScreenStatus {
    Starting,
    Working,
    Idle,
    Analyzing,
    Limited,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CliUsageLimitKind {
    Usage,
    Rate,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CliUsageLimitState {
    pub limited: bool,
    pub kind: CliUsageLimitKind,
    pub retry_at_ms: u64,
    pub retry_label: String,
    pub retry_ready: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TermActionKey {
    Esc,
    CtrlC,
    Tab,
    Enter,
    Space,
    Up,
    Down,
    Left,
    Right,
    HalfPageUp,
    HalfPageDown,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TuiPromptOption {
    #[serde(default)]
    pub label: Option<String>,
    pub text: String,
    pub selected: bool,
    #[serde(rename = "type", default)]
    pub option_type: Option<String>,
    #[serde(default)]
    pub keys: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FinalOutputKind {
    Bridge,
    LocalTurn,
    LocalTurnHeadless,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct InitConfig {
    pub session_id: String,
    pub title: String,
    pub chat_id: String,
    pub root_message_id: String,
    pub working_dir: String,
    pub cli_id: String,
    pub cli_bin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup_slice: Option<String>,
    #[serde(default)]
    pub cli_args: Vec<String>,
    pub prompt: String,
    #[serde(default)]
    pub resume: bool,
    #[serde(default)]
    pub cli_session_id: Option<String>,
    pub lark_app_id: String,
    pub lark_app_secret: String,
    #[serde(default)]
    pub prompt_turn_id: Option<String>,
    #[serde(default)]
    pub owner_open_id: Option<String>,
    #[serde(default)]
    pub adopted_from: Option<AdoptedFrom>,
    #[serde(default)]
    pub adopt_restored_from_metadata: bool,
    #[serde(default)]
    pub screen_analyzer: ScreenAnalyzerConfig,
    #[serde(default)]
    pub initial_prompt: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub locale: Option<String>,
    #[serde(default)]
    pub bot_name: Option<String>,
    #[serde(default)]
    pub bot_open_id: Option<String>,
    #[serde(default)]
    pub resume_session_id: Option<String>,
    #[serde(default)]
    pub disable_cli_bypass: bool,
    /// Terminal backend selected for this session (daemon default, bot
    /// override, or the adopted candidate's backend).
    #[serde(default)]
    pub backend_kind: BackendKind,
    #[serde(default)]
    pub herdr_session: Option<String>,
    #[serde(default)]
    pub herdr_workspace_id: Option<String>,
    #[serde(default)]
    pub herdr_pane_id: Option<String>,
    /// Worker generation reserved by the daemon before spawn. Every event the
    /// worker emits is wrapped with this value.
    #[serde(default)]
    pub worker_generation: u64,
    /// Frozen strict-attribution gate copied from the session at spawn time.
    /// When true, unattributed adapter output is diagnostic-only.
    #[serde(default)]
    pub strict_turn_attribution: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DaemonToWorker {
    Init(Box<InitConfig>),
    Message {
        content: String,
        turn_id: String,
        /// Originating turn class, used by adapters that bind input
        /// occurrences. Older daemons omit it.
        #[serde(default = "default_turn_origin")]
        origin: TurnOrigin,
    },
    RawInput {
        content: String,
        turn_id: String,
    },
    Close,
    Restart,
    SetDisplayMode {
        mode: DisplayMode,
    },
    TermAction {
        key: TermActionKey,
    },
    SpecialKeys {
        keys: Vec<String>,
    },
    TuiKeys {
        keys: Vec<String>,
        is_final: bool,
    },
    TuiTextInput {
        keys: Vec<String>,
        text: String,
    },
    RefreshScreen,
    SetTranscriptSource {
        cli_session_id: String,
    },
}

fn default_turn_origin() -> TurnOrigin {
    TurnOrigin::LocalApi
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerToDaemon {
    Ready {
        zellij_session: String,
        #[serde(default)]
        backend_kind: BackendKind,
        #[serde(default)]
        herdr_workspace_id: Option<String>,
        #[serde(default)]
        herdr_pane_id: Option<String>,
    },
    PromptReady,
    ScreenUpdate {
        content: String,
        status: ScreenStatus,
        #[serde(default)]
        usage_limit: Option<CliUsageLimitState>,
    },
    ScreenshotUploaded {
        image_key: String,
        status: ScreenStatus,
        #[serde(default)]
        usage_limit: Option<CliUsageLimitState>,
        #[serde(default)]
        turn_id: Option<String>,
    },
    CliSessionId {
        cli_session_id: String,
    },
    CliExit {
        code: Option<i32>,
        signal: Option<String>,
    },
    TuiPrompt {
        description: String,
        options: Vec<TuiPromptOption>,
        #[serde(default)]
        multi_select: bool,
    },
    TuiPromptResolved {
        #[serde(default)]
        selected_text: Option<String>,
    },
    FinalOutput {
        content: String,
        turn_id: String,
        #[serde(default)]
        kind: Option<FinalOutputKind>,
        #[serde(default)]
        user_text: Option<String>,
    },
    AdoptPreamble {
        user_text: String,
        assistant_text: String,
    },
    UserNotify {
        message: String,
    },
    /// Periodic liveness signal from the worker (independent of the message
    /// loop). `processing_since_ms` is `Some(start_ms)` while the message
    /// loop is busy handling a daemon message, so the daemon can distinguish
    /// "worker dead" (no heartbeat) from "worker stuck on a message".
    Heartbeat {
        #[serde(default)]
        processing_since_ms: Option<u64>,
    },
    TranscriptChoices {
        candidates: Vec<TranscriptChoice>,
        turn_id: String,
    },
    Error {
        message: String,
    },
    /// Mux-pushed agent state (Herdr `events.subscribe` or `agent get`
    /// polling). Only `state == "blocked"` produces an attention side effect
    /// in the daemon; every other state is log/metric only. Deliberately a
    /// separate variant: `ScreenUpdate` only fires on hash/status/usage_limit
    /// changes and would drop `blocked` when the screen is unchanged.
    MuxAgentState {
        state: String,
        #[serde(default)]
        agent_name: Option<String>,
        pane_id: String,
        #[serde(default)]
        message: Option<String>,
    },
}

/// Envelope around every worker-to-daemon event. The generation is checked at
/// the daemon before admitting the payload; an event from a replaced worker is
/// dropped instead of mutating the replacement's session state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerEventEnvelope {
    pub generation: u64,
    pub payload: WorkerToDaemon,
}

/// A single transcript source candidate for disambiguation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TranscriptChoice {
    pub session_id: String,
    pub label: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_event_envelope_roundtrips_with_generation() {
        let envelope = WorkerEventEnvelope {
            generation: 17,
            payload: WorkerToDaemon::PromptReady,
        };
        let line = serde_json::to_string(&envelope).unwrap();
        let parsed: WorkerEventEnvelope = serde_json::from_str(&line).unwrap();
        assert_eq!(parsed, envelope);
    }
}
