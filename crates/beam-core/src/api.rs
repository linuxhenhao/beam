use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    ipc::{CliUsageLimitState, ScreenStatus},
    session::{AdoptedFrom, AgentAttention, PendingResponseCardState, Session, SessionStatus},
    turn::TurnContext,
};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApiHealth {
    pub status: String,
    pub pid: u32,
    pub started_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DaemonRuntimeState {
    pub pid: u32,
    pub api_addr: String,
    pub started_at: DateTime<Utc>,
    pub log_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CreateSessionRequest {
    pub title: String,
    pub cli_id: String,
    pub cli_bin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup_slice: Option<String>,
    #[serde(default)]
    pub cli_args: Vec<String>,
    pub working_dir: String,
    #[serde(default)]
    pub prompt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionInputRequest {
    pub content: String,
    #[serde(default)]
    pub raw: bool,
}

/// A mention target: an open_id with an optional human-readable name.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MentionTarget {
    pub open_id: String,
    #[serde(default)]
    pub name: Option<String>,
}

/// What a structured `beam send` claims about the model response.
///
/// `Final` declares the response complete; `Progress`/`Auxiliary` are visible
/// side messages that must not occupy the final publication slot. Omitting the
/// field keeps the legacy unbound send behavior.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResponseKind {
    Progress,
    Final,
    Auxiliary,
}

impl ResponseKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Progress => "progress",
            Self::Final => "final",
            Self::Auxiliary => "auxiliary",
        }
    }
}

impl std::str::FromStr for ResponseKind {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "progress" => Ok(Self::Progress),
            "final" => Ok(Self::Final),
            "auxiliary" => Ok(Self::Auxiliary),
            other => Err(format!(
                "invalid response kind \"{other}\": must be progress|final|auxiliary"
            )),
        }
    }
}

/// How the daemon resolved the send's turn identity.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SendSource {
    /// The request named a turn (directly or through an immutable context) and
    /// the authoritative turn record was loaded.
    ExplicitTurn,
    /// A verified adapter/tool/hook binding supplied the turn identity.
    NativeVerified,
    /// No reliable turn identity was available; the legacy session projection
    /// was used.
    LegacyUnbound,
}

impl SendSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ExplicitTurn => "explicit_turn",
            Self::NativeVerified => "native_verified",
            Self::LegacyUnbound => "legacy_unbound",
        }
    }
}

/// Result of a structured send. Delivery is synchronous, so `status` is
/// `delivered`, `partial`, `accepted` (legacy path), or `noop` (local session).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SendResponse {
    pub publication_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub status: String,
    pub source: SendSource,
    #[serde(default)]
    pub message_ids: Vec<String>,
    #[serde(default)]
    pub attachment_errors: Vec<String>,
}

/// Structured request for beam send.
///
/// Only `content` is required; all other fields are optional with sensible defaults,
/// providing backward compatibility with old `{ "content": "..." }` JSON payloads.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FinalOutputRequest {
    pub content: String,

    // ---- explicit turn / response kind (PR4) ----
    /// Explicit authoritative turn id (`--turn-id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// Path to an immutable turn context file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_context_file: Option<String>,
    /// Inline immutable turn context (the CLI expands `--turn-context-file`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_context: Option<TurnContext>,
    /// Whether this send is progress, the final answer, or auxiliary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_kind: Option<ResponseKind>,
    /// Stable operation id echoed in the response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_id: Option<String>,

    // ---- mention / attention policy ----
    /// Explicit mention targets (--mention <open_id[:name]>, repeatable).
    #[serde(default)]
    pub mentions: Vec<MentionTarget>,
    /// Mention the sender who triggered the session (--mention-back).
    #[serde(default)]
    pub mention_back: bool,
    /// Suppress all @-mentions in body and footer (--no-mention).
    #[serde(default)]
    pub no_mention: bool,

    // ---- media attachments ----
    /// Local file paths to upload and send as file messages (--files / --file, repeatable).
    #[serde(default)]
    pub files: Vec<String>,
    /// Local image paths to upload and inline in an interactive card (--images / --image, repeatable).
    #[serde(default)]
    pub images: Vec<String>,

    // ---- targeting / quoting ----
    /// Force a top-level chat message instead of a reply (--top-level).
    #[serde(default)]
    pub top_level: bool,
    /// Override target chat (--chat-id <oc_xxx>).
    #[serde(default)]
    pub chat_id: Option<String>,
    /// Send into a specific thread (--into <message_id>).
    #[serde(default)]
    pub into: Option<String>,
    /// Explicit quote target (--quote <message_id>).
    #[serde(default)]
    pub quote: Option<String>,
    /// Disable automatic quoting (--no-quote).
    #[serde(default)]
    pub no_quote: bool,

    // ---- voice ----
    /// Request TTS/voice delivery (--voice).
    #[serde(default)]
    pub voice: bool,

    // ---- attention (workflow) ----
    /// Requesting attention with a specific kind (--attention[=kind]).
    /// Valid: authz | decision | blocked | help. Default: blocked.
    #[serde(default)]
    pub attention: Option<String>,

    // ---- compat flags ----
    /// No-op (--card).
    #[serde(default)]
    pub card: bool,
    /// No-op (--text).
    #[serde(default)]
    pub text: bool,
    /// Passthrough (--anyway).
    #[serde(default)]
    pub anyway: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RestartSessionRequest {
    #[serde(default)]
    pub prompt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResumeSessionRequest {
    #[serde(default)]
    pub prompt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AttemptResumeRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AttemptResumeStartResponse {
    pub ok: bool,
    pub resume_id: String,
    pub run_id: String,
    pub activity_id: String,
    pub attempt_id: String,
    pub session_id: String,
    pub original_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cli_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub already_running: bool,
    pub started_at: u64,
    pub log_path: String,
    pub sidecar_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AttemptResumeEndResponse {
    pub ok: bool,
    pub resume_id: String,
    pub status: String,
    pub close_reason: String,
    pub closed_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TerminalInfo {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionSummary {
    pub session_id: String,
    pub title: String,
    pub status: SessionStatus,
    pub chat_type: Option<String>,
    pub quote_target_id: Option<String>,
    pub cli_id: Option<String>,
    pub cli_bin: Option<String>,
    pub cli_args: Vec<String>,
    pub working_dir: Option<String>,
    pub worker_pid: Option<u32>,
    pub terminal_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_token: Option<String>,
    pub created_at: DateTime<Utc>,
    pub stream_card_nonce: Option<String>,
    pub current_screen: Option<String>,
    pub last_screen_status: Option<ScreenStatus>,
    pub usage_limit: Option<CliUsageLimitState>,
    pub current_image_key: Option<String>,
    pub tui_prompt_card_id: Option<String>,
    pub tui_prompt_options: Vec<crate::ipc::TuiPromptOption>,
    pub tui_prompt_multi_select: Option<bool>,
    pub tui_toggled_indices: Vec<usize>,
    pub pending_response_card_id: Option<String>,
    pub pending_response_card_state: Option<PendingResponseCardState>,
    pub last_patched_response_card_id: Option<String>,
    pub last_final_output_turn_id: Option<String>,
    pub last_final_output: Option<String>,
    pub adopted_from: Option<AdoptedFrom>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_attention: Option<AgentAttention>,
    /// Daemon-side liveness verdict from the worker heartbeat watchdog:
    /// true when the worker stopped heartbeating while the session is active.
    #[serde(default)]
    pub worker_unresponsive: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BotSummary {
    pub lark_app_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub cli_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub allowed_users: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub allowed_chat_groups: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub oncall_chats: Vec<String>,
    pub private_card: bool,
    pub active_sessions: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionGroup {
    pub chat_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub sessions: Vec<SessionSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DaemonOverview {
    pub pid: u32,
    pub started_at: DateTime<Utc>,
    pub session_count: usize,
    pub active_session_count: usize,
    pub closed_session_count: usize,
    pub bot_count: usize,
    pub worker_count: usize,
    pub config_path: String,
    pub data_dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionLocateInfo {
    pub session_id: String,
    pub terminal_url: Option<String>,
    pub worker_pid: Option<u32>,
}

impl From<&Session> for SessionSummary {
    fn from(value: &Session) -> Self {
        Self {
            session_id: value.session_id.clone(),
            title: value.title.clone(),
            status: value.status,
            chat_type: value.chat_type.clone(),
            quote_target_id: value.quote_target_id.clone(),
            cli_id: value.cli_id.clone(),
            cli_bin: value.cli_bin.clone(),
            cli_args: value.cli_args.clone(),
            working_dir: value.working_dir.clone(),
            worker_pid: value.worker_pid,
            terminal_url: value.terminal_url.clone(),
            read_only_token: None,
            write_token: None,
            created_at: value.created_at,
            stream_card_nonce: value.stream_card_nonce.clone(),
            current_screen: value.current_screen.clone(),
            last_screen_status: value.last_screen_status,
            usage_limit: value.usage_limit.clone(),
            current_image_key: value.current_image_key.clone(),
            tui_prompt_card_id: value.tui_prompt_card_id.clone(),
            tui_prompt_options: value.tui_prompt_options.clone(),
            tui_prompt_multi_select: value.tui_prompt_multi_select,
            tui_toggled_indices: value.tui_toggled_indices.clone(),
            pending_response_card_id: value.pending_response_card_id.clone(),
            pending_response_card_state: value.pending_response_card_state,
            last_patched_response_card_id: value.last_patched_response_card_id.clone(),
            last_final_output_turn_id: value.last_final_output_turn_id.clone(),
            last_final_output: value.last_final_output.clone(),
            adopted_from: value.adopted_from.clone(),
            agent_attention: value.agent_attention.clone(),
            worker_unresponsive: false,
        }
    }
}

/// Request body for `POST /api/attention` — aligned with botmux parity.
/// Accepts both camelCase (sessionId) and snake_case (session_id).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AttentionRequest {
    #[serde(alias = "sessionId")]
    pub session_id: String,
    pub kind: String,
    pub reason: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::SessionScope;
    use crate::turn::{TurnOrigin, TurnRecord, TurnReplyContext};

    #[test]
    fn legacy_final_output_request_parses_without_new_fields() {
        let req: FinalOutputRequest =
            serde_json::from_str(r#"{"content":"hello"}"#).expect("legacy payload");
        assert_eq!(req.content, "hello");
        assert_eq!(req.turn_id, None);
        assert_eq!(req.turn_context_file, None);
        assert_eq!(req.turn_context, None);
        assert_eq!(req.response_kind, None);
        assert_eq!(req.publication_id, None);
    }

    #[test]
    fn explicit_send_fields_roundtrip() {
        let record = TurnRecord::new(
            "session-1",
            "turn-1",
            TurnOrigin::Lark,
            TurnReplyContext {
                lark_app_id: "app".to_string(),
                chat_id: "chat".to_string(),
                root_message_id: Some("root".to_string()),
                quote_message_id: Some("quote".to_string()),
                sender_open_id: Some("ou_sender".to_string()),
                owner_fallback_open_id: Some("ou_owner".to_string()),
                scope: SessionScope::Chat,
                chat_type: Some("group".to_string()),
            },
        );
        let req = FinalOutputRequest {
            content: "done".to_string(),
            turn_id: Some("turn-1".to_string()),
            turn_context_file: Some("/tmp/turn.json".to_string()),
            turn_context: Some(TurnContext::from_record(&record)),
            response_kind: Some(ResponseKind::Final),
            publication_id: Some("pub-1".to_string()),
            mentions: Vec::new(),
            mention_back: true,
            no_mention: false,
            files: Vec::new(),
            images: Vec::new(),
            top_level: false,
            chat_id: None,
            into: None,
            quote: None,
            no_quote: false,
            voice: false,
            attention: None,
            card: false,
            text: false,
            anyway: false,
        };
        let json = serde_json::to_string(&req).expect("serialize");
        let back: FinalOutputRequest = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back, req);
    }

    #[test]
    fn response_kind_parses_known_values_and_rejects_unknown() {
        assert_eq!(
            "progress".parse::<ResponseKind>().unwrap(),
            ResponseKind::Progress
        );
        assert_eq!(
            "FINAL".parse::<ResponseKind>().unwrap(),
            ResponseKind::Final
        );
        assert_eq!(
            "auxiliary".parse::<ResponseKind>().unwrap(),
            ResponseKind::Auxiliary
        );
        let err = "verbose".parse::<ResponseKind>().unwrap_err();
        assert!(err.contains("progress|final|auxiliary"));
    }

    #[test]
    fn response_kind_uses_snake_case_json() {
        assert_eq!(
            serde_json::to_string(&ResponseKind::Auxiliary).unwrap(),
            "\"auxiliary\""
        );
    }
}
