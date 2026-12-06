use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::session::SessionScope;

/// Authoritative record for one input turn. Session `quote_*` and
/// `current_turn_id` fields remain UI/workflow projections.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TurnRecord {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub session_id: String,
    pub turn_id: String,
    pub origin: TurnOrigin,
    pub reply: TurnReplyContext,
    pub dispatch: DispatchState,
    #[serde(default)]
    pub input_generation: u64,
    #[serde(default)]
    pub transcript_binding: Option<TranscriptBinding>,
    #[serde(default)]
    pub execution: TurnExecutionState,
    /// Attributed adapter output or the explicit final declaration that made
    /// this turn terminal. Kept separate from delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_output: Option<String>,
    #[serde(default)]
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnOrigin {
    Lark,
    LocalApi,
    InitialPrompt,
    Schedule,
    LocalTerminal,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DispatchState {
    Prepared,
    Submitted,
    SubmitUnknown { reason: Option<String> },
    SubmitFailed { reason: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TurnExecutionState {
    #[default]
    Running,
    OutputReady,
    Failed {
        reason: String,
    },
    Cancelled,
    Unknown {
        reason: Option<String>,
    },
}

/// Reply routing frozen when the input turn begins. Later messages may update
/// the session projections, but this context never changes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TurnReplyContext {
    pub lark_app_id: String,
    pub chat_id: String,
    #[serde(default)]
    pub root_message_id: Option<String>,
    #[serde(default)]
    pub quote_message_id: Option<String>,
    #[serde(default)]
    pub sender_open_id: Option<String>,
    #[serde(default)]
    pub owner_fallback_open_id: Option<String>,
    #[serde(default)]
    pub scope: SessionScope,
    #[serde(default)]
    pub chat_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TranscriptBinding {
    /// Stable provider/transcript source key (for example a history entry id).
    pub source_key: String,
    #[serde(default)]
    pub position: Option<u64>,
    #[serde(default)]
    pub detail: Option<String>,
}

impl TurnRecord {
    pub fn new(
        session_id: impl Into<String>,
        turn_id: impl Into<String>,
        origin: TurnOrigin,
        reply: TurnReplyContext,
    ) -> Self {
        let now = Utc::now();
        Self {
            schema_version: default_schema_version(),
            session_id: session_id.into(),
            turn_id: turn_id.into(),
            origin,
            reply,
            dispatch: DispatchState::Prepared,
            input_generation: 0,
            transcript_binding: None,
            execution: TurnExecutionState::Running,
            execution_output: None,
            created_at: now,
            updated_at: now,
        }
    }

    pub fn set_dispatch(&mut self, dispatch: DispatchState) {
        self.dispatch = dispatch;
        self.updated_at = Utc::now();
    }

    pub fn set_execution(&mut self, execution: TurnExecutionState) {
        self.execution = execution;
        self.updated_at = Utc::now();
    }
}

/// Immutable per-turn send context.
///
/// This is the shape accepted by `beam send --turn-context-file` and by the
/// `turn_context` field of [`crate::FinalOutputRequest`]. It intentionally
/// contains only identity plus the frozen reply context; the daemon still
/// loads the authoritative [`TurnRecord`] before delivering.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TurnContext {
    pub session_id: String,
    pub turn_id: String,
    pub reply: TurnReplyContext,
}

impl TurnContext {
    pub fn from_record(record: &TurnRecord) -> Self {
        Self {
            session_id: record.session_id.clone(),
            turn_id: record.turn_id.clone(),
            reply: record.reply.clone(),
        }
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if self.session_id.trim().is_empty() {
            anyhow::bail!("turn context session_id must not be empty");
        }
        if self.turn_id.trim().is_empty() {
            anyhow::bail!("turn context turn_id must not be empty");
        }
        if self.reply.lark_app_id.trim().is_empty() {
            anyhow::bail!("turn context reply.lark_app_id must not be empty");
        }
        if self.reply.chat_id.trim().is_empty() {
            anyhow::bail!("turn context reply.chat_id must not be empty");
        }
        Ok(())
    }
}

fn default_schema_version() -> u32 {
    1
}
