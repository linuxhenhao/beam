//! Durable per-turn final publication ledger and checkpoint runner.
//!
//! One ledger file lives at `state/turn-deliveries/<session>/<turn>.json`.
//! Each turn has at most one final publication slot; explicit finals and the
//! worker's automatic final contend for that slot through the same durable
//! claim. Progress/auxiliary publications are recorded but never occupy it.
//!
//! Every externally visible step moves Prepared -> InFlight before the request
//! and -> Confirmed after the receipt is persisted. A step left InFlight by a
//! crash is an unknown provider outcome and is never blindly resent.

use std::sync::OnceLock;

use beam_core::{FinalOutputKind, ResponseKind, TurnReplyContext};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex as AsyncMutex;

use crate::*;

pub(crate) const OP_UPLOAD_IMAGE: &str = "upload_image";
pub(crate) const OP_UPLOAD_FILE: &str = "upload_file";
pub(crate) const OP_SEND_FILE: &str = "send_file";
pub(crate) const OP_PATCH_CARD: &str = "patch_card";
pub(crate) const OP_REPLY_CARD: &str = "reply_card";
pub(crate) const OP_SEND_TEXT: &str = "send_text";

fn ledger_mutex() -> &'static AsyncMutex<()> {
    static MUTEX: OnceLock<AsyncMutex<()>> = OnceLock::new();
    MUTEX.get_or_init(|| AsyncMutex::new(()))
}

fn ledger_schema_version() -> u32 {
    1
}

pub(crate) fn turn_reply_context_from_session(session: &Session) -> TurnReplyContext {
    TurnReplyContext {
        lark_app_id: session.lark_app_id.clone(),
        chat_id: session.chat_id.clone(),
        root_message_id: (!session.root_message_id.is_empty())
            .then(|| session.root_message_id.clone()),
        quote_message_id: session.quote_target_id.clone(),
        sender_open_id: session.quote_target_sender_open_id.clone(),
        owner_fallback_open_id: session.owner_open_id.clone(),
        scope: session.scope,
        chat_type: session.chat_type.clone(),
    }
}

pub(crate) fn turn_reply_context_from_send_context(
    context: &ResolvedSendContext,
) -> TurnReplyContext {
    TurnReplyContext {
        lark_app_id: context.lark_app_id.clone(),
        chat_id: context.chat_id.clone(),
        root_message_id: context.root_message_id.clone(),
        quote_message_id: context.quote_message_id.clone(),
        sender_open_id: context.sender_open_id.clone(),
        owner_fallback_open_id: context.owner_fallback_open_id.clone(),
        scope: context.scope,
        chat_type: None,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DeliveryState {
    Prepared,
    InFlight,
    Confirmed { message_id: String },
    RetryableFailure { reason: String },
    Unknown { reason: String },
    Failed { reason: String },
}

impl DeliveryState {
    pub(crate) fn is_confirmed(&self) -> bool {
        matches!(self, Self::Confirmed { .. })
    }

    pub(crate) fn is_settled_without_delivery(&self) -> bool {
        matches!(self, Self::Unknown { .. } | Self::Failed { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DeliveryStep {
    pub(crate) operation: String,
    #[serde(default)]
    pub(crate) provider_request_id: Option<String>,
    #[serde(default)]
    pub(crate) payload_digest: String,
    #[serde(default)]
    pub(crate) media_path: Option<String>,
    #[serde(default)]
    pub(crate) media_digest: Option<String>,
    #[serde(default)]
    pub(crate) resource_id: Option<String>,
    #[serde(default)]
    pub(crate) message_id: Option<String>,
    #[serde(default)]
    pub(crate) attempt: u32,
    /// Index into `Publication::attachments` for a step that consumes another
    /// step's result (a file send consumes its upload's `file_key`).
    #[serde(default)]
    pub(crate) depends_on: Option<usize>,
    pub(crate) state: DeliveryState,
}

impl DeliveryStep {
    fn prepared(operation: &str) -> Self {
        Self {
            operation: operation.to_string(),
            provider_request_id: None,
            payload_digest: String::new(),
            media_path: None,
            media_digest: None,
            resource_id: None,
            message_id: None,
            attempt: 0,
            depends_on: None,
            state: DeliveryState::Prepared,
        }
    }

    fn with_media(mut self, path: &str, digest: Option<String>) -> Self {
        self.media_path = Some(path.to_string());
        self.media_digest = digest.clone();
        self.payload_digest = digest.unwrap_or_default();
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub(crate) struct DeliveryTarget {
    pub(crate) chat_id: String,
    #[serde(default)]
    pub(crate) target_message_id: Option<String>,
    #[serde(default)]
    pub(crate) reply_in_thread: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Publication {
    pub(crate) publication_id: String,
    pub(crate) response_kind: ResponseKind,
    pub(crate) request_digest: String,
    pub(crate) reply_context: TurnReplyContext,
    /// Content used to render the delivered card (post-mention for explicit
    /// sends) so recovery reproduces the same payload.
    pub(crate) content: String,
    /// Content projected into `last_final_output` for compatibility.
    #[serde(default)]
    pub(crate) projection_content: String,
    #[serde(default)]
    pub(crate) user_text: Option<String>,
    #[serde(default)]
    pub(crate) kind: Option<FinalOutputKind>,
    #[serde(default)]
    pub(crate) cli_label: Option<String>,
    #[serde(default)]
    pub(crate) footer_recipient: Option<String>,
    pub(crate) target: DeliveryTarget,
    #[serde(default)]
    pub(crate) pending_card_id: Option<String>,
    pub(crate) main: DeliveryStep,
    #[serde(default)]
    pub(crate) attachments: Vec<DeliveryStep>,
    #[serde(default)]
    pub(crate) execution_output_ref: Option<String>,
    #[serde(default)]
    pub(crate) created_at: DateTime<Utc>,
    #[serde(default)]
    pub(crate) updated_at: DateTime<Utc>,
}

impl Publication {
    pub(crate) fn message_ids(&self) -> Vec<String> {
        let mut ids = Vec::new();
        if let DeliveryState::Confirmed { message_id } = &self.main.state
            && !message_id.is_empty()
        {
            ids.push(message_id.clone());
        }
        for step in &self.attachments {
            if let DeliveryState::Confirmed { message_id } = &step.state
                && !message_id.is_empty()
                && step.operation == OP_SEND_FILE
            {
                ids.push(message_id.clone());
            }
        }
        ids
    }

    pub(crate) fn has_retryable_steps(&self) -> bool {
        matches!(self.main.state, DeliveryState::RetryableFailure { .. })
            || self
                .attachments
                .iter()
                .any(|step| matches!(step.state, DeliveryState::RetryableFailure { .. }))
    }

    pub(crate) fn has_attachment_errors(&self) -> bool {
        self.attachments.iter().any(|step| {
            matches!(
                step.state,
                DeliveryState::RetryableFailure { .. }
                    | DeliveryState::Unknown { .. }
                    | DeliveryState::Failed { .. }
            )
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TurnDeliveryLedger {
    #[serde(default = "ledger_schema_version")]
    pub(crate) schema_version: u32,
    pub(crate) session_id: String,
    pub(crate) turn_id: String,
    #[serde(default)]
    pub(crate) lark_app_id: String,
    #[serde(default)]
    pub(crate) final_publication_id: Option<String>,
    #[serde(default)]
    pub(crate) publications: Vec<Publication>,
    #[serde(default)]
    pub(crate) updated_at: DateTime<Utc>,
}

impl TurnDeliveryLedger {
    fn new(session_id: &str, turn_id: &str) -> Self {
        Self {
            schema_version: ledger_schema_version(),
            session_id: session_id.to_string(),
            turn_id: turn_id.to_string(),
            lark_app_id: String::new(),
            final_publication_id: None,
            publications: Vec::new(),
            updated_at: Utc::now(),
        }
    }

    pub(crate) fn publication(&self, publication_id: &str) -> Option<&Publication> {
        self.publications
            .iter()
            .find(|publication| publication.publication_id == publication_id)
    }

    pub(crate) fn final_publication(&self) -> Option<&Publication> {
        self.final_publication_id
            .as_deref()
            .and_then(|id| self.publication(id))
    }

    fn publication_mut(&mut self, publication_id: &str) -> Option<&mut Publication> {
        self.publications
            .iter_mut()
            .find(|publication| publication.publication_id == publication_id)
    }

    fn step_mut(&mut self, publication_id: &str, step: StepRef) -> Option<&mut DeliveryStep> {
        let publication = self.publication_mut(publication_id)?;
        match step {
            StepRef::Main => Some(&mut publication.main),
            StepRef::Attachment(index) => publication.attachments.get_mut(index),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum StepRef {
    Main,
    Attachment(usize),
}

/// Result of claiming a publication id/operation.
#[derive(Debug, Clone)]
pub(crate) enum ClaimOutcome {
    New(Publication),
    /// The same publication (or an equivalent final request) already exists.
    Existing(Publication),
    /// Another final publication owns this turn's single final slot.
    FinalSlotOccupied {
        publication_id: String,
    },
}

impl ClaimOutcome {
    pub(crate) fn publication(&self) -> Option<&Publication> {
        match self {
            Self::New(publication) | Self::Existing(publication) => Some(publication),
            Self::FinalSlotOccupied { .. } => None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PublicationSpec {
    pub(crate) lark_app_id: String,
    pub(crate) publication_id: String,
    pub(crate) response_kind: ResponseKind,
    pub(crate) reply_context: TurnReplyContext,
    pub(crate) content: String,
    pub(crate) projection_content: String,
    pub(crate) user_text: Option<String>,
    pub(crate) kind: Option<FinalOutputKind>,
    pub(crate) cli_label: Option<String>,
    pub(crate) footer_recipient: Option<String>,
    pub(crate) target: DeliveryTarget,
    pub(crate) pending_card_id: Option<String>,
    pub(crate) images: Vec<String>,
    pub(crate) files: Vec<String>,
    pub(crate) execution_output_ref: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryStatus {
    Delivered,
    Partial,
    Retryable,
    Unknown,
    Failed,
    Skipped,
}

#[derive(Debug, Clone)]
pub(crate) struct DeliveryOutcome {
    pub(crate) status: DeliveryStatus,
    pub(crate) message_ids: Vec<String>,
    pub(crate) attachment_errors: Vec<String>,
    pub(crate) reason: Option<String>,
}

impl DeliveryOutcome {
    pub(crate) fn from_publication(publication: &Publication) -> Self {
        let main_confirmed = publication.main.state.is_confirmed();
        let status = if !main_confirmed {
            match &publication.main.state {
                DeliveryState::RetryableFailure { .. } => DeliveryStatus::Retryable,
                DeliveryState::Unknown { .. } => DeliveryStatus::Unknown,
                DeliveryState::Failed { .. } => DeliveryStatus::Failed,
                _ => DeliveryStatus::Retryable,
            }
        } else if publication.has_attachment_errors() {
            DeliveryStatus::Partial
        } else {
            DeliveryStatus::Delivered
        };
        let reason = match &publication.main.state {
            DeliveryState::RetryableFailure { reason }
            | DeliveryState::Unknown { reason }
            | DeliveryState::Failed { reason } => Some(reason.clone()),
            _ => None,
        };
        Self {
            status,
            message_ids: publication.message_ids(),
            attachment_errors: attachment_error_messages(publication),
            reason,
        }
    }
}

fn attachment_error_messages(publication: &Publication) -> Vec<String> {
    let mut errors = Vec::new();
    for step in &publication.attachments {
        let label = step
            .media_path
            .as_deref()
            .or(step.resource_id.as_deref())
            .unwrap_or(&step.operation);
        match &step.state {
            DeliveryState::RetryableFailure { reason } => {
                errors.push(format!("{}: {}", label, reason))
            }
            DeliveryState::Unknown { reason } => {
                errors.push(format!("{}: unknown: {}", label, reason))
            }
            DeliveryState::Failed { reason } => errors.push(format!("{}: {}", label, reason)),
            _ => {}
        }
    }
    errors
}

pub(crate) fn digest_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    format!("sha256:{}", lower_hex(digest.as_slice()))
}

pub(crate) fn digest_text(value: &str) -> String {
    digest_bytes(value.as_bytes())
}

fn lower_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

async fn media_digest(path: &str) -> Result<String> {
    let bytes = tokio::fs::read(path)
        .await
        .with_context(|| format!("failed to read attachment: {}", path))?;
    Ok(digest_bytes(&bytes))
}

pub(crate) async fn verify_media_step(step: &DeliveryStep) -> Result<()> {
    let Some(path) = step.media_path.as_deref() else {
        return Ok(());
    };
    let expected = step
        .media_digest
        .as_deref()
        .filter(|digest| !digest.is_empty())
        .with_context(|| format!("attachment manifest for {} has no recorded digest", path))?;
    let bytes = tokio::fs::read(path).await.with_context(|| {
        format!(
            "attachment {} disappeared after publication was prepared",
            path
        )
    })?;
    let actual = digest_bytes(&bytes);
    if actual != expected {
        anyhow::bail!(
            "attachment {} changed after publication was prepared (expected {}, found {})",
            path,
            expected,
            actual
        );
    }
    Ok(())
}

async fn prepare_attachment_steps(
    images: &[String],
    files: &[String],
) -> (Vec<DeliveryStep>, String) {
    let mut steps = Vec::new();
    let mut digest_input = String::new();
    for image in images {
        let digest = media_digest(image).await.ok();
        digest_input.push_str(&format!(
            "image\u{1f}{}\u{1f}{}\u{1e}",
            image,
            digest.as_deref().unwrap_or("<missing>")
        ));
        let step = DeliveryStep::prepared(OP_UPLOAD_IMAGE).with_media(image, digest);
        let step = match step.media_digest {
            Some(_) => step,
            None => DeliveryStep {
                state: DeliveryState::Failed {
                    reason: format!("failed to read image attachment: {}", image),
                },
                ..step
            },
        };
        steps.push(step);
    }
    for file in files {
        let digest = media_digest(file).await.ok();
        digest_input.push_str(&format!(
            "file\u{1f}{}\u{1f}{}\u{1e}",
            file,
            digest.as_deref().unwrap_or("<missing>")
        ));
        let upload_index = steps.len();
        let upload = DeliveryStep::prepared(OP_UPLOAD_FILE).with_media(file, digest);
        let upload = match upload.media_digest {
            Some(_) => upload,
            None => DeliveryStep {
                state: DeliveryState::Failed {
                    reason: format!("failed to read file attachment: {}", file),
                },
                ..upload
            },
        };
        steps.push(upload);
        let mut send = DeliveryStep::prepared(OP_SEND_FILE);
        send.depends_on = Some(upload_index);
        steps.push(send);
    }
    (steps, digest_input)
}

fn request_digest(spec: &PublicationSpec, attachment_digest: &str) -> String {
    let material = format!(
        "{}\u{1f}{}\u{1f}{}\u{1f}{:?}\u{1f}{}\u{1f}{:?}\u{1f}{:?}\u{1f}{:?}\u{1f}{:?}\u{1f}{}",
        spec.response_kind.as_str(),
        spec.content,
        spec.target.chat_id,
        spec.target.target_message_id,
        spec.target.reply_in_thread,
        spec.user_text,
        spec.kind,
        spec.footer_recipient,
        spec.cli_label,
        attachment_digest
    );
    digest_text(&material)
}

fn main_operation(spec: &PublicationSpec) -> (&'static str, Option<String>) {
    if let Some(card_id) = spec.pending_card_id.as_deref() {
        (OP_PATCH_CARD, Some(card_id.to_string()))
    } else if let Some(target) = spec.target.target_message_id.as_deref() {
        (OP_REPLY_CARD, Some(target.to_string()))
    } else {
        (OP_SEND_TEXT, Some(spec.target.chat_id.clone()))
    }
}

/// Claim a publication id for a turn. The read/modify/write is serialized both
/// in-process and (best effort) across processes with an advisory file lock.
pub(crate) async fn claim_publication(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
    spec: PublicationSpec,
) -> Result<ClaimOutcome> {
    if turn_id.trim().is_empty() {
        anyhow::bail!("publication ledger requires a non-empty turn id");
    }
    let (attachments, attachment_digest) =
        prepare_attachment_steps(&spec.images, &spec.files).await;
    let digest = request_digest(&spec, &attachment_digest);
    let (operation, resource_id) = main_operation(&spec);
    let mut main = DeliveryStep::prepared(operation);
    main.resource_id = resource_id;
    let now = Utc::now();
    let publication = Publication {
        publication_id: spec.publication_id.clone(),
        response_kind: spec.response_kind,
        request_digest: digest.clone(),
        reply_context: spec.reply_context.clone(),
        content: spec.content.clone(),
        projection_content: spec.projection_content.clone(),
        user_text: spec.user_text.clone(),
        kind: spec.kind,
        cli_label: spec.cli_label.clone(),
        footer_recipient: spec.footer_recipient.clone(),
        target: spec.target.clone(),
        pending_card_id: spec.pending_card_id.clone(),
        main,
        attachments,
        execution_output_ref: spec.execution_output_ref.clone(),
        created_at: now,
        updated_at: now,
    };
    let app_id = spec.lark_app_id.clone();
    let publication_id = spec.publication_id.clone();
    update_turn_ledger(paths, session_id, turn_id, move |ledger| {
        if ledger.lark_app_id.is_empty() {
            ledger.lark_app_id = app_id.clone();
        } else if ledger.lark_app_id != app_id {
            anyhow::bail!(
                "turn ledger belongs to app {} but request is for app {}",
                ledger.lark_app_id,
                app_id
            );
        }
        if let Some(existing) = ledger.publication(&publication_id) {
            if existing.request_digest != publication.request_digest {
                anyhow::bail!(
                    "publication {} already exists for turn {} with a different payload",
                    publication_id,
                    ledger.turn_id
                );
            }
            return Ok(ClaimOutcome::Existing(existing.clone()));
        }
        if publication.response_kind == ResponseKind::Final {
            if let Some(final_id) = ledger.final_publication_id.clone() {
                let existing = ledger
                    .publication(&final_id)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("final publication slot is corrupt"))?;
                if existing.request_digest == publication.request_digest {
                    return Ok(ClaimOutcome::Existing(existing));
                }
                return Ok(ClaimOutcome::FinalSlotOccupied {
                    publication_id: final_id,
                });
            }
            ledger.final_publication_id = Some(publication_id.clone());
        }
        ledger.publications.push(publication.clone());
        Ok(ClaimOutcome::New(publication))
    })
    .await
}

pub(crate) async fn read_publication(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
    publication_id: &str,
) -> Result<Option<Publication>> {
    let ledger = read_turn_ledger(paths, session_id, turn_id).await?;
    Ok(ledger.and_then(|ledger| ledger.publication(publication_id).cloned()))
}

pub(crate) async fn final_publication_for_turn(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
) -> Result<Option<Publication>> {
    Ok(read_turn_ledger(paths, session_id, turn_id)
        .await?
        .and_then(|ledger| ledger.final_publication().cloned()))
}

pub(crate) async fn read_turn_ledger(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
) -> Result<Option<TurnDeliveryLedger>> {
    let paths = paths.clone();
    let session_id = session_id.to_string();
    let turn_id = turn_id.to_string();
    tokio::task::spawn_blocking(move || {
        let path = paths.turn_delivery_json(&session_id, &turn_id);
        beam_core::persist::read_json::<TurnDeliveryLedger>(&path)
    })
    .await?
}

pub(crate) async fn update_turn_ledger<F, R>(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
    update: F,
) -> Result<R>
where
    F: FnOnce(&mut TurnDeliveryLedger) -> Result<R> + Send + 'static,
    R: Send + 'static,
{
    let _guard = ledger_mutex().lock().await;
    let paths = paths.clone();
    let session_id = session_id.to_string();
    let turn_id = turn_id.to_string();
    tokio::task::spawn_blocking(move || {
        let dir = paths.session_turn_deliveries_dir(&session_id);
        std::fs::create_dir_all(&dir)?;
        let lock_path = paths.turn_delivery_lock(&session_id, &turn_id);
        let lock_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)?;
        lock_exclusive(&lock_file)?;
        let path = paths.turn_delivery_json(&session_id, &turn_id);
        let mut ledger = beam_core::persist::read_json::<TurnDeliveryLedger>(&path)?
            .unwrap_or_else(|| TurnDeliveryLedger::new(&session_id, &turn_id));
        let value = update(&mut ledger)?;
        ledger.updated_at = Utc::now();
        beam_core::persist::atomic_write_json(&path, &ledger)?;
        Ok(value)
    })
    .await?
}

#[cfg(unix)]
fn lock_exclusive(file: &std::fs::File) -> std::io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(unix))]
fn lock_exclusive(_file: &std::fs::File) -> std::io::Result<()> {
    Ok(())
}

pub(crate) async fn mark_in_flight(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
    publication_id: &str,
    step: StepRef,
) -> Result<u32> {
    let publication_id = publication_id.to_string();
    update_turn_ledger(paths, session_id, turn_id, move |ledger| {
        let step = ledger
            .step_mut(&publication_id, step)
            .context("publication step disappeared")?;
        step.attempt += 1;
        step.state = DeliveryState::InFlight;
        Ok(step.attempt)
    })
    .await
}

pub(crate) async fn mark_confirmed(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
    publication_id: &str,
    step: StepRef,
    message_id: &str,
    resource_id: Option<&str>,
) -> Result<()> {
    check_injected_confirmed_write_failure()?;
    let publication_id = publication_id.to_string();
    let message_id = message_id.to_string();
    let resource_id = resource_id.map(str::to_string);
    update_turn_ledger(paths, session_id, turn_id, move |ledger| {
        let step = ledger
            .step_mut(&publication_id, step)
            .context("publication step disappeared")?;
        step.state = DeliveryState::Confirmed {
            message_id: message_id.clone(),
        };
        step.message_id = Some(message_id);
        if let Some(resource_id) = resource_id {
            step.resource_id = Some(resource_id);
        }
        Ok(())
    })
    .await
}

pub(crate) async fn mark_step_state(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
    publication_id: &str,
    step: StepRef,
    state: DeliveryState,
) -> Result<()> {
    let publication_id = publication_id.to_string();
    update_turn_ledger(paths, session_id, turn_id, move |ledger| {
        let step = ledger
            .step_mut(&publication_id, step)
            .context("publication step disappeared")?;
        step.state = state;
        Ok(())
    })
    .await
}

pub(crate) async fn set_step_payload_digest(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
    publication_id: &str,
    step: StepRef,
    digest: String,
) -> Result<()> {
    let publication_id = publication_id.to_string();
    update_turn_ledger(paths, session_id, turn_id, move |ledger| {
        let step = ledger
            .step_mut(&publication_id, step)
            .context("publication step disappeared")?;
        step.payload_digest = digest;
        Ok(())
    })
    .await
}

/// Convert steps left InFlight by a crash into explicit Unknown evidence.
pub(crate) async fn normalize_in_flight_steps(
    paths: &BeamPaths,
    session_id: &str,
    turn_id: &str,
    publication_id: &str,
) -> Result<()> {
    let publication_id = publication_id.to_string();
    update_turn_ledger(paths, session_id, turn_id, move |ledger| {
        let publication = ledger
            .publication_mut(&publication_id)
            .context("publication disappeared")?;
        let normalize = |step: &mut DeliveryStep| {
            if matches!(step.state, DeliveryState::InFlight) {
                step.state = DeliveryState::Unknown {
                    reason: "daemon restarted while provider outcome was unknown".to_string(),
                };
            }
        };
        normalize(&mut publication.main);
        for step in &mut publication.attachments {
            normalize(step);
        }
        Ok(())
    })
    .await
}

#[cfg(test)]
static FAIL_NEXT_CONFIRMED_WRITE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(test)]
pub(crate) fn fail_next_confirmed_write() {
    FAIL_NEXT_CONFIRMED_WRITE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(test)]
fn check_injected_confirmed_write_failure() -> Result<()> {
    if FAIL_NEXT_CONFIRMED_WRITE.swap(false, std::sync::atomic::Ordering::SeqCst) {
        anyhow::bail!("injected ledger write failure");
    }
    Ok(())
}

#[cfg(not(test))]
fn check_injected_confirmed_write_failure() -> Result<()> {
    Ok(())
}
