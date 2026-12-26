use std::collections::{HashSet, VecDeque};
use std::fs::{File, read_dir};
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use beam_core::InitConfig;
use serde_json::Value;

use crate::adapter::{
    Adapter, PendingInputOccurrence, PollResult, ResolveOutcome, SpawnSpec, SubmitRecheck,
    SubmitResult, TranscriptCursor, TurnBinding, TurnInputContext, completed_output_for_binding,
    file_size, is_uuid_like, normalize_history_text, push_pending_input,
    take_matching_pending_input, transcript_source_key,
};
use crate::backend::SessionBackend;
use crate::composer::{
    PLAIN_COMPOSER, confirm_typed_submit, sample_draft_fgs, screen_has_composer, screen_looks_busy,
};

const COMPOSER_WAIT_ATTEMPTS: usize = 20;
const COMPOSER_WAIT_INTERVAL: Duration = Duration::from_millis(500);

async fn wait_for_codex_composer(backend: &dyn SessionBackend) -> bool {
    for attempt in 0..COMPOSER_WAIT_ATTEMPTS {
        let screen = backend.capture_viewport().await.unwrap_or_default();
        if screen_has_composer(&screen, PLAIN_COMPOSER) {
            tracing::debug!(attempt, "codex composer visible");
            return true;
        }
        tokio::time::sleep(COMPOSER_WAIT_INTERVAL).await;
    }
    tracing::debug!("codex composer not visible after wait");
    false
}

/// Whether the viewport currently shows an idle composer (no start-up dialog).
async fn composer_on_screen(backend: &dyn SessionBackend) -> bool {
    let screen = backend.capture_viewport().await.unwrap_or_default();
    screen_has_composer(&screen, PLAIN_COMPOSER)
}

/// Type `content` into the composer, submit it, and confirm it.
///
/// Returns `(accepted, cli_session_id)`. `accepted` is true when we visibly
/// saw the pasted draft in the composer and it was then released (transcript,
/// queued badge, empty or placeholder), which is a reliable signal that the
/// CLI took the input. `cli_session_id` is filled in when the submit history
/// also names the session; history can land several seconds after Enter
/// (especially on the first prompt), so its absence must not turn an accepted
/// submit into a failure.
async fn type_and_submit(
    backend: &dyn SessionBackend,
    history_path: &Path,
    history_boundary: &HistoryBoundary,
    content: &str,
) -> Result<(bool, Option<String>)> {
    if let Some(res) = backend.send_message_atomic(content).await {
        res?;
        let mut confirmed_session_id = None;
        for _ in 0..4 {
            tokio::time::sleep(Duration::from_millis(400)).await;
            if let Some(id) = codex_history_match(history_path, history_boundary, content)? {
                confirmed_session_id = Some(id);
                break;
            }
        }
        return Ok((true, confirmed_session_id));
    }
    backend.paste_text(content).await?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let typed_screen = backend.capture_viewport().await.unwrap_or_default();
    let draft_fgs = sample_draft_fgs(&typed_screen, PLAIN_COMPOSER);
    // Empty draft colors mean the paste never rendered in the composer. In
    // that case an empty composer after Enter proves nothing, so keep relying
    // on the transcript/history confirmation below.
    let saw_draft = !draft_fgs.is_empty();
    let queue = screen_looks_busy(&typed_screen);
    let submit_via = if queue { "tab" } else { "enter" };
    tracing::debug!(busy = queue, submit_via, "codex submit key");
    if queue {
        backend.send_special_keys(&["Tab".to_string()]).await?;
    } else {
        backend.send_enter().await?;
    }
    let mut confirmed_session_id: Option<String> = None;
    let confirmed = confirm_typed_submit(
        backend,
        PLAIN_COMPOSER,
        &draft_fgs,
        submit_via,
        || {
            let found = codex_history_match(history_path, history_boundary, content)?;
            if let Some(cli_session_id) = found {
                confirmed_session_id = Some(cli_session_id);
                return Ok(true);
            }
            Ok(false)
        },
        || async {
            if queue {
                backend.send_special_keys(&["Tab".to_string()]).await
            } else {
                backend.send_enter().await
            }
        },
    )
    .await?;
    Ok((confirmed && saw_draft, confirmed_session_id))
}

#[derive(Debug, Clone)]
struct UnconfirmedSubmit {
    turn_id: String,
    content: String,
    history_boundary: HistoryBoundary,
    /// The rollout appended this turn's user record before the history check
    /// succeeded. That transcript occurrence is proof the CLI consumed it.
    transcript_confirmed: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct CodexState {
    /// Display label for failure messages ("Codex" / "Traex").
    label: &'static str,
    home_dir: PathBuf,
    history_path: PathBuf,
    rollout_path: Option<PathBuf>,
    cli_pid: Option<u32>,
    cli_session_id: Option<String>,
    cursor: TranscriptCursor,
    adopt_mode: bool,
    resume_mode: bool,
    adopt_restored_from_metadata: bool,
    adopt_preamble_emitted: bool,
    pending_inputs: VecDeque<PendingInputOccurrence>,
    active_bindings: VecDeque<TurnBinding>,
    emitted_output_sources: HashSet<String>,
    /// Last submit that returned `submitted: false`, kept so the worker's
    /// deferred recheck can still find a slow `history.jsonl` append.
    unconfirmed_submit: Option<UnconfirmedSubmit>,
    /// Codex used to tag final assistant items with `phase: "final_answer"`;
    /// when that tag is present we keep using it and ignore `task_complete`
    /// (which mirrors the same answer). Newer rollouts without the tag fall
    /// back to the single-per-turn `task_complete` terminal.
    saw_final_answer_phase: bool,
}

fn state_from_init(init: &InitConfig) -> CodexState {
    let codex_home = PathBuf::from(
        std::env::var("CODEX_HOME")
            .unwrap_or_else(|_| format!("{}/.codex", std::env::var("HOME").unwrap_or_default())),
    );
    create_state_with_paths(init, codex_home.join("history.jsonl"), codex_home)
}

fn traex_state_from_init(init: &InitConfig) -> CodexState {
    let home = std::env::var("HOME").unwrap_or_default();
    let (history_path, home_dir) = traex_paths(Path::new(&home));
    create_state_with_paths(init, history_path, home_dir)
}

pub fn create(init: &InitConfig) -> Box<dyn Adapter> {
    Box::new(state_from_init(init))
}

pub fn create_traex(init: &InitConfig) -> Box<dyn Adapter> {
    Box::new(traex_state_from_init(init))
}

fn traex_paths(home: &Path) -> (PathBuf, PathBuf) {
    // Trae keeps its submit history and rollout transcripts in separate homes.
    // The submit history is JSONL (one entry per line, appended per submit);
    // naming it `.json` made the confirm match read the wrong file and report
    // every input as rejected.
    (
        home.join(".trae/cli/history.jsonl"),
        home.join(".traex/cli"),
    )
}

fn create_state_with_paths(
    init: &InitConfig,
    history_path: PathBuf,
    home_dir: PathBuf,
) -> CodexState {
    let resume_mode = init.resume || init.adopted_from.is_some();
    let mut cursor = TranscriptCursor::new();
    if !resume_mode {
        cursor.set_start_boundary(0);
    }
    CodexState {
        label: beam_core::cli_specs::cli_spec(&init.cli_id)
            .map(|spec| spec.label)
            .unwrap_or("Codex"),
        history_path,
        home_dir,
        rollout_path: None,
        cli_pid: None,
        cli_session_id: init.cli_session_id.clone(),
        cursor,
        adopt_mode: init.adopted_from.is_some(),
        resume_mode,
        adopt_restored_from_metadata: init.adopt_restored_from_metadata,
        adopt_preamble_emitted: false,
        pending_inputs: VecDeque::new(),
        active_bindings: VecDeque::new(),
        emitted_output_sources: HashSet::new(),
        unconfirmed_submit: None,
        saw_final_answer_phase: false,
    }
}

#[async_trait]
impl Adapter for CodexState {
    fn build_spawn_spec(&self, init: &InitConfig) -> SpawnSpec {
        let mut args = Vec::new();
        if init.resume
            && let Some(cli_session_id) = init.cli_session_id.clone().or_else(|| {
                latest_codex_session_for_beam_session(&self.history_path, &init.session_id)
            })
        {
            args.push("resume".to_string());
            args.push(cli_session_id);
        }
        args.push("-C".to_string());
        args.push(init.working_dir.clone());
        args.extend(init.cli_args.clone());
        SpawnSpec {
            bin: init.cli_bin.clone(),
            args,
        }
    }

    async fn write_input(
        &mut self,
        backend: &dyn SessionBackend,
        content: &str,
    ) -> Result<SubmitResult> {
        self.submit_input(backend, content, None).await
    }

    async fn write_input_with_context(
        &mut self,
        backend: &dyn SessionBackend,
        content: &str,
        context: &TurnInputContext,
    ) -> Result<SubmitResult> {
        self.submit_input(backend, content, Some(context)).await
    }

    async fn recheck_submit(&mut self, content: &str, turn_id: &str) -> Result<SubmitRecheck> {
        let Some(unconfirmed) = self.unconfirmed_submit.clone() else {
            return Ok(SubmitRecheck::Unconfirmed);
        };
        if unconfirmed.turn_id != turn_id
            || normalize_history_text(&unconfirmed.content) != normalize_history_text(content)
        {
            // Another submit superseded this attempt; leave its pending
            // occurrence alone and stay quiet.
            return Ok(SubmitRecheck::Unconfirmed);
        }
        self.unconfirmed_submit = None;
        if unconfirmed.transcript_confirmed {
            // The rollout already contains this turn's user record, which is
            // the stronger proof: the CLI consumed the input regardless of
            // whether history.jsonl ever gets the append we can see.
            return Ok(SubmitRecheck::Confirmed {
                cli_session_id: None,
            });
        }
        match codex_history_match(&self.history_path, &unconfirmed.history_boundary, content)? {
            Some(sid) => {
                let cli_session_id = self.bind_owned_history_session_id(Some(sid));
                if let Some(sid) = cli_session_id.clone() {
                    self.cli_session_id = Some(sid);
                }
                Ok(SubmitRecheck::Confirmed { cli_session_id })
            }
            None => {
                // The input really never reached the CLI: drop the pending
                // occurrence so a later identical prompt cannot bind to it.
                self.pending_inputs
                    .retain(|occurrence| occurrence.turn_id != turn_id);
                Ok(SubmitRecheck::Unconfirmed)
            }
        }
    }

    fn poll(&mut self) -> Result<PollResult> {
        if self.rollout_path.is_none() {
            if let Some(cli_session_id) = self.cli_session_id.clone() {
                self.rollout_path =
                    find_codex_rollout_by_session_id(&self.home_dir, &cli_session_id);
            }
            if self.rollout_path.is_none()
                && let Some(pid) = self.cli_pid
                && let ResolveOutcome::Found((path, cli_session_id)) =
                    find_codex_rollout_by_pid(pid, &self.home_dir)
            {
                self.rollout_path = Some(path);
                self.cli_session_id = Some(cli_session_id);
            }
        }

        let mut result = PollResult {
            cli_session_id: self.cli_session_id.clone(),
            ..Default::default()
        };
        let Some(path) = self.rollout_path.clone() else {
            return Ok(result);
        };
        if self.cursor.start_boundary().is_none() {
            self.cursor.set_start_boundary(if self.resume_mode {
                file_size(&path)
            } else {
                0
            });
        }
        if self.adopt_mode && !self.adopt_preamble_emitted {
            if !self.adopt_restored_from_metadata {
                result.adopt_preamble = baseline_codex_adopt_preamble(&path)?;
            }
            self.cursor.skip_to(file_size(&path));
            self.adopt_preamble_emitted = true;
            return Ok(result);
        }
        let lines = self.cursor.drain_with_offsets(&path)?;
        for line in &lines {
            let Ok(value) = serde_json::from_str::<Value>(&line.text) else {
                continue;
            };
            if value.get("type").and_then(Value::as_str) == Some("event_msg") {
                let payload = value.get("payload").unwrap_or(&Value::Null);
                if payload.get("type").and_then(Value::as_str) == Some("task_complete")
                    && !self.saw_final_answer_phase
                {
                    result.prompt_ready = true;
                    let text = payload
                        .get("last_agent_message")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if text.trim().is_empty() {
                        continue;
                    }
                    let source_key = transcript_source_key(&path, line.offset, &line.text);
                    if !self.emitted_output_sources.insert(source_key.clone()) {
                        self.active_bindings.pop_front();
                        continue;
                    }
                    let binding = self.next_terminal_binding();
                    result.completed_outputs.push(completed_output_for_binding(
                        text.to_string(),
                        binding,
                        source_key,
                    ));
                }
                continue;
            }
            if value.get("type").and_then(Value::as_str) != Some("response_item") {
                continue;
            }
            let payload = value.get("payload").unwrap_or(&Value::Null);
            if payload.get("type").and_then(Value::as_str) != Some("message") {
                continue;
            }
            let Some(role) = payload.get("role").and_then(Value::as_str) else {
                continue;
            };
            match role {
                "user" => {
                    let text = extract_codex_message_text(payload.get("content"));
                    if text.trim().is_empty() {
                        continue;
                    }
                    let normalized = normalize_history_text(&text);
                    let binding = match take_matching_pending_input(
                        &mut self.pending_inputs,
                        &normalized,
                        line.offset,
                    ) {
                        Some(occurrence) => {
                            if let Some(unconfirmed) = self.unconfirmed_submit.as_mut()
                                && unconfirmed.turn_id == occurrence.turn_id
                            {
                                // The CLI wrote this turn's user record: the
                                // input was consumed even if history.jsonl is
                                // still lagging.
                                unconfirmed.transcript_confirmed = true;
                            }
                            TurnBinding::Bound {
                                turn_id: occurrence.turn_id,
                            }
                        }
                        None if self.adopt_mode => TurnBinding::Local {
                            user_text: Some(text),
                        },
                        // A managed (non-adopt) session only receives input
                        // through the daemon. Unmatched user events here are
                        // codex's initial context (AGENTS/environment) or a
                        // replayed transcript, not turns: binding a final
                        // answer to them would drop the real answer.
                        None => continue,
                    };
                    // Queued B input can appear before A's final answer, so
                    // keep occurrences in order and consume the oldest.
                    self.active_bindings.push_back(binding);
                }
                "assistant"
                    if payload.get("phase").and_then(Value::as_str) == Some("final_answer") =>
                {
                    self.saw_final_answer_phase = true;
                    let text = extract_codex_text(payload.get("content"), "output_text");
                    if text.trim().is_empty() {
                        continue;
                    }
                    let source_key = transcript_source_key(&path, line.offset, &line.text);
                    if !self.emitted_output_sources.insert(source_key.clone()) {
                        // A replayed final still belongs to the oldest queued
                        // occurrence; consume it so a following new turn does
                        // not bind to the stale slot.
                        self.active_bindings.pop_front();
                        continue;
                    }
                    let binding = self.next_terminal_binding();
                    result
                        .completed_outputs
                        .push(completed_output_for_binding(text, binding, source_key));
                    result.prompt_ready = true;
                }
                _ => {}
            }
        }
        Ok(result)
    }

    fn on_spawned(&mut self, child_pid: Option<u32>) {
        self.cli_pid = child_pid;
    }
}

impl CodexState {
    /// Accept a history session id only when the observed pid owns that
    /// rollout. `history.jsonl` is shared by every Codex pane under one
    /// `CODEX_HOME`, so identical text submitted by a sibling pane can land
    /// first; binding that foreign id would attach this pane to the wrong
    /// conversation. Without an observed pid (mock backends, legacy callers)
    /// the id is accepted as before.
    fn bind_owned_history_session_id(&self, sid: Option<String>) -> Option<String> {
        let sid = sid?;
        match self.cli_pid {
            None => Some(sid),
            Some(pid) => {
                let owned = codex_rollout_sid_set_by_pid(pid, &self.home_dir);
                codex_history_sid_is_owned(&sid, &owned).then_some(sid)
            }
        }
    }

    /// Close the oldest queued occurrence. A terminal without any preceding
    /// user record is a local turn in adopt mode and unattributed otherwise.
    fn next_terminal_binding(&mut self) -> TurnBinding {
        self.active_bindings.pop_front().unwrap_or_else(|| {
            if self.adopt_mode {
                TurnBinding::Local { user_text: None }
            } else {
                TurnBinding::Unattributed {
                    reason: "codex final answer had no preceding user event".to_string(),
                }
            }
        })
    }

    async fn submit_input(
        &mut self,
        backend: &dyn SessionBackend,
        content: &str,
        context: Option<&TurnInputContext>,
    ) -> Result<SubmitResult> {
        let boundary = self.rollout_path.as_ref().map(|path| file_size(path));
        if self.cursor.start_boundary().is_none()
            && let Some(boundary) = boundary
        {
            self.cursor.set_start_boundary(boundary);
        }
        // Soft gate: a missing composer only means "type blind", never "fail".
        // A cosmetic restyling of the TUI must not make the session unusable.
        let composer_ready = wait_for_codex_composer(backend).await;
        let history_boundary = capture_history_boundary(&self.history_path)?;
        // Record the occurrence before typing (as the binding contract says):
        // codex can append the rollout user event before the history entry we
        // use for confirmation, and polling runs concurrently. If the submit
        // really fails we remove the occurrence again below.
        let mut registered_pending = false;
        if let Some(context) = context {
            push_pending_input(
                &mut self.pending_inputs,
                PendingInputOccurrence {
                    turn_id: context.turn_id.clone(),
                    normalized_text: normalize_history_text(content),
                    boundary,
                },
            );
            registered_pending = true;
        }
        let (mut accepted, mut confirmed_session_id) =
            type_and_submit(backend, &self.history_path, &history_boundary, content).await?;
        if confirmed_session_id.is_none() && !composer_on_screen(backend).await {
            // Our text is not sitting in a composer, so the paste was dropped or
            // landed in a start-up dialog (codex's "Update available!" menu owns
            // the input area until it is answered) rather than being rejected by
            // the model. Wait for a real composer and type once more instead of
            // reporting a failed turn.
            tracing::debug!(
                composer_ready,
                "codex input is not in a composer after a failed confirm; retyping"
            );
            if wait_for_codex_composer(backend).await {
                let (retry_accepted, retry_session_id) =
                    type_and_submit(backend, &self.history_path, &history_boundary, content)
                        .await?;
                accepted |= retry_accepted;
                confirmed_session_id = retry_session_id;
            }
        }
        let history_matched = confirmed_session_id.is_some();
        let cli_session_id = self.bind_owned_history_session_id(confirmed_session_id);
        if let Some(cli_session_id) = cli_session_id.clone() {
            self.cli_session_id = Some(cli_session_id);
        }
        if accepted || history_matched {
            return Ok(SubmitResult {
                submitted: true,
                cli_session_id: cli_session_id.or_else(|| self.cli_session_id.clone()),
                ..Default::default()
            });
        }
        // Keep the pending occurrence: the deferred recheck may still find the
        // late history append, and the transcript user event must remain
        // attributable in the meantime. `recheck_submit` drops it if the input
        // is conclusively missing.
        if registered_pending && let Some(context) = context {
            self.unconfirmed_submit = Some(UnconfirmedSubmit {
                turn_id: context.turn_id.clone(),
                content: content.to_string(),
                history_boundary,
                transcript_confirmed: false,
            });
        }
        Ok(SubmitResult {
            submitted: false,
            cli_session_id: self.cli_session_id.clone(),
            failure_reason: Some(format!(
                "{} submit was not confirmed (it may still be running)",
                self.label
            )),
        })
    }
}

fn latest_codex_session_for_beam_session(
    history_path: &Path,
    beam_session_id: &str,
) -> Option<String> {
    let entries = read_history_entries(history_path).ok()?;
    for value in entries.iter().rev() {
        let Some(text) = history_text(value) else {
            continue;
        };
        if !text.contains(beam_session_id) {
            continue;
        }
        if let Some(session_id) = history_session_id(value) {
            return Some(session_id.to_string());
        }
    }
    None
}

#[derive(Debug, Clone)]
enum HistoryBoundary {
    Byte(u64),
    DocumentEntries(Vec<Value>),
}

fn capture_history_boundary(history_path: &Path) -> Result<HistoryBoundary> {
    let raw = match std::fs::read_to_string(history_path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(
                if history_path
                    .extension()
                    .is_some_and(|extension| extension == "json")
                {
                    HistoryBoundary::DocumentEntries(Vec::new())
                } else {
                    HistoryBoundary::Byte(0)
                },
            );
        }
        Err(error) => return Err(error.into()),
    };
    // A one-entry JSONL file parses as a single JSON value, so content sniffing
    // alone cannot tell the two formats apart. An explicit `.jsonl` name wins:
    // those files are append-only streams and must use the byte boundary, or the
    // first submit after a fresh history file would look unconfirmed.
    if is_jsonl_history(history_path) {
        return Ok(HistoryBoundary::Byte(raw.len() as u64));
    }
    Ok(parse_history_document(&raw)
        .map(HistoryBoundary::DocumentEntries)
        .unwrap_or_else(|| HistoryBoundary::Byte(raw.len() as u64)))
}

/// Whether a submit-history file is an append-only JSONL stream (`*.jsonl`).
fn is_jsonl_history(history_path: &Path) -> bool {
    history_path
        .extension()
        .is_some_and(|extension| extension == "jsonl")
}

fn codex_history_match(
    history_path: &Path,
    boundary: &HistoryBoundary,
    expected_text: &str,
) -> Result<Option<String>> {
    if !history_path.exists() {
        return Ok(None);
    }
    let expected = normalize_history_text(expected_text);
    for value in read_recent_history_entries(history_path, boundary)?
        .into_iter()
        .rev()
    {
        let Some(actual) = history_text(&value) else {
            continue;
        };
        // Codex stores the submitted composer text trimmed, so a message with
        // leading/trailing whitespace never appears byte-for-byte.
        let actual = normalize_history_text(actual);
        let trimmed = expected.trim();
        if actual == expected || (!trimmed.is_empty() && actual.trim() == trimmed) {
            return Ok(history_session_id(&value).map(ToOwned::to_owned));
        }
    }
    Ok(None)
}

fn read_recent_history_entries(
    history_path: &Path,
    boundary: &HistoryBoundary,
) -> Result<Vec<Value>> {
    let raw = std::fs::read_to_string(history_path)?;
    // `.jsonl` is never a document; anything else keeps the content sniffing
    // used by CLIs that rewrite a whole JSON document per submit.
    let document = if is_jsonl_history(history_path) {
        None
    } else {
        parse_history_document(&raw)
    };
    if let Some(entries) = document {
        return match boundary {
            HistoryBoundary::DocumentEntries(previous) if entries.starts_with(previous) => {
                Ok(entries[previous.len()..].to_vec())
            }
            HistoryBoundary::DocumentEntries(_) => Ok(Vec::new()),
            // A JSON document that replaced JSONL has no trustworthy append boundary.
            HistoryBoundary::Byte(_) => Ok(Vec::new()),
        };
    }
    let HistoryBoundary::Byte(from_byte) = boundary else {
        return Ok(Vec::new());
    };
    let size = file_size(history_path);
    if size <= *from_byte {
        return Ok(Vec::new());
    }
    let mut file = File::open(history_path)?;
    file.seek(SeekFrom::Start(*from_byte))?;
    let mut text = String::new();
    file.read_to_string(&mut text)?;
    Ok(parse_history_jsonl(&text))
}

fn read_history_entries(history_path: &Path) -> Result<Vec<Value>> {
    let raw = std::fs::read_to_string(history_path)?;
    if let Some(entries) = parse_history_document(&raw) {
        return Ok(entries);
    }
    Ok(parse_history_jsonl(&raw))
}

fn parse_history_document(raw: &str) -> Option<Vec<Value>> {
    let value = serde_json::from_str::<Value>(raw).ok()?;
    match value {
        Value::Array(items) => Some(items),
        Value::Object(map) => {
            for key in ["history", "entries", "items", "data"] {
                if let Some(Value::Array(items)) = map.get(key) {
                    return Some(items.clone());
                }
            }
            if map.contains_key("text")
                || map.contains_key("session_id")
                || map.contains_key("sessionId")
                || map.contains_key("message")
            {
                return Some(vec![Value::Object(map)]);
            }
            None
        }
        _ => None,
    }
}

fn parse_history_jsonl(raw: &str) -> Vec<Value> {
    raw.lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect()
}

fn history_text(value: &Value) -> Option<&str> {
    value
        .get("text")
        .and_then(Value::as_str)
        .or_else(|| value.get("message").and_then(Value::as_str))
        .or_else(|| value.get("content").and_then(Value::as_str))
}

fn history_session_id(value: &Value) -> Option<&str> {
    value
        .get("session_id")
        .and_then(Value::as_str)
        .or_else(|| value.get("sessionId").and_then(Value::as_str))
}

fn extract_codex_text(content: Option<&Value>, block_type: &str) -> String {
    let Some(items) = content.and_then(Value::as_array) else {
        return String::new();
    };
    items
        .iter()
        .filter_map(|block| {
            if block.get("type").and_then(Value::as_str) == Some(block_type) {
                block
                    .get("text")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            } else {
                None
            }
        })
        .collect::<Vec<_>>()
        .join("")
}

fn extract_codex_message_text(content: Option<&Value>) -> String {
    let Some(items) = content.and_then(Value::as_array) else {
        return String::new();
    };
    items
        .iter()
        .filter_map(|block| {
            block
                .get("text")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })
        .collect::<Vec<_>>()
        .join("")
}

fn baseline_codex_adopt_preamble(path: &Path) -> Result<Option<(String, String)>> {
    if !path.exists() {
        return Ok(None);
    }
    let raw = std::fs::read_to_string(path)?;
    let mut pending_user: Option<String> = None;
    let mut latest_pair: Option<(String, String)> = None;
    for line in raw.lines() {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if value.get("type").and_then(Value::as_str) != Some("response_item") {
            continue;
        }
        let payload = value.get("payload").unwrap_or(&Value::Null);
        if payload.get("type").and_then(Value::as_str) != Some("message") {
            continue;
        }
        let Some(role) = payload.get("role").and_then(Value::as_str) else {
            continue;
        };
        match role {
            "user" => {
                let text = extract_codex_message_text(payload.get("content"));
                if !text.trim().is_empty() {
                    pending_user = Some(text);
                }
            }
            "assistant" if payload.get("phase").and_then(Value::as_str) == Some("final_answer") => {
                let text = extract_codex_text(payload.get("content"), "output_text");
                if !text.trim().is_empty()
                    && let Some(user_text) = pending_user.take()
                {
                    latest_pair = Some((user_text, text));
                }
            }
            _ => {}
        }
    }
    Ok(latest_pair)
}

fn find_codex_rollout_by_session_id(home_dir: &Path, cli_session_id: &str) -> Option<PathBuf> {
    let root = home_dir.join("sessions");
    if !root.exists() {
        return None;
    }
    let suffix = format!("-{}.jsonl", cli_session_id);
    let mut stack = vec![root];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = read_dir(dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file()
                && path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .map(|name| name.ends_with(&suffix))
                    .unwrap_or(false)
            {
                return Some(path);
            }
        }
    }
    None
}

fn find_codex_rollout_by_pid(pid: u32, home_dir: &Path) -> ResolveOutcome<(PathBuf, String)> {
    find_codex_rollout_by_fd_dir(
        &PathBuf::from(format!("/proc/{}/fd", pid)),
        &home_dir.join("sessions"),
    )
}

fn find_codex_rollout_by_fd_dir(
    fd_dir: &Path,
    sessions_root: &Path,
) -> ResolveOutcome<(PathBuf, String)> {
    let entries = match read_dir(fd_dir) {
        Ok(e) => e,
        Err(e) => {
            return ResolveOutcome::NotFound {
                reason: format!("cannot read /proc fd dir: {}", e),
            };
        }
    };
    for entry in entries.flatten() {
        let target = match std::fs::read_link(entry.path()) {
            Ok(t) => t,
            Err(_) => continue,
        };
        if !target
            .extension()
            .and_then(|ext| ext.to_str())
            .map(|ext| ext == "jsonl")
            .unwrap_or(false)
            || !target.starts_with(sessions_root)
        {
            continue;
        }
        let target_str = target.to_string_lossy();
        if let Some(session_id) = codex_session_id_from_rollout_path(&target_str) {
            return ResolveOutcome::Found((target, session_id));
        }
    }
    ResolveOutcome::NotFound {
        reason: "no codex rollout found in pid fd dir".to_string(),
    }
}

/// Every rollout session id an fd directory points at, lowercased. `None`
/// means the fd table could not be enumerated at all (sandbox denial), which
/// callers must treat as "ownership unproven", not as "owns nothing".
fn codex_rollout_sid_set_by_fd_dir(fd_dir: &Path, sessions_root: &Path) -> Option<HashSet<String>> {
    let entries = read_dir(fd_dir).ok()?;
    let mut set = HashSet::new();
    for entry in entries.flatten() {
        let Ok(target) = std::fs::read_link(entry.path()) else {
            continue;
        };
        if target.extension().and_then(|ext| ext.to_str()) != Some("jsonl")
            || !target.starts_with(sessions_root)
        {
            continue;
        }
        if let Some(session_id) = codex_session_id_from_rollout_path(&target.to_string_lossy()) {
            set.insert(session_id.to_lowercase());
        }
    }
    Some(set)
}

fn codex_rollout_sid_set_by_pid(pid: u32, home_dir: &Path) -> Option<HashSet<String>> {
    codex_rollout_sid_set_by_fd_dir(
        &PathBuf::from(format!("/proc/{pid}/fd")),
        &home_dir.join("sessions"),
    )
}

/// Fail closed: an unreadable fd table or an id absent from it is unproven.
fn codex_history_sid_is_owned(sid: &str, owned: &Option<HashSet<String>>) -> bool {
    owned
        .as_ref()
        .is_some_and(|set| set.contains(&sid.to_lowercase()))
}

fn codex_session_id_from_rollout_path(path: &str) -> Option<String> {
    let base = Path::new(path).file_name()?.to_str()?;
    if !base.starts_with("rollout-") || !base.ends_with(".jsonl") {
        return None;
    }
    let trimmed = base.strip_suffix(".jsonl")?;
    let tail = trimmed.rsplit_once('-')?.1;
    if is_uuid_like(tail) {
        return Some(tail.to_string());
    }
    if trimmed.len() >= 36 {
        let candidate = &trimmed[trimmed.len() - 36..];
        if is_uuid_like(candidate) {
            return Some(candidate.to_string());
        }
    }
    None
}

#[cfg(test)]
#[path = "codex_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "codex_resume_tests.rs"]
mod resume_tests;

#[cfg(test)]
#[path = "codex_submit_tests.rs"]
mod submit_tests;
