//! Herdr Core (`hc`) adopt discovery and session creation (`/adopt hc:<target>`).

use std::ffi::OsString;
use std::path::Path;

use super::*;

/// A live `herdr-core` (`hc`) terminal that can be adopted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HerdrCoreAdoptCandidate {
    pub(crate) address: String,
    pub(crate) name: Option<String>,
    pub(crate) title: String,
    pub(crate) agent: Option<String>,
    pub(crate) cwd: String,
    pub(crate) cli_id: Option<String>,
    pub(crate) cli_pid: Option<i32>,
    pub(crate) cols: Option<u16>,
    pub(crate) rows: Option<u16>,
}

pub(crate) fn hc_command(bin: &OsString) -> std::process::Command {
    let mut cmd = std::process::Command::new(bin);
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .env_remove("HC_TERMINAL_ID");
    if let Some(dir) = beam_core::herdr_core::linux_xdg_runtime_dir_fallback() {
        cmd.env("XDG_RUNTIME_DIR", dir);
    }
    cmd
}

/// Probe `hc get --json -- <target>` and return `true` when the terminal is
/// still live. Used by daemon restore and `ensure_worker_for_session`.
pub(crate) fn hc_terminal_is_live(target: &str) -> bool {
    let Some(bin) = beam_core::herdr_core::resolve_hc_bin() else {
        return false;
    };
    let Ok(output) = hc_command(&bin)
        .args(["get", "--json", "--", target])
        .output()
    else {
        return false;
    };
    if !output.status.success() {
        return false;
    }
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&output.stdout) else {
        return false;
    };
    value.get("state").and_then(serde_json::Value::as_str) == Some("live")
}

/// Match a command token (path, basename, or agent label) against `CLI_SPECS`.
fn match_cli_id_from_token(token: &str) -> Option<&'static str> {
    let base = Path::new(token)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(token)
        .to_ascii_lowercase();
    for spec in beam_core::CLI_SPECS {
        if spec.cli_id.eq_ignore_ascii_case(&base) {
            return Some(spec.cli_id);
        }
        for pat in spec.adopt_command_patterns {
            if pat.eq_ignore_ascii_case(&base) {
                return Some(spec.cli_id);
            }
        }
    }
    None
}

fn match_cli_id_from_argv(argv: &[String]) -> Option<&'static str> {
    let first = argv.first()?;
    if let Some(id) = match_cli_id_from_token(first) {
        return Some(id);
    }
    let runner = Path::new(first)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(first);
    if matches!(
        runner,
        "node" | "bun" | "deno" | "python" | "python3" | "npx" | "uv" | "tsx" | "env"
    ) {
        for arg in argv.iter().skip(1) {
            if arg.starts_with('-') || arg.contains('=') {
                continue;
            }
            if let Some(id) = match_cli_id_from_token(arg) {
                return Some(id);
            }
            break;
        }
    }
    None
}

fn is_beam_managed_terminal(value: &serde_json::Value) -> bool {
    if value
        .pointer("/labels/beam_managed")
        .and_then(serde_json::Value::as_str)
        .is_some()
    {
        return true;
    }
    value
        .get("name")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|name| name.starts_with("beam-"))
}

fn extract_string_array(value: Option<&serde_json::Value>) -> Vec<String> {
    value
        .and_then(serde_json::Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn parse_hc_terminal_detail(
    value: &serde_json::Value,
    list_agent: Option<&str>,
) -> Option<HerdrCoreAdoptCandidate> {
    if value.get("state").and_then(serde_json::Value::as_str) != Some("live") {
        return None;
    }
    if is_beam_managed_terminal(value) {
        return None;
    }
    let address = value
        .get("address")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())?
        .to_string();
    let name = value
        .get("name")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let fg_argv = extract_string_array(value.pointer("/foreground/argv"));
    let root_argv = extract_string_array(value.get("argv"));
    let fg_name = value
        .pointer("/foreground/name")
        .and_then(serde_json::Value::as_str);
    let agent = list_agent
        .filter(|s| !s.is_empty())
        .or_else(|| value.get("agent").and_then(serde_json::Value::as_str))
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    let cli_id = agent
        .as_deref()
        .and_then(match_cli_id_from_token)
        .or_else(|| fg_name.and_then(match_cli_id_from_token))
        .or_else(|| match_cli_id_from_argv(&fg_argv))
        .or_else(|| match_cli_id_from_argv(&root_argv))
        .map(ToOwned::to_owned);

    let cwd = value
        .pointer("/foreground/cwd")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| value.get("cwd").and_then(serde_json::Value::as_str))
        .unwrap_or("")
        .to_string();
    let cli_pid = value
        .pointer("/foreground/pid")
        .and_then(serde_json::Value::as_i64)
        .or_else(|| value.get("pid").and_then(serde_json::Value::as_i64))
        .and_then(|v| i32::try_from(v).ok());
    let cols = value
        .get("cols")
        .and_then(serde_json::Value::as_u64)
        .and_then(|v| u16::try_from(v).ok());
    let rows = value
        .get("rows")
        .and_then(serde_json::Value::as_u64)
        .and_then(|v| u16::try_from(v).ok());

    let title = match (&name, &agent, &cli_id) {
        (Some(n), Some(a), _) if !n.eq_ignore_ascii_case(a) => format!("{n} ({a})"),
        (Some(n), _, _) => n.clone(),
        (None, Some(a), _) => a.clone(),
        (None, None, Some(c)) => c.clone(),
        _ => value
            .get("title")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&address)
            .to_string(),
    };

    Some(HerdrCoreAdoptCandidate {
        address,
        name,
        title,
        agent,
        cwd,
        cli_id,
        cli_pid,
        cols,
        rows,
    })
}

fn is_adoptable_agent_terminal(
    detail: &serde_json::Value,
    candidate: &HerdrCoreAdoptCandidate,
) -> bool {
    if candidate.cli_id.is_some() {
        return true;
    }
    let reported = detail
        .get("reported")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let has_status = detail
        .get("status")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|s| !s.is_empty());
    reported || has_status
}

/// Fetch one `hc` terminal by address (`t7`, `vps/t3`) or name (`review`).
fn fetch_hc_terminal(
    bin: &OsString,
    target: &str,
) -> Result<serde_json::Value, (StatusCode, String)> {
    let output = hc_command(bin)
        .args(["get", "--json", "--", target])
        .output()
        .map_err(|err| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to run hc get: {err}"),
            )
        })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let msg = serde_json::from_str::<serde_json::Value>(stderr.trim())
            .ok()
            .and_then(|v| {
                v.pointer("/error/message")
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned)
            })
            .unwrap_or_else(|| stderr.trim().to_string());
        let status = if output.status.code() == Some(3) || stderr.contains("not_found") {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::CONFLICT
        };
        return Err((
            status,
            if msg.is_empty() {
                format!("herdr-core terminal {target} not found")
            } else {
                msg
            },
        ));
    }
    serde_json::from_slice::<serde_json::Value>(&output.stdout).map_err(|err| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("invalid JSON from hc get: {err}"),
        )
    })
}

/// Discover live adoptable agent terminals from a running `herdr-core` server.
pub(crate) fn discover_herdr_core_adopt_candidates() -> Vec<HerdrCoreAdoptCandidate> {
    let Some(bin) = beam_core::herdr_core::resolve_hc_bin() else {
        return Vec::new();
    };
    if !beam_core::herdr_core::should_probe_hc_list() {
        return Vec::new();
    }
    let Ok(output) = hc_command(&bin).args(["ls", "--json"]).output() else {
        return Vec::new();
    };
    if !output.status.success() {
        return Vec::new();
    }
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&output.stdout) else {
        return Vec::new();
    };
    let Some(items) = value.get("terminals").and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };

    let mut out = Vec::new();
    for item in items {
        if item.get("state").and_then(serde_json::Value::as_str) != Some("live") {
            continue;
        }
        let Some(address) = item.get("address").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let list_agent = item.get("agent").and_then(serde_json::Value::as_str);
        let detail = fetch_hc_terminal(&bin, address)
            .ok()
            .unwrap_or_else(|| item.clone());
        let Some(candidate) = parse_hc_terminal_detail(&detail, list_agent) else {
            continue;
        };
        if is_adoptable_agent_terminal(&detail, &candidate) {
            out.push(candidate);
        }
    }
    out
}

/// Adopt a live `herdr-core` (`hc`) terminal into a new Beam session.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn adopt_herdr_core_terminal(
    state: &AppState,
    target: &str,
    cli_id: &str,
    cli_bin: &str,
    title: Option<String>,
    lark_app_id: Option<String>,
    chat_id: Option<String>,
    chat_type: Option<String>,
    root_message_id: Option<String>,
    scope: SessionScope,
    thread_id: Option<String>,
    owner_open_id: Option<String>,
) -> Result<(StatusCode, Json<SessionSummary>), (StatusCode, String)> {
    let bin = beam_core::herdr_core::resolve_hc_bin().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "herdr-core (`hc`) binary not found".to_string(),
        )
    })?;
    let detail = fetch_hc_terminal(&bin, target)?;
    if detail.get("state").and_then(serde_json::Value::as_str) != Some("live") {
        return Err((
            StatusCode::CONFLICT,
            format!("herdr-core terminal {target} is not live"),
        ));
    }
    if is_beam_managed_terminal(&detail) {
        return Err((
            StatusCode::CONFLICT,
            format!("herdr-core terminal {target} is managed by beam"),
        ));
    }
    let candidate = parse_hc_terminal_detail(&detail, None).ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            format!("herdr-core terminal {target} not found"),
        )
    })?;

    let session_id = Uuid::new_v4().to_string();
    let effective_cli_id = cli_id.to_string();
    let mut adopted_from = AdoptedFrom {
        backend_kind: BackendKind::HerdrCore,
        tmux_target: None,
        zellij_session: None,
        zellij_pane_id: None,
        herdr_workspace_id: None,
        herdr_pane_id: None,
        herdr_core_terminal: Some(candidate.address.clone()),
        original_cli_pid: candidate.cli_pid.unwrap_or(0),
        session_id: None,
        cli_id: Some(effective_cli_id.clone()),
        cwd: candidate.cwd.clone(),
        pane_cols: candidate.cols,
        pane_rows: candidate.rows,
    };
    let adopted_cli_session_id =
        resolve_opencode_adopt_session(&effective_cli_id, &adopted_from.cwd);
    if let Some(cli_session_id) = adopted_cli_session_id.clone() {
        adopted_from.session_id = Some(cli_session_id);
    }

    let lark_app_id = lark_app_id.unwrap_or_else(|| "local".to_string());
    let chat_id = chat_id.unwrap_or_else(|| "local".to_string());
    let root_message_id = root_message_id.unwrap_or_else(|| session_id.clone());
    let lark_app_secret = state
        .bots
        .get(&lark_app_id)
        .map(|bot| bot.lark_app_secret.clone())
        .unwrap_or_default();

    let session = Session {
        worker_generation: 0,
        session_id: session_id.clone(),
        backend_kind: BackendKind::HerdrCore,
        herdr_session: None,
        herdr_workspace_id: None,
        herdr_pane_id: None,
        herdr_core_terminal: Some(candidate.address.clone()),
        title: title.unwrap_or_else(|| format!("adopt hc:{}", candidate.address)),
        chat_id: chat_id.clone(),
        chat_type: chat_type.clone(),
        root_message_id: root_message_id.clone(),
        quote_target_id: None,
        scope,
        status: SessionStatus::Active,
        created_at: Utc::now(),
        closed_at: None,
        working_dir: Some(candidate.cwd.clone()),
        lark_app_id: lark_app_id.clone(),
        owner_open_id: owner_open_id.clone(),
        quote_target_sender_open_id: owner_open_id.clone(),
        worker_pid: None,
        cli_id: Some(effective_cli_id.clone()),
        cli_bin: Some(cli_bin.to_string()),
        cgroup_slice: None,
        cli_args: Vec::new(),
        cli_session_id: adopted_cli_session_id.clone(),
        last_cli_input: None,
        stream_card_id: None,
        stream_card_nonce: None,
        display_mode: None,
        current_screen: None,
        last_screen_status: None,
        usage_limit: None,
        current_image_key: None,
        tui_prompt_card_id: None,
        tui_prompt_options: Vec::new(),
        tui_prompt_multi_select: None,
        tui_toggled_indices: Vec::new(),
        pending_response_card_id: None,
        pending_response_card_state: None,
        pending_response_card_turn_id: None,
        last_patched_response_card_id: None,
        terminal_url: None,
        last_final_output_turn_id: None,
        last_final_output: None,
        adopted_from: Some(adopted_from.clone()),
        bot_name: None,
        bot_open_id: None,
        disable_cli_bypass: false,
        initial_prompt: None,
        model: None,
        locale: None,
        resume_session_id: None,
        thread_id: thread_id.clone(),
        agent_attention: None,
        current_turn_id: None,
    };
    {
        let snapshot = {
            let mut sessions = state.sessions.lock().await;
            sessions.insert(session_id.clone(), session.clone());
            sessions.clone()
        };
        persist_sessions(state, &snapshot)
            .await
            .map_err(internal_error)?;
    }

    let init = InitConfig {
        worker_generation: 0,
        session_id: session_id.clone(),
        backend_kind: BackendKind::HerdrCore,
        herdr_session: None,
        herdr_workspace_id: None,
        herdr_pane_id: None,
        herdr_core_terminal: Some(candidate.address.clone()),
        title: session.title.clone(),
        chat_id: session.chat_id.clone(),
        root_message_id: session.root_message_id.clone(),
        working_dir: adopted_from.cwd.clone(),
        cli_id: effective_cli_id,
        cli_bin: cli_bin.to_string(),
        cgroup_slice: None,
        cli_args: Vec::new(),
        prompt: String::new(),
        resume: false,
        cli_session_id: adopted_cli_session_id,
        lark_app_id,
        lark_app_secret,
        prompt_turn_id: None,
        owner_open_id,
        adopted_from: Some(adopted_from),
        adopt_restored_from_metadata: false,
        bot_name: None,
        bot_open_id: None,
        disable_cli_bypass: false,
        initial_prompt: None,
        model: None,
        locale: None,
        resume_session_id: None,
    };
    spawn_worker(state.clone(), session.clone(), init)
        .await
        .map_err(internal_error)?;
    Ok((StatusCode::CREATED, Json(SessionSummary::from(&session))))
}

/// Dispatch handler for `LarkEventOutcome::AdoptHerdrCore`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch_herdr_core_adopt_reply(
    state: &AppState,
    bot: &BotConfig,
    message_id: &str,
    app_id: &str,
    chat_id: &str,
    chat_type: Option<String>,
    scope: SessionScope,
    thread_id: Option<String>,
    sender_open_id: Option<String>,
    target: &str,
) -> Result<Json<Value>, (StatusCode, String)> {
    let target = target.trim();
    let result = adopt_herdr_core_terminal(
        state,
        target,
        &bot.cli_id,
        &bot.cli_bin.clone().unwrap_or_else(|| bot.cli_id.clone()),
        Some(format!("adopt hc:{target}")),
        Some(app_id.to_string()),
        Some(chat_id.to_string()),
        chat_type,
        Some(message_id.to_string()),
        scope,
        thread_id,
        sender_open_id,
    )
    .await;
    let reply_in_thread = scope == SessionScope::Thread;
    match result {
        Ok((_, Json(session))) => {
            let reply = build_adopt_zellij_result_reply(Ok(&session));
            if let Err(err) =
                lark_reply_message_with_opts(state, bot, message_id, &reply, reply_in_thread).await
            {
                error!("adopt herdr-core result reply failed: {}", err);
            }
        }
        Err((_, err)) => {
            let reply = build_adopt_zellij_result_reply(Err(err.as_str()));
            if let Err(send_err) =
                lark_reply_message_with_opts(state, bot, message_id, &reply, reply_in_thread).await
            {
                error!("adopt herdr-core result reply failed: {}", send_err);
            }
        }
    }
    Ok(Json(serde_json::json!({ "ok": true })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_hc_terminal_detail_extracts_codex_candidate() {
        let detail = serde_json::json!({
            "address": "t7",
            "name": "review",
            "state": "live",
            "status": "idle",
            "reported": true,
            "pid": 100,
            "cwd": "/repo",
            "cols": 200,
            "rows": 120,
            "argv": ["codex", "--no-daemon"],
            "foreground": {
                "pid": 205,
                "name": "node",
                "argv": ["node", "/usr/local/bin/codex"],
                "cwd": "/repo/sub"
            },
            "labels": {}
        });
        let cand = parse_hc_terminal_detail(&detail, Some("codex")).expect("candidate");
        assert_eq!(cand.address, "t7");
        assert_eq!(cand.name.as_deref(), Some("review"));
        assert_eq!(cand.title, "review (codex)");
        assert_eq!(cand.cli_id.as_deref(), Some("codex"));
        assert_eq!(cand.cli_pid, Some(205));
        assert_eq!(cand.cwd, "/repo/sub");
        assert_eq!(cand.cols, Some(200));
        assert_eq!(cand.rows, Some(120));
        assert!(is_adoptable_agent_terminal(&detail, &cand));
    }

    #[test]
    fn parse_hc_terminal_detail_skips_finished_and_beam_managed() {
        let finished = serde_json::json!({
            "address": "t1",
            "state": "finished",
            "cwd": "/tmp",
            "labels": {}
        });
        assert!(parse_hc_terminal_detail(&finished, None).is_none());

        let managed = serde_json::json!({
            "address": "t2",
            "name": "beam-12345678",
            "state": "live",
            "cwd": "/tmp",
            "labels": {}
        });
        assert!(parse_hc_terminal_detail(&managed, Some("codex")).is_none());

        let labeled = serde_json::json!({
            "address": "t3",
            "state": "live",
            "cwd": "/tmp",
            "labels": {"beam_managed": "true"}
        });
        assert!(parse_hc_terminal_detail(&labeled, Some("codex")).is_none());
    }

    #[test]
    fn plain_shell_without_status_is_filtered_from_adopt_list() {
        let shell = serde_json::json!({
            "address": "t4",
            "name": "my-sh",
            "state": "live",
            "status": null,
            "reported": false,
            "pid": 50,
            "cwd": "/tmp",
            "argv": ["sh", "-i"],
            "foreground": {"pid": 50, "name": "sh", "argv": ["sh", "-i"], "cwd": "/tmp"},
            "labels": {}
        });
        let cand = parse_hc_terminal_detail(&shell, Some("sh")).expect("live detail parses");
        assert_eq!(cand.cli_id, None);
        assert!(!is_adoptable_agent_terminal(&shell, &cand));
    }

    #[test]
    fn classify_adopt_herdr_core_supports_hc_and_herdr_core_prefixes() {
        assert_eq!(
            classify_lark_text_action("/adopt hc:t7", false),
            LarkTextAction::AdoptHerdrCore("t7".to_string())
        );
        assert_eq!(
            classify_lark_text_action("/adopt HC:vps/t3", false),
            LarkTextAction::AdoptHerdrCore("vps/t3".to_string())
        );
        assert_eq!(
            classify_lark_text_action("/adopt herdr-core:review", false),
            LarkTextAction::AdoptHerdrCore("review".to_string())
        );
        assert_eq!(
            classify_lark_text_action("/adopt herdr_core:t2", false),
            LarkTextAction::AdoptHerdrCore("t2".to_string())
        );
    }

    #[test]
    fn herdr_core_readiness_and_identity_persist_across_ready() {
        let mut session = crate::tests::test_helpers::make_session("hc-ready");
        session.status = SessionStatus::Active;
        session.backend_kind = BackendKind::HerdrCore;
        session.terminal_url = None;
        assert!(!session_card_ready(&session));
        assert!(!crate::worker_health::worker_ready_reported(&session));

        session.herdr_core_terminal = Some("t7".to_string());
        assert!(session_card_ready(&session));
        assert!(crate::worker_health::worker_ready_reported(&session));

        crate::backend::apply_ready_identity(
            &mut session,
            BackendKind::HerdrCore,
            None,
            None,
            None,
            Some("http://should-not-be-set".to_string()),
        );
        assert_eq!(session.herdr_core_terminal.as_deref(), Some("t7"));
        assert!(session.terminal_url.is_none());

        crate::backend::apply_ready_identity(
            &mut session,
            BackendKind::HerdrCore,
            None,
            None,
            Some("vps/t3".to_string()),
            None,
        );
        assert_eq!(session.herdr_core_terminal.as_deref(), Some("vps/t3"));
    }

    #[test]
    fn already_attached_reply_formats_herdr_core_and_herdr_targets() {
        let mut hc_session = crate::tests::test_helpers::make_session("hc-attached");
        hc_session.adopted_from = Some(AdoptedFrom {
            backend_kind: BackendKind::HerdrCore,
            tmux_target: None,
            zellij_session: None,
            zellij_pane_id: None,
            herdr_workspace_id: None,
            herdr_pane_id: None,
            herdr_core_terminal: Some("t7".to_string()),
            original_cli_pid: 123,
            session_id: None,
            cli_id: Some("codex".to_string()),
            cwd: "/repo".to_string(),
            pane_cols: None,
            pane_rows: None,
        });
        assert_eq!(
            build_adopt_already_attached_reply(&hc_session),
            "session already adopted from codex (hc:t7)\ndisconnect it before running /adopt again"
        );

        let mut herdr_session = crate::tests::test_helpers::make_session("herdr-attached");
        herdr_session.adopted_from = Some(AdoptedFrom {
            backend_kind: BackendKind::Herdr,
            tmux_target: None,
            zellij_session: None,
            zellij_pane_id: None,
            herdr_workspace_id: Some("w1".to_string()),
            herdr_pane_id: Some("w1:p1".to_string()),
            herdr_core_terminal: None,
            original_cli_pid: 456,
            session_id: None,
            cli_id: Some("claude-code".to_string()),
            cwd: "/repo".to_string(),
            pane_cols: None,
            pane_rows: None,
        });
        assert_eq!(
            build_adopt_already_attached_reply(&herdr_session),
            "session already adopted from claude-code (herdr:w1:p1)\ndisconnect it before running /adopt again"
        );
    }

    #[test]
    fn append_herdr_core_adopt_post_content_emits_valid_paragraphs() {
        let base = serde_json::json!({ "zh_cn": { "title": "", "content": [] } }).to_string();
        let items = vec![HerdrCoreAdoptCandidate {
            address: "t7".to_string(),
            name: Some("review".to_string()),
            title: "review (codex)".to_string(),
            agent: Some("codex".to_string()),
            cwd: "/home/user/beam".to_string(),
            cli_id: Some("codex".to_string()),
            cli_pid: Some(42),
            cols: Some(200),
            rows: Some(120),
        }];
        let content = append_herdr_core_adopt_post_content(base, &items);
        let value: serde_json::Value = serde_json::from_str(&content).expect("valid post json");
        let paragraphs = value
            .pointer("/zh_cn/content")
            .and_then(serde_json::Value::as_array)
            .expect("post content array");
        for paragraph in paragraphs {
            assert!(
                paragraph.is_array(),
                "each post paragraph must be an array of elements, got: {paragraph}"
            );
        }
        assert!(content.contains("/adopt hc:t7"));
    }
}
