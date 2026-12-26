use crate::*;
use anyhow::{Context, Result, bail};

pub(crate) fn find_runtime(paths: &BeamPaths) -> Result<DaemonRuntimeState> {
    let raw = std::fs::read(paths.runtime_state_json()).with_context(|| {
        format!(
            "daemon state not found at {}",
            paths.runtime_state_json().display()
        )
    })?;
    Ok(serde_json::from_slice(&raw)?)
}

pub(crate) struct ApiClient {
    http: Client,
    base: String,
    key: Option<String>,
}

impl ApiClient {
    pub(crate) fn base(&self) -> &str {
        &self.base
    }

    pub(crate) fn get(&self, url: String) -> SignedBuilder {
        SignedBuilder::new(self.http.clone(), self.http.get(url), self.key.clone())
    }

    pub(crate) fn post(&self, url: String) -> SignedBuilder {
        SignedBuilder::new(self.http.clone(), self.http.post(url), self.key.clone())
    }

    pub(crate) fn patch(&self, url: String) -> SignedBuilder {
        SignedBuilder::new(self.http.clone(), self.http.patch(url), self.key.clone())
    }

    pub(crate) fn delete(&self, url: String) -> SignedBuilder {
        SignedBuilder::new(self.http.clone(), self.http.delete(url), self.key.clone())
    }
}

/// RequestBuilder wrapper whose `send` HMAC-signs the built request with the
/// local api token (when available). The signature covers method, path+query,
/// and the body hash, so the token itself never appears on the wire.
pub(crate) struct SignedBuilder {
    http: Client,
    inner: reqwest::RequestBuilder,
    key: Option<String>,
}

impl SignedBuilder {
    fn new(http: Client, inner: reqwest::RequestBuilder, key: Option<String>) -> Self {
        Self { http, inner, key }
    }

    pub(crate) fn json<T: serde::Serialize + ?Sized>(self, value: &T) -> Self {
        Self::new(self.http, self.inner.json(value), self.key)
    }

    pub(crate) fn query<T: serde::Serialize + ?Sized>(self, value: &T) -> Self {
        Self::new(self.http, self.inner.query(value), self.key)
    }

    pub(crate) fn header(self, key: &str, value: String) -> Self {
        Self::new(self.http, self.inner.header(key, value), self.key)
    }

    pub(crate) async fn send(self) -> Result<reqwest::Response> {
        let mut request = self.inner.build()?;
        if let Some(key) = self.key.as_deref() {
            sign_built_request(&mut request, key)?;
        }
        Ok(self.http.execute(request).await?)
    }
}

fn sign_built_request(request: &mut reqwest::Request, key: &str) -> Result<()> {
    use beam_core::api_token::{
        SIG_HEADER, SIG_NONCE_HEADER, SIG_TIMESTAMP_HEADER, generate_sig_nonce, now_unix_secs,
        sign_request,
    };
    let body_bytes: &[u8] = match request.body() {
        None => &[],
        Some(body) => match body.as_bytes() {
            Some(bytes) => bytes,
            // Streaming/multipart bodies cannot be hashed; send unsigned.
            None => return Ok(()),
        },
    };
    let method = request.method().as_str().to_string();
    let url = request.url().clone();
    let path_query = match url.query() {
        Some(query) => format!("{}?{}", url.path(), query),
        None => url.path().to_string(),
    };
    let ts = now_unix_secs();
    let nonce = generate_sig_nonce();
    let sig = sign_request(key, ts, &nonce, &method, &path_query, body_bytes);
    let headers = request.headers_mut();
    headers.insert(
        SIG_TIMESTAMP_HEADER,
        reqwest::header::HeaderValue::from_str(&ts.to_string())?,
    );
    headers.insert(
        SIG_NONCE_HEADER,
        reqwest::header::HeaderValue::from_str(&nonce)?,
    );
    headers.insert(SIG_HEADER, reqwest::header::HeaderValue::from_str(&sig)?);
    Ok(())
}

#[cfg(unix)]
fn uds_socket_live(path: &Path) -> bool {
    path.exists() && std::os::unix::net::UnixStream::connect(path).is_ok()
}

pub(crate) fn build_http_transport(paths: &BeamPaths) -> Result<(Client, String)> {
    #[cfg(unix)]
    {
        let sock = paths.daemon_socket();
        if uds_socket_live(&sock) {
            let http = Client::builder().unix_socket(sock).build()?;
            return Ok((http, "http://localhost".to_string()));
        }
    }
    let runtime = find_runtime(paths)?;
    Ok((Client::new(), format!("http://{}", runtime.api_addr)))
}

pub(crate) async fn api_client(paths: &BeamPaths) -> Result<ApiClient> {
    let (http, base) = build_http_transport(paths)?;
    // Load the local api token (written and rotated daily by the daemon) to
    // HMAC-sign requests; the token itself is never sent.
    let key = beam_core::api_token::read_api_token(paths);
    Ok(ApiClient { http, base, key })
}

pub(crate) fn resolve_session_owner_approver(
    paths: &BeamPaths,
    session_id: &str,
) -> Option<String> {
    let raw = std::fs::read(paths.session_store_json()).ok()?;
    let sessions =
        serde_json::from_slice::<std::collections::HashMap<String, Session>>(&raw).ok()?;
    sessions
        .get(session_id)
        .and_then(|session| session.owner_open_id.as_ref())
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

pub(crate) async fn post_ask(
    paths: &BeamPaths,
    body: &serde_json::Value,
) -> Result<serde_json::Value> {
    let api = api_client(paths).await?;
    let auth = api.get(format!("{}/api/auth", api.base())).send().await?;
    let auth_json: serde_json::Value = auth.json().await?;
    let dashboard_token = auth_json
        .get("token")
        .and_then(|v| v.as_str())
        .filter(|value| !value.trim().is_empty())
        .map(|value| value.to_string());
    tracing::info!(
        session_id = body
            .get("sessionId")
            .and_then(|v| v.as_str())
            .unwrap_or_default(),
        chat_id = body
            .get("chatId")
            .and_then(|v| v.as_str())
            .unwrap_or_default(),
        lark_app_id = body
            .get("larkAppId")
            .and_then(|v| v.as_str())
            .unwrap_or_default(),
        approvers = body
            .get("approvers")
            .and_then(|v| v.as_array())
            .map(|arr| arr.len())
            .unwrap_or(0),
        "beam hook submitting ask request"
    );
    let mut body = body.clone();
    let needs_approver = body
        .get("approvers")
        .and_then(|value| value.as_array())
        .map(|arr| {
            arr.iter()
                .all(|value| value.as_str().unwrap_or("").trim().is_empty())
        })
        .unwrap_or(true);
    if needs_approver
        && let Some(session_id) = body.get("sessionId").and_then(|value| value.as_str())
        && let Some(owner_open_id) = resolve_session_owner_approver(paths, session_id)
        && let Some(obj) = body.as_object_mut()
    {
        obj.insert("approvers".to_string(), serde_json::json!([owner_open_id]));
    }
    let resp = api
        .post(format!("{}/api/asks", api.base()))
        .header("x-dashboard-token", dashboard_token.unwrap_or_default())
        .json(&body)
        .send()
        .await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        tracing::warn!(%status, error = %text, "beam hook ask submission failed");
        bail!("{}", text);
    }
    let result = resp.json().await?;
    tracing::info!("beam hook ask request accepted");
    Ok(result)
}

fn extract_beam_session_id_tag(text: &str) -> Option<String> {
    const OPEN: &str = "<session_id>";
    const CLOSE: &str = "</session_id>";
    let mut best = None;
    let mut rest = text;
    while let Some(start) = rest.find(OPEN) {
        let after_open = &rest[start + OPEN.len()..];
        let Some(end) = after_open.find(CLOSE) else {
            break;
        };
        let candidate = after_open[..end].trim();
        if !candidate.is_empty()
            && candidate.len() <= 128
            && !candidate.contains(char::is_whitespace)
        {
            best = Some(candidate.to_string());
        }
        rest = &after_open[end + CLOSE.len()..];
    }
    best
}

fn find_active_session_from_antigravity_payload(
    payload: &serde_json::Value,
    sessions: &std::collections::HashMap<String, Session>,
) -> Option<String> {
    let is_active = |id: &str| {
        sessions
            .get(id)
            .is_some_and(|session| session.status == SessionStatus::Active)
    };
    if let Some(last_input) = payload.get("lastUserInput").and_then(|v| v.as_str())
        && let Some(id) = extract_beam_session_id_tag(last_input)
        && is_active(&id)
    {
        return Some(id);
    }

    // Subsequent turns typed directly in the terminal won't carry
    // `<session_id>` in `lastUserInput`; scan USER_INPUT records in the
    // conversation's transcript for an earlier Beam-injected `<session_id>`.
    let transcript_path = payload
        .get("transcriptPath")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let file = std::fs::File::open(transcript_path).ok()?;
    let mut reader = std::io::BufReader::new(file);
    let mut line = String::new();
    let mut bytes_read: usize = 0;
    const MAX_TRANSCRIPT_SCAN_BYTES: usize = 16 * 1024 * 1024;
    let mut matched = None;
    loop {
        line.clear();
        let n = std::io::BufRead::read_line(&mut reader, &mut line).ok()?;
        if n == 0 {
            break;
        }
        bytes_read = bytes_read.saturating_add(n);
        if bytes_read > MAX_TRANSCRIPT_SCAN_BYTES {
            break;
        }
        if !line.contains("session_id") {
            continue;
        }
        let Ok(entry) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        let is_user_entry = entry.get("type").and_then(|v| v.as_str()) == Some("USER_INPUT")
            || entry.get("role").and_then(|v| v.as_str()) == Some("user");
        if !is_user_entry {
            continue;
        }
        let user_text = entry
            .get("content")
            .and_then(|v| v.as_str())
            .or_else(|| entry.get("display").and_then(|v| v.as_str()));
        if let Some(text) = user_text
            && let Some(id) = extract_beam_session_id_tag(text)
            && is_active(&id)
        {
            matched = Some(id);
        }
    }
    matched
}

pub(crate) fn resolve_ask_context(
    cli_id: &str,
    paths: &BeamPaths,
    payload: &serde_json::Value,
) -> Result<(String, String, String, Option<String>)> {
    let payload_cli_session_id = payload
        .get("sessionID")
        .and_then(|v| v.as_str())
        .or_else(|| payload.get("sessionId").and_then(|v| v.as_str()))
        .or_else(|| payload.get("conversationId").and_then(|v| v.as_str()))
        .or_else(|| payload.get("conversation_id").and_then(|v| v.as_str()))
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());

    let mut chat_id = std::env::var("BEAM_CHAT_ID")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let mut lark_app_id = std::env::var("BEAM_LARK_APP_ID")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let mut root_message_id = std::env::var("BEAM_ROOT_MESSAGE_ID")
        .ok()
        .and_then(|value| {
            let value = value.trim().to_string();
            if value.is_empty() { None } else { Some(value) }
        });

    let sessions = std::fs::read_to_string(paths.session_store_json())
        .ok()
        .and_then(|raw| {
            serde_json::from_str::<std::collections::HashMap<String, Session>>(&raw).ok()
        })
        .unwrap_or_default();

    let mut session_id = None;
    if let Some(cli_session_id) = payload_cli_session_id.as_deref()
        && let Some((beam_session_id, _)) = sessions
            .iter()
            .filter(|(_, session)| session.cli_session_id.as_deref() == Some(cli_session_id))
            .max_by_key(|(_, session)| {
                (session.status == SessionStatus::Active, session.created_at)
            })
    {
        session_id = Some(beam_session_id.clone());
    }

    if session_id.is_none()
        && cli_id == "antigravity"
        && let Some(found) = find_active_session_from_antigravity_payload(payload, &sessions)
    {
        session_id = Some(found);
    }

    if session_id.is_none()
        && let Ok(found) = discover_session_id(paths)
    {
        session_id = Some(found);
    }

    if session_id.is_none() && cli_id == "opencode" {
        let active_sessions = sessions
            .iter()
            .filter(|(_, session)| {
                session.cli_id.as_deref() == Some("opencode")
                    && session.status == SessionStatus::Active
            })
            .collect::<Vec<_>>();
        if active_sessions.len() == 1 {
            session_id = Some(active_sessions[0].0.clone());
        }
    }

    let Some(session_id) = session_id else {
        bail!(
            "could not resolve beam session id for hook cli_id={}",
            cli_id
        );
    };

    if (chat_id.is_none() || lark_app_id.is_none() || root_message_id.is_none())
        && let Some(session) = sessions.get(&session_id)
    {
        chat_id.get_or_insert_with(|| session.chat_id.clone());
        lark_app_id.get_or_insert_with(|| session.lark_app_id.clone());
        if root_message_id.is_none() {
            let value = session.root_message_id.trim().to_string();
            if !value.is_empty() {
                root_message_id = Some(value);
            }
        }
    }

    let chat_id = chat_id
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow::anyhow!("unable to resolve chat_id for session {}", session_id))?;
    let lark_app_id = lark_app_id
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!("unable to resolve lark_app_id for session {}", session_id)
        })?;

    Ok((session_id, chat_id, lark_app_id, root_message_id))
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn find_active_session_by_mux_id(
    paths: &BeamPaths,
    hc_terminal_id: Option<&str>,
    herdr_pane_id: Option<&str>,
) -> Option<String> {
    let hc_id = hc_terminal_id.map(str::trim).filter(|s| !s.is_empty());
    let pane_id = herdr_pane_id.map(str::trim).filter(|s| !s.is_empty());
    if hc_id.is_none() && pane_id.is_none() {
        return None;
    }
    let raw = std::fs::read_to_string(paths.session_store_json()).ok()?;
    let sessions = serde_json::from_str::<std::collections::HashMap<String, Session>>(&raw).ok()?;

    let find_best = |predicate: &dyn Fn(&Session) -> bool| -> Option<String> {
        sessions
            .iter()
            .filter(|(_, session)| session.status == SessionStatus::Active && predicate(session))
            .max_by_key(|(_, session)| session.created_at)
            .map(|(session_id, _)| session_id.clone())
    };

    if let Some(target_hc) = hc_id
        && let Some(found) = find_best(&|session| {
            session.herdr_core_terminal.as_deref() == Some(target_hc)
                || session
                    .adopted_from
                    .as_ref()
                    .and_then(|adopted| adopted.herdr_core_terminal.as_deref())
                    == Some(target_hc)
        })
    {
        return Some(found);
    }

    if let Some(target_pane) = pane_id
        && let Some(found) = find_best(&|session| {
            session.herdr_pane_id.as_deref() == Some(target_pane)
                || session
                    .adopted_from
                    .as_ref()
                    .and_then(|adopted| adopted.herdr_pane_id.as_deref())
                    == Some(target_pane)
        })
    {
        return Some(found);
    }

    None
}

pub(crate) fn discover_session_id_with_env(
    paths: &BeamPaths,
    pid: u32,
    env_session_id: Option<&str>,
    hc_terminal_id: Option<&str>,
    herdr_pane_id: Option<&str>,
) -> Result<String> {
    if let Some(value) = env_session_id.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(value.to_string());
    }
    if let Some(session_id) = find_active_session_by_mux_id(paths, hc_terminal_id, herdr_pane_id) {
        return Ok(session_id);
    }
    discover_session_id_from_pid(paths, pid, None)
}

pub(crate) fn discover_session_id(paths: &BeamPaths) -> Result<String> {
    let env_session_id = non_empty_env("BEAM_SESSION_ID");
    let hc_terminal_id = non_empty_env("HC_TERMINAL_ID");
    let herdr_pane_id = non_empty_env("HERDR_PANE_ID");
    discover_session_id_with_env(
        paths,
        std::process::id(),
        env_session_id.as_deref(),
        hc_terminal_id.as_deref(),
        herdr_pane_id.as_deref(),
    )
}

pub(crate) fn resolve_cli_session_id(
    paths: &BeamPaths,
    explicit: Option<String>,
) -> Result<String> {
    match explicit {
        Some(value) if !value.trim().is_empty() => Ok(value.trim().to_string()),
        _ => discover_session_id(paths).map_err(|_| {
            anyhow::anyhow!(
                "无法推断 session-id。请在 beam 会话里的 CLI 中运行，或传 --session-id <id>。"
            )
        }),
    }
}

pub(crate) fn discover_session_id_from_pid(
    paths: &BeamPaths,
    mut pid: u32,
    env_session_id: Option<&str>,
) -> Result<String> {
    if let Some(value) = env_session_id {
        return Ok(value.to_string());
    }

    let markers = paths.cli_pid_markers_dir();
    loop {
        let candidate = markers.join(pid.to_string());
        if let Ok(raw) = std::fs::read_to_string(&candidate) {
            let session_id = raw.trim().to_string();
            if !session_id.is_empty() {
                return Ok(session_id);
            }
        }

        let stat_path = format!("/proc/{}/stat", pid);
        let stat = match std::fs::read_to_string(stat_path) {
            Ok(stat) => stat,
            Err(_) => break,
        };
        let end = match stat.rfind(')') {
            Some(end) => end,
            None => break,
        };
        let rest = stat.get(end + 2..).unwrap_or_default();
        let mut parts = rest.split_whitespace();
        let _state = parts.next();
        let ppid = match parts.next().and_then(|value| value.parse::<u32>().ok()) {
            Some(ppid) if ppid > 1 && ppid != pid => ppid,
            _ => break,
        };
        pid = ppid;
    }

    bail!("could not infer session id from BEAM_SESSION_ID or cli pid markers")
}

pub(crate) fn read_send_content(content: Option<String>) -> Result<String> {
    if let Some(content) = content {
        return Ok(content);
    }
    let mut body = String::new();
    use std::io::Read;
    std::io::stdin().read_to_string(&mut body)?;
    let body = body.trim_end().to_string();
    if body.is_empty() {
        bail!("send content is empty");
    }
    Ok(body)
}

fn emit_passthrough(cli_id: &str, payload: &serde_json::Value) {
    if let Ok(directive) = ask_hook::passthrough(cli_id, payload)
        && !directive.is_empty()
    {
        println!("{directive}");
    }
}

pub(crate) async fn cmd_hook(cli_id: Option<String>, paths: &BeamPaths) -> Result<()> {
    let Some(cli_id) = cli_id.filter(|id| !id.trim().is_empty()) else {
        eprintln!("Usage: beam hook <cliId|install>");
        std::process::exit(1);
    };

    if cli_id == "install" {
        let installed = hook_setup::install_hooks_report()?;
        for path in installed {
            println!("installed {}", path.display());
        }
        return Ok(());
    }

    use std::io::Read;
    let mut sink = String::new();
    let _ = std::io::stdin().read_to_string(&mut sink);
    let payload: serde_json::Value = match serde_json::from_str(&sink) {
        Ok(value) => value,
        Err(_) => {
            emit_passthrough(&cli_id, &serde_json::Value::Null);
            return Ok(());
        }
    };
    let Some(parsed) = ask_hook::parse_questions(&cli_id, &payload) else {
        emit_passthrough(&cli_id, &payload);
        return Ok(());
    };
    let (session_id, chat_id, lark_app_id, root_message_id) =
        match resolve_ask_context(&cli_id, paths, &payload) {
            Ok(value) => value,
            Err(err) => {
                tracing::warn!(error = %err, "beam hook ask context not resolved");
                emit_passthrough(&cli_id, &payload);
                return Ok(());
            }
        };
    let body = serde_json::json!({
        "sessionId": session_id,
        "chatId": chat_id,
        "larkAppId": lark_app_id,
        "rootMessageId": root_message_id,
        "questions": parsed.questions.iter().map(|q| serde_json::json!({
            "prompt": q.prompt,
            "options": q.options,
            "multiSelect": q.multi_select,
        })).collect::<Vec<_>>(),
        "timeoutMs": 3_600_000u64,
        "approvers": [],
    });
    let result = match post_ask(paths, &body).await {
        Ok(value) => value,
        Err(_) => {
            emit_passthrough(&cli_id, &payload);
            return Ok(());
        }
    };
    let ask_result: beam_core::AskResult = match serde_json::from_value(result) {
        Ok(value) => value,
        Err(_) => {
            emit_passthrough(&cli_id, &payload);
            return Ok(());
        }
    };
    match ask_result {
        beam_core::AskResult::Answered { answers, .. } => {
            let directive = ask_hook::format_answer(&cli_id, &answers, &parsed)?;
            if !directive.is_empty() {
                println!("{directive}");
            }
        }
        _ => emit_passthrough(&cli_id, &payload),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "beam-hook-ctx-{label}-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ))
    }

    fn write_sessions(paths: &BeamPaths, value: serde_json::Value) {
        std::fs::create_dir_all(paths.sessions_dir()).expect("sessions dir");
        std::fs::write(
            paths.session_store_json(),
            serde_json::to_string_pretty(&value).expect("serialize sessions"),
        )
        .expect("write sessions");
    }

    fn session_fixture(
        session_id: &str,
        cli_id: &str,
        status: &str,
        cli_session_id: Option<&str>,
    ) -> serde_json::Value {
        serde_json::json!({
            "session_id": session_id,
            "title": session_id,
            "chat_id": format!("oc_{session_id}"),
            "root_message_id": format!("om_{session_id}"),
            "lark_app_id": format!("app_{session_id}"),
            "working_dir": "/tmp",
            "cli_id": cli_id,
            "cli_bin": cli_id,
            "cli_session_id": cli_session_id,
            "scope": "thread",
            "status": status,
            "worker_pid": null,
            "worker_unresponsive": false,
            "terminal_url": null,
            "backend_kind": "zellij",
            "worker_generation": 0,
            "created_at": "2026-12-26T09:00:00Z"
        })
    }

    #[test]
    fn resolve_ask_context_matches_antigravity_conversation_last_input_and_transcript() {
        let root = temp_root("agy");
        let paths = BeamPaths::from_root(root.clone());
        write_sessions(
            &paths,
            serde_json::json!({
                "sess-agy-active": session_fixture("sess-agy-active", "antigravity", "active", Some("conv-known")),
                "sess-agy-closed": session_fixture("sess-agy-closed", "antigravity", "closed", None),
                "sess-opencode": session_fixture("sess-opencode", "opencode", "active", None),
            }),
        );

        // 1. Matches by conversationId against cli_session_id.
        let by_conv = resolve_ask_context(
            "antigravity",
            &paths,
            &serde_json::json!({ "conversationId": "conv-known" }),
        )
        .expect("match by conversationId");
        assert_eq!(by_conv.0, "sess-agy-active");

        // 2. Matches by <session_id> tag in lastUserInput.
        let by_last_input = resolve_ask_context(
            "antigravity",
            &paths,
            &serde_json::json!({
                "conversationId": "conv-unknown",
                "lastUserInput": "<user_message>hi</user_message>\n<session_id>sess-agy-active</session_id>"
            }),
        )
        .expect("match by lastUserInput");
        assert_eq!(by_last_input.0, "sess-agy-active");

        // 3. Matches by USER_INPUT entry in transcriptPath (ignoring tool outputs and closed sessions).
        let transcript = root.join("transcript.jsonl");
        std::fs::write(
            &transcript,
            [
                serde_json::json!({
                    "type": "USER_INPUT",
                    "content": "<session_id>sess-agy-closed</session_id>"
                })
                .to_string(),
                serde_json::json!({
                    "type": "USER_INPUT",
                    "content": "<user_message>go</user_message>\n<session_id>sess-agy-active</session_id>"
                })
                .to_string(),
                serde_json::json!({
                    "type": "TOOL_OUTPUT",
                    "content": "<session_id>sess-opencode</session_id>"
                })
                .to_string(),
            ]
            .join("\n")
                + "\n",
        )
        .expect("write transcript");

        let by_transcript = resolve_ask_context(
            "antigravity",
            &paths,
            &serde_json::json!({
                "conversationId": "conv-unknown",
                "lastUserInput": "local terminal follow-up",
                "transcriptPath": transcript.to_string_lossy()
            }),
        )
        .expect("match by transcriptPath");
        assert_eq!(by_transcript.0, "sess-agy-active");

        // 4. Local non-beam agy session does NOT hijack the single active opencode session.
        let non_beam = resolve_ask_context(
            "antigravity",
            &paths,
            &serde_json::json!({
                "conversationId": "conv-local",
                "lastUserInput": "plain local prompt"
            }),
        );
        assert!(
            non_beam.is_err(),
            "non-beam antigravity hook must not hijack active opencode session: {non_beam:?}"
        );

        // 5. OpenCode hook still falls back to its single active opencode session.
        let opencode_fallback = resolve_ask_context("opencode", &paths, &serde_json::json!({}))
            .expect("opencode fallback");
        assert_eq!(opencode_fallback.0, "sess-opencode");

        let _ = std::fs::remove_dir_all(root);
    }
}
