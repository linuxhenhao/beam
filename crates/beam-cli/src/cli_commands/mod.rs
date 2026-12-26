use crate::*;
use anyhow::{Result, bail};

mod autostart_command;
mod bot_registry;
mod daemon;
mod hook;
mod migration;
mod preferences;
mod schedule;
mod send;
mod setup;

pub(crate) use autostart_command::cmd_autostart;
pub(crate) use bot_registry::{cmd_bots, daemon_log_path, load_bots};
pub(crate) use daemon::{
    cmd_attach, current_exe, fetch_sessions, print_sessions, spawn_background_daemon,
    wait_for_health,
};
pub(crate) use hook::{
    ApiClient, api_client, build_http_transport, cmd_hook, discover_session_id, find_runtime,
    read_send_content, resolve_cli_session_id,
};
pub(crate) use migration::cmd_migrate;
pub(crate) use preferences::{ask_line, cmd_lang, cmd_voice};
pub(crate) use schedule::cmd_schedule;
pub(crate) use send::build_send_request;
pub(crate) use setup::cmd_setup;

#[cfg(test)]
pub(crate) use bot_registry::{BotInfoEntry, format_bot_info_entries_for_cli};
#[cfg(test)]
pub(crate) use daemon::{active_sessions, format_duration};
#[cfg(test)]
pub(crate) use hook::{discover_session_id_from_pid, discover_session_id_with_env};
#[cfg(test)]
pub(crate) use migration::parse_migrate_flags;
#[cfg(test)]
pub(crate) use send::parse_mention;
#[cfg(test)]
pub(crate) use setup::{
    apply_daemon_backend_choice, bin_candidates_for_cli_id, default_cli_args_for_cli_id,
    parse_cgroup_slice_input, parse_cli_args_input, resolve_allowed_users, setup_backup_file,
    setup_prompts_cgroup_slice,
};

pub(crate) async fn run(command: Command) -> Result<()> {
    match command {
        Command::InternalDaemon => {
            let exe = current_exe()?;
            // Keep CLI ask/permission hook bridges (Claude, OpenCode,
            // Antigravity plugin) in sync with this binary on every daemon
            // start. Writes are idempotent; failures must not block startup.
            match crate::hook_setup::install_hooks_report() {
                Ok(paths) => tracing::info!(count = paths.len(), "cli hook bridges ensured"),
                Err(err) => tracing::warn!(error = %err, "cli hook bridge install had errors"),
            }
            beam_daemon::run(
                BeamPaths::discover()?,
                beam_daemon::RunOptions { worker_exe: exe },
            )
            .await?;
        }
        Command::InternalWorker(args) => {
            beam_worker::run_from_init_path(&args.init_path).await?;
        }
        other => {
            let paths = BeamPaths::discover()?;
            match other {
                Command::Start => {
                    let exe = current_exe()?;
                    spawn_background_daemon(&exe, &paths)?;
                    let health = wait_for_health(&paths).await?;
                    println!("daemon pid={} started_at={}", health.pid, health.started_at);
                }
                Command::Stop => {
                    let api = api_client(&paths).await?;
                    let base = api.base();
                    api.post(format!("{}/shutdown", base)).send().await?;
                    println!("shutdown requested");
                }
                Command::Restart => {
                    if paths.runtime_state_json().exists() {
                        let api = api_client(&paths).await?;
                        let base = api.base();
                        let _ = api.post(format!("{}/shutdown", base)).send().await?;
                        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                    }
                    let exe = current_exe()?;
                    spawn_background_daemon(&exe, &paths)?;
                    let health = wait_for_health(&paths).await?;
                    println!("daemon pid={} started_at={}", health.pid, health.started_at);
                }
                Command::Logs => {
                    let log = daemon_log_path(&paths);
                    let content = std::fs::read_to_string(&log).unwrap_or_default();
                    print!("{}", content);
                }
                Command::Status => {
                    let health = wait_for_health(&paths).await?;
                    println!("daemon pid={} started_at={}", health.pid, health.started_at);
                }
                Command::List { plain: _plain } => {
                    let api = api_client(&paths).await?;
                    let items = fetch_sessions(&api).await?;
                    print_sessions(&items);
                }
                Command::Attach { session_id } => {
                    let api = api_client(&paths).await?;
                    cmd_attach(&api, &session_id).await?;
                }
                Command::Setup => {
                    cmd_setup(&paths).await?;
                }
                Command::Migrate { args } => {
                    cmd_migrate(&paths, args).await?;
                }
                Command::Autostart { args } => {
                    cmd_autostart(&paths, args)?;
                }
                Command::Dashboard => {
                    let runtime = find_runtime(&paths)?;
                    let base = format!("http://{}", runtime.api_addr);
                    let auth = reqwest::Client::new()
                        .get(format!("{}/api/auth", base))
                        .send()
                        .await?;
                    let auth_json: serde_json::Value = auth.json().await?;
                    let url = format!(
                        "{}{}",
                        base,
                        auth_json
                            .get("loginPath")
                            .and_then(|v| v.as_str())
                            .unwrap_or("/dashboard/")
                    );
                    println!("Opening dashboard: {}", url);
                    let _ = std::process::Command::new("xdg-open").arg(url).spawn();
                }
                Command::Schedule { args } => {
                    cmd_schedule(args, &paths).await?;
                }
                Command::Report { content } => {
                    let body = read_send_content(content)?;
                    let session_id = discover_session_id(&paths)?;
                    let api = api_client(&paths).await?;
                    let base = api.base();
                    let resp = api
                        .post(format!("{}/sessions/{}/report", base, session_id))
                        .json(&serde_json::json!({ "content": body }))
                        .send()
                        .await?;
                    if !resp.status().is_success() {
                        bail!("{}", resp.text().await.unwrap_or_default());
                    }
                    let out: serde_json::Value = resp.json().await?;
                    println!("{}", serde_json::to_string_pretty(&out)?);
                }
                Command::Ask { content } => {
                    let body = read_send_content(content)?;
                    let session_id = discover_session_id(&paths)?;
                    let api = api_client(&paths).await?;
                    let base = api.base();
                    let resp = api
                        .post(format!("{}/sessions/{}/input", base, session_id))
                        .json(&SessionInputRequest {
                            content: body,
                            raw: false,
                        })
                        .send()
                        .await?;
                    if !resp.status().is_success() {
                        bail!("{}", resp.text().await.unwrap_or_default());
                    }
                    println!("ask sent to session {}", session_id);
                }
                Command::Hook { cli_id } => {
                    cmd_hook(cli_id, &paths).await?;
                }
                Command::Voice { args } => cmd_voice(args)?,
                Command::Lang { args } => cmd_lang(args)?,
                Command::Workflow { command } => {
                    workflow_cli::handle(command, &paths).await?;
                }
                Command::Send(args) => {
                    let req = build_send_request(args)?;
                    // An immutable turn context carries its own session id, so a
                    // delayed tool does not depend on an inherited/stale
                    // BEAM_SESSION_ID. A bare --turn-id still needs discovery to
                    // build the route, and the daemon validates the turn belongs
                    // to that session.
                    let session_id = match req.turn_context.as_ref() {
                        Some(context) => context.session_id.clone(),
                        None => discover_session_id(&paths)?,
                    };
                    let api = api_client(&paths).await?;
                    let base = api.base();
                    let resp = api
                        .post(format!("{}/sessions/{}/final-output", base, session_id))
                        .json(&req)
                        .send()
                        .await?;
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    if !status.is_success() {
                        bail!("{}", body);
                    }
                    match serde_json::from_str::<beam_core::SendResponse>(&body) {
                        Ok(out) => {
                            let turn = out.turn_id.as_deref().unwrap_or("-");
                            println!(
                                "send {} (turn={}, source={}, publication={})",
                                out.status,
                                turn,
                                out.source.as_str(),
                                out.publication_id
                            );
                        }
                        Err(_) => println!("final output accepted"),
                    }
                }
                Command::History(args) => {
                    let session_id = resolve_cli_session_id(&paths, args.session_id)?;
                    let api = api_client(&paths).await?;
                    let base = api.base();
                    let resp = api
                        .get(format!("{}/sessions/{}/history", base, session_id))
                        .query(&[
                            ("limit", args.limit.to_string()),
                            ("scope", args.scope.clone()),
                        ])
                        .send()
                        .await?;
                    if !resp.status().is_success() {
                        bail!("{}", resp.text().await.unwrap_or_default());
                    }
                    let out: serde_json::Value = resp.json().await?;
                    println!("{}", serde_json::to_string_pretty(&out)?);
                }
                Command::Quoted(args) => {
                    let session_id = resolve_cli_session_id(&paths, args.session_id)?;
                    let api = api_client(&paths).await?;
                    let base = api.base();
                    let resp = api
                        .get(format!(
                            "{}/sessions/{}/quoted/{}",
                            base, session_id, args.message_id
                        ))
                        .send()
                        .await?;
                    if !resp.status().is_success() {
                        bail!("{}", resp.text().await.unwrap_or_default());
                    }
                    let out: serde_json::Value = resp.json().await?;
                    println!("{}", serde_json::to_string_pretty(&out)?);
                }
                Command::Bots { args } => cmd_bots(args, &paths)?,
                Command::Session { command } => {
                    let api = api_client(&paths).await?;
                    let base = api.base();
                    match command {
                        SessionCommand::Create(args) => {
                            let resp = api
                                .post(format!("{}/sessions", base))
                                .json(&CreateSessionRequest {
                                    title: args.title,
                                    cli_id: args.cli_id,
                                    cli_bin: args.cli_bin,
                                    cgroup_slice: None,
                                    cli_args: args.cli_args,
                                    working_dir: args.working_dir,
                                    prompt: args.prompt,
                                })
                                .send()
                                .await?;
                            if !resp.status().is_success() {
                                bail!("{}", resp.text().await.unwrap_or_default());
                            }
                            let session = resp.json::<SessionSummary>().await?;
                            println!("{}", serde_json::to_string_pretty(&session)?);
                        }
                        SessionCommand::List => {
                            let items = fetch_sessions(&api).await?;
                            print_sessions(&items);
                        }
                        SessionCommand::Attach { session_id } => {
                            cmd_attach(&api, &session_id).await?;
                        }
                        SessionCommand::Input(args) => {
                            let resp = api
                                .post(format!("{}/sessions/{}/input", base, args.session_id))
                                .json(&SessionInputRequest {
                                    content: args.content,
                                    raw: args.raw,
                                })
                                .send()
                                .await?;
                            if !resp.status().is_success() {
                                bail!("{}", resp.text().await.unwrap_or_default());
                            }
                            println!("input accepted");
                        }
                        SessionCommand::Refresh { session_id } => {
                            let resp = api
                                .post(format!("{}/sessions/{}/refresh", base, session_id))
                                .send()
                                .await?;
                            if !resp.status().is_success() {
                                bail!("{}", resp.text().await.unwrap_or_default());
                            }
                            println!("refresh requested");
                        }
                        SessionCommand::Restart { session_id, prompt } => {
                            let resp = api
                                .post(format!("{}/sessions/{}/restart", base, session_id))
                                .json(&RestartSessionRequest { prompt })
                                .send()
                                .await?;
                            if !resp.status().is_success() {
                                bail!("{}", resp.text().await.unwrap_or_default());
                            }
                            println!("restart requested");
                        }
                        SessionCommand::Resume { session_id, prompt } => {
                            let resp = api
                                .post(format!("{}/sessions/{}/resume", base, session_id))
                                .json(&ResumeSessionRequest { prompt })
                                .send()
                                .await?;
                            if !resp.status().is_success() {
                                bail!("{}", resp.text().await.unwrap_or_default());
                            }
                            let session = resp.json::<SessionSummary>().await?;
                            println!("{}", serde_json::to_string_pretty(&session)?);
                        }
                        SessionCommand::Adopt(args) => {
                            // Parse target as "session:pane_id" or "session"
                            let (zellij_session, zellij_pane_id) = match args.target.split_once(':')
                            {
                                Some((session, pane)) => (session.to_string(), pane.to_string()),
                                None => (args.target.clone(), "terminal_0".to_string()),
                            };
                            let resp = api
                                .post(format!("{}/adopt/zellij", base))
                                .json(&serde_json::json!({
                                    "zellij_session": zellij_session,
                                    "zellij_pane_id": zellij_pane_id,
                                    "cli_id": args.cli_id,
                                    "cli_bin": args.cli_bin,
                                    "title": args.title,
                                    "cwd": "",
                                }))
                                .send()
                                .await?;
                            if !resp.status().is_success() {
                                bail!("{}", resp.text().await.unwrap_or_default());
                            }
                            let session = resp.json::<SessionSummary>().await?;
                            println!("{}", serde_json::to_string_pretty(&session)?);
                        }
                        SessionCommand::Discover => {
                            let resp = api.get(format!("{}/adopt/zellij", base)).send().await?;
                            if !resp.status().is_success() {
                                bail!("{}", resp.text().await.unwrap_or_default());
                            }
                            let items = resp.json::<Vec<serde_json::Value>>().await?;
                            for item in &items {
                                let session = item
                                    .get("zellij_session")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("-");
                                let pane_id = item
                                    .get("zellij_pane_id")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("-");
                                let pid =
                                    item.get("cli_pid").and_then(|v| v.as_i64()).unwrap_or(-1);
                                let cwd = item.get("cwd").and_then(|v| v.as_str()).unwrap_or("-");
                                let title =
                                    item.get("title").and_then(|v| v.as_str()).unwrap_or("-");
                                println!(
                                    "{}:{}  pid={}  cwd={}  {}",
                                    session, pane_id, pid, cwd, title
                                );
                            }
                        }
                        SessionCommand::Close { session_id } => {
                            let resp = api
                                .post(format!("{}/sessions/{}/close", base, session_id))
                                .send()
                                .await?;
                            if !resp.status().is_success() {
                                bail!("{}", resp.text().await.unwrap_or_default());
                            }
                            println!("session closed");
                        }
                        SessionCommand::Info { session_id } => {
                            let resp = api
                                .get(format!("{}/sessions/{}", base, session_id))
                                .send()
                                .await?;
                            if !resp.status().is_success() {
                                bail!("{}", resp.text().await.unwrap_or_default());
                            }
                            let session = resp.json::<SessionSummary>().await?;
                            println!("{}", serde_json::to_string_pretty(&session)?);
                        }
                    }
                }
                Command::Simulate { command } => match command {
                    SimulateCommand::LarkMessage(args) => {
                        validate_simulate_lark_message_args(
                            &args.session,
                            &args.sender,
                            &args.text,
                        )?;
                        let api = api_client(&paths).await?;
                        let base = api.base();
                        let resp = api
                            .post(format!("{}/debug/simulate/lark-message", base))
                            .json(&serde_json::json!({
                                "session_id": args.session.trim(),
                                "sender_open_id": args.sender.trim(),
                                "text": args.text,
                            }))
                            .send()
                            .await?;
                        if !resp.status().is_success() {
                            bail!("{}", resp.text().await.unwrap_or_default());
                        }
                        let out: serde_json::Value = resp.json().await?;
                        println!("{}", serde_json::to_string_pretty(&out)?);
                    }
                },
                Command::InternalDaemon | Command::InternalWorker(_) => unreachable!(),
            }
        }
    }

    Ok(())
}

/// Trim-validate simulate lark-message args; returns Ok if all three are non-empty after trimming.
/// The original string values are not mutated — callers should send `text` verbatim.
pub(crate) fn validate_simulate_lark_message_args(
    session: &str,
    sender: &str,
    text: &str,
) -> Result<()> {
    if session.trim().is_empty() {
        bail!("--session must not be empty or whitespace");
    }
    if sender.trim().is_empty() {
        bail!("--sender must not be empty or whitespace");
    }
    if text.trim().is_empty() {
        bail!("text must not be empty or whitespace");
    }
    Ok(())
}
