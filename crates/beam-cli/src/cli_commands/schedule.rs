use super::api_client;
use crate::*;
use anyhow::{Context, Result, bail};
use beam_core::{
    CreateTaskInput, LegacyImportInput, ScheduleDeliver, ScheduleRepeat, ScheduleTaskUpdate,
};
use serde_json::Value;

pub(crate) async fn cmd_schedule(args: Vec<String>, paths: &BeamPaths) -> Result<()> {
    let sub = args.first().map(|s| s.as_str()).unwrap_or("list");
    let rest = if args.is_empty() { &[][..] } else { &args[1..] };

    match sub {
        "list" | "ls" => list_schedules(paths).await,
        "add" => add_schedule(paths, rest).await,
        "remove" | "rm" | "delete" | "del" => remove_schedule(paths, rest).await,
        "pause" | "disable" => set_enabled(paths, rest, false).await,
        "resume" | "enable" => set_enabled(paths, rest, true).await,
        "run" => run_schedule(paths, rest).await,
        "import" => import_schedule(paths, rest).await,
        "logs" => show_logs(paths, rest),
        _ => bail!("未知子命令: {sub}"),
    }
}

fn find_id(rest: &[String]) -> Option<String> {
    rest.iter().find(|s| !s.starts_with('-')).cloned()
}

async fn send_json(resp: reqwest::Response) -> Result<Value> {
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        bail!("daemon returned {status}: {text}");
    }
    if text.trim().is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_str(&text).with_context(|| format!("invalid daemon response: {text}"))
}

fn print_task(task: &Value) {
    let id = task.get("id").and_then(Value::as_str).unwrap_or("unknown");
    let enabled = task
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let raw_display = task
        .get("parsed")
        .and_then(|parsed| parsed.get("display"))
        .and_then(Value::as_str)
        .unwrap_or("-");
    let is_cron = task
        .pointer("/parsed/kind")
        .and_then(Value::as_str)
        .is_some_and(|kind| kind.eq_ignore_ascii_case("cron"));
    let display = if is_cron && !raw_display.to_ascii_uppercase().contains("UTC") {
        format!("{raw_display} (UTC)")
    } else {
        raw_display.to_string()
    };
    let prompt = task.get("prompt").and_then(Value::as_str).unwrap_or("-");
    println!(
        "[{}] {} | {} | {}",
        id,
        if enabled { "enabled" } else { "disabled" },
        display,
        prompt
    );
    if let Some(next) = task.get("nextRunAt").and_then(Value::as_str) {
        println!("    next: {next} (UTC)");
    }
    if let Some(run_id) = task.get("lastRunId").and_then(Value::as_str) {
        let execution = task
            .pointer("/lastExecution/state")
            .and_then(Value::as_str)
            .unwrap_or("-");
        let delivery = task
            .pointer("/lastDelivery/state")
            .and_then(Value::as_str)
            .unwrap_or("-");
        println!(
            "    run {} | execution {} | delivery {}",
            run_id, execution, delivery
        );
    }
}

async fn list_schedules(paths: &BeamPaths) -> Result<()> {
    let api = api_client(paths).await?;
    let resp = api
        .get(format!("{}/api/schedules", api.base()))
        .send()
        .await?;
    let value = send_json(resp).await?;
    if value
        .get("migrationRequired")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        eprintln!(
            "warning: legacy schedule array detected; explicit `beam schedule import` is required"
        );
        if let Some(records) = value.get("legacyRecords").and_then(Value::as_array) {
            for record in records {
                let id = record
                    .get("scheduleId")
                    .and_then(Value::as_str)
                    .unwrap_or("<missing scheduleId>");
                let missing = record
                    .get("missingFields")
                    .and_then(Value::as_array)
                    .map(|fields| {
                        fields
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                    .unwrap_or_default();
                eprintln!("  legacy {id}: missing {missing}");
            }
        }
    }
    let tasks = value
        .get("tasks")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if tasks.is_empty() {
        println!("暂无定时任务。");
        return Ok(());
    }
    for task in &tasks {
        print_task(task);
    }
    Ok(())
}

#[derive(Default)]
struct ScheduleOptions {
    positional: Vec<String>,
    id: Option<String>,
    name: Option<String>,
    schedule: Option<String>,
    prompt: Option<String>,
    working_dir: Option<String>,
    chat_id: Option<String>,
    lark_app_id: Option<String>,
    root_message_id: Option<String>,
    scope: Option<String>,
    deliver: Option<ScheduleDeliver>,
    disabled: bool,
    next_run_at: Option<String>,
    repeat_times: Option<u64>,
}

fn parse_options(rest: &[String]) -> Result<ScheduleOptions> {
    let mut options = ScheduleOptions::default();
    let mut index = 0;
    while index < rest.len() {
        let arg = &rest[index];
        let Some(flag) = arg.strip_prefix("--") else {
            options.positional.push(arg.clone());
            index += 1;
            continue;
        };
        let (key, inline) = match flag.split_once('=') {
            Some((key, value)) => (key, Some(value.to_string())),
            None => (flag, None),
        };
        if key == "disabled" {
            options.disabled = inline.as_deref() != Some("false");
            index += 1;
            continue;
        }
        let value = match inline {
            Some(value) => value,
            None => {
                index += 1;
                rest.get(index)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("--{key} requires a value"))?
            }
        };
        match key {
            "id" => options.id = Some(value),
            "name" => options.name = Some(value),
            "schedule" => options.schedule = Some(value),
            "prompt" => options.prompt = Some(value),
            "working-dir" | "workdir" | "cwd" => options.working_dir = Some(value),
            "chat-id" => options.chat_id = Some(value),
            "lark-app-id" => options.lark_app_id = Some(value),
            "root-message-id" => options.root_message_id = Some(value),
            "scope" => options.scope = Some(value),
            "deliver" => options.deliver = Some(parse_deliver(&value)?),
            "next-run-at" => options.next_run_at = Some(value),
            "repeat-times" => {
                options.repeat_times = Some(
                    value
                        .parse()
                        .with_context(|| format!("invalid --repeat-times value: {value}"))?,
                )
            }
            other => bail!("未知参数: --{other}"),
        }
        index += 1;
    }
    Ok(options)
}

fn parse_deliver(value: &str) -> Result<ScheduleDeliver> {
    match value.trim().to_ascii_lowercase().as_str() {
        "origin" => Ok(ScheduleDeliver::Origin),
        "local" => Ok(ScheduleDeliver::Local),
        other => bail!("invalid --deliver value {:?}: use origin|local", other),
    }
}

fn default_working_dir() -> Result<String> {
    Ok(std::env::current_dir()?.display().to_string())
}

fn build_task_input(
    options: ScheduleOptions,
    schedule: String,
    prompt: String,
) -> Result<CreateTaskInput> {
    let parsed = beam_core::parse_schedule(&schedule).map_err(|err| anyhow::anyhow!(err))?;
    let working_dir = match options.working_dir {
        Some(value) => value,
        None => default_working_dir()?,
    };
    let chat_id = options.chat_id.unwrap_or_else(|| "local".to_string());
    let deliver = options.deliver.unwrap_or_else(|| {
        if chat_id == "local" {
            ScheduleDeliver::Local
        } else {
            ScheduleDeliver::Origin
        }
    });
    let name = options.name.unwrap_or_else(|| prompt.clone());
    Ok(CreateTaskInput {
        id: options.id,
        name,
        schedule,
        parsed,
        prompt,
        working_dir,
        chat_id,
        root_message_id: options.root_message_id,
        scope: options.scope,
        chat_type: None,
        lark_app_id: options.lark_app_id,
        creator_chat_id: None,
        creator_root_message_id: None,
        creator_lark_app_id: None,
        next_run_at: options.next_run_at,
        repeat: options.repeat_times.map(|times| ScheduleRepeat {
            times: Some(times),
            completed: 0,
        }),
        deliver: Some(deliver),
        enabled: if options.disabled { Some(false) } else { None },
    })
}

async fn add_schedule(paths: &BeamPaths, rest: &[String]) -> Result<()> {
    let options = parse_options(rest)?;
    if options.positional.is_empty() {
        bail!(
            "Usage: beam schedule add [--name ...] [--working-dir ...] [--chat-id ...] <schedule> <prompt>"
        );
    }
    let raw_schedule = options.positional[0].clone();
    let prompt = options
        .positional
        .iter()
        .skip(1)
        .cloned()
        .collect::<Vec<_>>()
        .join(" ");
    let (schedule, prompt) = if prompt.trim().is_empty() {
        if let Some(natural) = beam_core::parse_natural_schedule(&options.positional.join(" ")) {
            (options.positional.join(" "), natural.prompt)
        } else {
            bail!(
                "prompt is required: beam schedule add <schedule> <prompt> (no prompt is guessed)"
            );
        }
    } else {
        (raw_schedule, prompt)
    };
    let input = build_task_input(options, schedule, prompt)?;
    let api = api_client(paths).await?;
    let resp = api
        .post(format!("{}/api/schedules", api.base()))
        .json(&input)
        .send()
        .await?;
    let task = send_json(resp).await?;
    print_task(&task);
    Ok(())
}

async fn remove_schedule(paths: &BeamPaths, rest: &[String]) -> Result<()> {
    let Some(id) = find_id(rest) else {
        bail!("Usage: beam schedule remove <scheduleId>");
    };
    let api = api_client(paths).await?;
    let resp = api
        .delete(format!("{}/api/schedules/{}", api.base(), id))
        .send()
        .await?;
    send_json(resp).await?;
    println!("已删除任务 {id}");
    Ok(())
}

async fn set_enabled(paths: &BeamPaths, rest: &[String], enabled: bool) -> Result<()> {
    let Some(id) = find_id(rest) else {
        bail!(
            "Usage: beam schedule {} <scheduleId>",
            if enabled { "resume" } else { "pause" }
        );
    };
    let api = api_client(paths).await?;
    let update = ScheduleTaskUpdate {
        enabled: Some(enabled),
        ..Default::default()
    };
    let resp = api
        .patch(format!("{}/api/schedules/{}", api.base(), id))
        .json(&update)
        .send()
        .await?;
    let task = send_json(resp).await?;
    print_task(&task);
    println!("已{}任务 {}", if enabled { "恢复" } else { "暂停" }, id);
    Ok(())
}

async fn run_schedule(paths: &BeamPaths, rest: &[String]) -> Result<()> {
    let Some(id) = find_id(rest) else {
        bail!("Usage: beam schedule run <scheduleId>");
    };
    let request_id = format!(
        "cli-{}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
        std::process::id()
    );
    let api = api_client(paths).await?;
    let resp = api
        .post(format!("{}/api/schedules/{}/runs", api.base(), id))
        .json(&serde_json::json!({ "requestId": request_id }))
        .send()
        .await?;
    let value = send_json(resp).await?;
    if value.get("ok").and_then(Value::as_bool) == Some(false) {
        bail!(
            "schedule run was not claimed: {}",
            serde_json::to_string(&value)?
        );
    }
    let run_id = value
        .get("runId")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("daemon response missing runId: {value}"))?;
    println!("{run_id}");
    Ok(())
}

async fn import_schedule(paths: &BeamPaths, rest: &[String]) -> Result<()> {
    let options = parse_options(rest)?;
    let Some(legacy_id) = options.positional.first().cloned() else {
        bail!(
            "Usage: beam schedule import <legacyId> --schedule ... --prompt ... --working-dir ... --chat-id ..."
        );
    };
    if options.schedule.is_none() {
        bail!("--schedule is required; legacy content cannot be split automatically");
    }
    if options.prompt.is_none() {
        bail!("--prompt is required; legacy content cannot be split automatically");
    }
    if options.working_dir.is_none() {
        bail!("--working-dir is required; legacy records do not include it");
    }
    if options.chat_id.is_none() {
        bail!("--chat-id is required; legacy records do not include route data");
    }
    let schedule = options.schedule.clone().unwrap_or_default();
    let prompt = options.prompt.clone().unwrap_or_default();
    let input = build_task_input(options, schedule, prompt)?;
    let api = api_client(paths).await?;
    let body = LegacyImportInput {
        legacy_id,
        task: input,
    };
    let resp = api
        .post(format!("{}/api/schedules/import", api.base()))
        .json(&body)
        .send()
        .await?;
    let value = send_json(resp).await?;
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}

fn show_logs(paths: &BeamPaths, rest: &[String]) -> Result<()> {
    let Some(id) = find_id(rest) else {
        bail!("Usage: beam schedule logs <scheduleId>");
    };
    let dir = paths.schedules_output_dir().join(&id);
    if !dir.exists() {
        println!("无日志：{}", dir.display());
        return Ok(());
    }
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        println!("{}", entry.path().display());
    }
    Ok(())
}

#[cfg(test)]
#[path = "schedule_tests.rs"]
mod tests;
