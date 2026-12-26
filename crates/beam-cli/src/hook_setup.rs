use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Map, Value};

const OPENCODE_PLUGIN_TEMPLATE: &str = include_str!("../assets/opencode/beam-ask.js");
const ANTIGRAVITY_PLUGIN_JSON: &str = include_str!("../assets/antigravity/plugin.json");
const ANTIGRAVITY_HOOKS_JSON: &str = include_str!("../assets/antigravity/hooks.json");

fn home_dir() -> PathBuf {
    env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn write_if_changed(path: &Path, content: &str) -> Result<bool> {
    if let Ok(existing) = fs::read_to_string(path)
        && existing == content
    {
        return Ok(false);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, content)?;
    Ok(true)
}

fn hook_command(cli_id: &str) -> Result<String> {
    Ok(format!("beam hook {}", cli_id))
}

fn upsert_claude_hook_group(groups: &mut Vec<Value>, matcher: &str, hook_cmd: &str) {
    groups.retain(|group| {
        let Some(group_obj) = group.as_object() else {
            return true;
        };
        let cmd = group_obj
            .get("hooks")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(|hook| hook.get("command"))
            .and_then(Value::as_str);
        cmd != Some(hook_cmd)
    });

    groups.push(serde_json::json!({
        "matcher": matcher,
        "hooks": [{
            "type": "command",
            "command": hook_cmd,
            "timeout": 86400
        }]
    }));
}

fn install_claude_settings(path: &Path, hook_cmd: &str) -> Result<()> {
    let mut root = match fs::read_to_string(path) {
        Ok(raw) => serde_json::from_str::<Value>(&raw)
            .with_context(|| format!("invalid JSON in {}", path.display()))?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => serde_json::json!({}),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to read {}", path.display()));
        }
    };
    let obj = root
        .as_object_mut()
        .ok_or_else(|| anyhow!("{} must be a JSON object", path.display()))?;
    let hooks_val = obj
        .entry("hooks".to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    let hooks = hooks_val
        .as_object_mut()
        .ok_or_else(|| anyhow!("{}: hooks must be an object", path.display()))?;
    {
        let pre_tool_val = hooks
            .entry("PreToolUse".to_string())
            .or_insert_with(|| Value::Array(Vec::new()));
        let pre_tool = pre_tool_val
            .as_array_mut()
            .ok_or_else(|| anyhow!("{}: hooks.PreToolUse must be an array", path.display()))?;
        upsert_claude_hook_group(pre_tool, "AskUserQuestion", hook_cmd);
    }
    {
        let permission_req_val = hooks
            .entry("PermissionRequest".to_string())
            .or_insert_with(|| Value::Array(Vec::new()));
        let permission_req = permission_req_val.as_array_mut().ok_or_else(|| {
            anyhow!(
                "{}: hooks.PermissionRequest must be an array",
                path.display()
            )
        })?;
        upsert_claude_hook_group(permission_req, "*", hook_cmd);
    }

    let content = serde_json::to_string_pretty(&root)? + "\n";
    let _ = write_if_changed(path, &content)?;
    Ok(())
}

fn install_opencode_plugin(path: &Path) -> Result<()> {
    let _ = write_if_changed(path, OPENCODE_PLUGIN_TEMPLATE)?;
    Ok(())
}

fn install_antigravity_plugin(plugin_dir: &Path) -> Result<Vec<PathBuf>> {
    let plugin_json = plugin_dir.join("plugin.json");
    let hooks_json = plugin_dir.join("hooks.json");
    let _ = write_if_changed(&plugin_json, ANTIGRAVITY_PLUGIN_JSON)?;
    let _ = write_if_changed(&hooks_json, ANTIGRAVITY_HOOKS_JSON)?;
    Ok(vec![plugin_json, hooks_json])
}

pub fn install_hooks() -> Result<()> {
    let _ = install_hooks_at(&home_dir())?;
    Ok(())
}

pub fn install_hooks_report() -> Result<Vec<PathBuf>> {
    install_hooks_at(&home_dir())
}

fn install_hooks_at(home: &Path) -> Result<Vec<PathBuf>> {
    let claude_path = home.join(".claude").join("settings.json");
    let opencode_path = home
        .join(".config")
        .join("opencode")
        .join("plugins")
        .join("beam-ask.js");
    let agy_dir = home
        .join(".gemini")
        .join("config")
        .join("plugins")
        .join("beam-bridge");
    let mut installed = Vec::new();
    let mut errors = Vec::new();
    match install_claude_settings(&claude_path, &hook_command("claude-code")?) {
        Ok(()) => installed.push(claude_path),
        Err(err) => errors.push(format!("claude settings: {err}")),
    }
    match install_opencode_plugin(&opencode_path) {
        Ok(()) => installed.push(opencode_path),
        Err(err) => errors.push(format!("opencode plugin: {err}")),
    }
    match install_antigravity_plugin(&agy_dir) {
        Ok(paths) => installed.extend(paths),
        Err(err) => errors.push(format!("antigravity plugin: {err}")),
    }
    if errors.is_empty() {
        Ok(installed)
    } else {
        bail!("{}", errors.join("; "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "beam-hook-setup-{label}-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ))
    }

    #[test]
    fn hook_command_uses_beam_cli() {
        let cmd = hook_command("claude-code").expect("hook cmd");
        assert!(cmd.contains("hook claude-code"));
    }

    #[test]
    fn install_hooks_writes_files() {
        let root = temp_root("writes");
        install_hooks_at(&root).expect("install hooks");

        let claude = root.join(".claude").join("settings.json");
        let opencode = root
            .join(".config")
            .join("opencode")
            .join("plugins")
            .join("beam-ask.js");
        let agy_plugin = root
            .join(".gemini")
            .join("config")
            .join("plugins")
            .join("beam-bridge")
            .join("plugin.json");
        let agy_hooks = root
            .join(".gemini")
            .join("config")
            .join("plugins")
            .join("beam-bridge")
            .join("hooks.json");
        let claude_raw = std::fs::read_to_string(&claude).expect("claude settings");
        let opencode_raw = std::fs::read_to_string(&opencode).expect("opencode plugin");
        let agy_plugin_raw = std::fs::read_to_string(&agy_plugin).expect("antigravity plugin");
        let agy_hooks_raw = std::fs::read_to_string(&agy_hooks).expect("antigravity hooks");
        assert!(claude_raw.contains("AskUserQuestion"));
        assert!(claude_raw.contains("PermissionRequest"));
        assert!(claude_raw.contains("hook claude-code"));
        assert!(agy_plugin_raw.contains("beam-bridge"));
        assert!(agy_hooks_raw.contains("beam hook antigravity"));
        assert!(agy_hooks_raw.contains("PreToolUse"));
        assert!(agy_hooks_raw.contains("\"matcher\": \"ask_question\""));
        assert!(agy_hooks_raw.contains("\"matcher\": \"run_command\""));
        let agy_hooks_json: Value = serde_json::from_str(&agy_hooks_raw).expect("agy hooks json");
        for group in agy_hooks_json["beam-ask"]["PreToolUse"]
            .as_array()
            .expect("agy PreToolUse groups")
        {
            let timeout = group["hooks"][0]["timeout"]
                .as_u64()
                .expect("agy hook timeout");
            assert!(
                timeout > 3600,
                "agy hook timeout {timeout} must exceed the 1-hour ask timeout"
            );
        }
        assert!(opencode_raw.contains("BeamAskPlugin"));
        assert!(opencode_raw.contains("const BEAM_CLI_ID = \"opencode\";"));
        assert!(opencode_raw.contains("question.asked"));
        assert!(opencode_raw.contains("permission.asked"));
        assert!(opencode_raw.contains("permission.replied"));
        assert!(opencode_raw.contains("spawn("));
        assert!(opencode_raw.contains("trackBackground("));
        assert!(opencode_raw.contains("postSessionIdPermissionsPermissionId"));
        assert!(opencode_raw.contains("sessionID"));
        assert!(opencode_raw.contains("client.question.reply"));
        assert!(opencode_raw.contains("patterns"));
        assert!(opencode_raw.contains("seenPermissionIds"));
        assert!(!opencode_raw.contains("spawnSync"));
        assert!(!opencode_raw.contains("fetch("));
        assert!(!opencode_raw.contains("serverUrl"));
        assert!(!opencode_raw.contains("appendFileSync"));
        assert!(!opencode_raw.contains("LOG_PATH"));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn install_hooks_preserves_malformed_or_nonstandard_claude_settings() {
        let cases = [
            ("invalid-json", "{ not json"),
            ("root-array", "[]"),
            ("hooks-string", r#"{"hooks":"bad"}"#),
            ("pretool-object", r#"{"hooks":{"PreToolUse":{}}}"#),
            (
                "permission-string",
                r#"{"hooks":{"PermissionRequest":"bad"}}"#,
            ),
        ];
        for (label, content) in cases {
            let root = temp_root(label);
            let claude = root.join(".claude").join("settings.json");
            fs::create_dir_all(claude.parent().expect("claude parent")).expect("create dir");
            fs::write(&claude, content).expect("write malformed settings");

            let err = install_hooks_at(&root).expect_err("malformed settings must fail");
            assert!(
                err.to_string().contains("settings"),
                "case {label}: unexpected error {err}"
            );
            assert_eq!(
                fs::read_to_string(&claude).expect("read settings"),
                content,
                "case {label}: settings file was modified"
            );
            assert!(
                root.join(".gemini")
                    .join("config")
                    .join("plugins")
                    .join("beam-bridge")
                    .join("hooks.json")
                    .exists(),
                "case {label}: other hook bridges should still install"
            );
            let _ = fs::remove_dir_all(root);
        }
    }

    #[test]
    fn install_hooks_isolates_opencode_failure() {
        let root = temp_root("opencode-blocked");
        let blocker = root.join(".config").join("opencode");
        fs::create_dir_all(blocker.parent().expect("config dir")).expect("create config dir");
        // A regular file where a directory is expected forces opencode plugin install to fail.
        fs::write(&blocker, "not a directory").expect("write blocker file");

        let err = install_hooks_at(&root).expect_err("opencode install should fail");
        assert!(
            err.to_string().contains("opencode plugin"),
            "unexpected error: {err}"
        );
        assert!(
            root.join(".claude").join("settings.json").exists(),
            "claude hooks should still install when opencode fails"
        );
        assert!(
            root.join(".gemini")
                .join("config")
                .join("plugins")
                .join("beam-bridge")
                .join("hooks.json")
                .exists(),
            "antigravity plugin should still install when opencode fails"
        );
        let _ = fs::remove_dir_all(root);
    }
}
