use anyhow::Result;
use serde_json::Value;

use beam_core::{AskOption, AskQuestion};

#[derive(Debug, Clone)]
pub struct ParsedAsk {
    pub kind: AskKind,
    pub questions: Vec<AskQuestion>,
    pub raw: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AskKind {
    Question,
    Permission,
    ClaudePermission { tool_name: String },
    AntigravityAskQuestion { question_prompts: Vec<String> },
    AntigravityPermission { tool_name: String },
}

fn parse_options(raw: &Value) -> Vec<AskOption> {
    raw.as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|opt| {
                    let label = opt
                        .get("label")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    if label.is_empty() {
                        return None;
                    }
                    let key = opt
                        .get("key")
                        .and_then(Value::as_str)
                        .filter(|v| !v.trim().is_empty())
                        .unwrap_or(&label)
                        .to_string();
                    Some(AskOption { key, label })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn parse_antigravity_options(raw: &Value) -> Vec<AskOption> {
    raw.as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|opt| {
                    if let Some(s) = opt.as_str() {
                        let trimmed = s.trim();
                        if trimmed.is_empty() {
                            return None;
                        }
                        return Some(AskOption {
                            key: trimmed.to_string(),
                            label: trimmed.to_string(),
                        });
                    }
                    let label = opt
                        .get("label")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .trim()
                        .to_string();
                    if label.is_empty() {
                        return None;
                    }
                    let key = opt
                        .get("key")
                        .and_then(Value::as_str)
                        .filter(|v| !v.trim().is_empty())
                        .unwrap_or(&label)
                        .to_string();
                    Some(AskOption { key, label })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn summarize_tool_args(args: &Value) -> String {
    if let Some(obj) = args.as_object() {
        for key in [
            "CommandLine",
            "command",
            "Path",
            "TargetFile",
            "file_path",
            "path",
            "pattern",
            "url",
            "Prompt",
        ] {
            if let Some(val) = obj.get(key).and_then(Value::as_str) {
                let trimmed = val.trim();
                if !trimmed.is_empty() {
                    return truncate_preview(trimmed, 300);
                }
            }
        }
    }
    let compact = serde_json::to_string(args).unwrap_or_else(|_| "{}".to_string());
    truncate_preview(&compact, 300)
}

fn truncate_preview(input: &str, max_chars: usize) -> String {
    if input.chars().count() <= max_chars {
        input.to_string()
    } else {
        input.chars().take(max_chars).collect::<String>() + "…"
    }
}

pub fn parse_questions(cli_id: &str, payload: &Value) -> Option<ParsedAsk> {
    match cli_id {
        "claude-code" => parse_claude(payload),
        "opencode" => parse_opencode(payload),
        "antigravity" => parse_antigravity(payload),
        "codex" => None,
        _ => None,
    }
}

fn parse_claude(payload: &Value) -> Option<ParsedAsk> {
    let event = payload.get("hook_event_name").and_then(Value::as_str)?;
    if event != "PreToolUse" && event != "PermissionRequest" {
        return None;
    }
    let tool_name = payload.get("tool_name").and_then(Value::as_str)?;
    if tool_name != "AskUserQuestion" {
        if event != "PermissionRequest" {
            return None;
        }
        let tool_input = payload.get("tool_input").unwrap_or(&Value::Null);
        let preview = summarize_tool_args(tool_input);
        return Some(ParsedAsk {
            kind: AskKind::ClaudePermission {
                tool_name: tool_name.to_string(),
            },
            questions: vec![AskQuestion {
                prompt: format!(
                    "Claude Code requests permission for `{}`:\n{}",
                    tool_name, preview
                ),
                options: vec![
                    AskOption {
                        key: "allow".to_string(),
                        label: "Allow".to_string(),
                    },
                    AskOption {
                        key: "deny".to_string(),
                        label: "Deny".to_string(),
                    },
                ],
                multi_select: false,
            }],
            raw: payload.clone(),
        });
    }
    let raw_questions = payload
        .get("tool_input")
        .and_then(Value::as_object)?
        .get("questions")
        .and_then(Value::as_array)?;
    if raw_questions.is_empty() {
        return None;
    }
    let questions = raw_questions
        .iter()
        .filter_map(|q| {
            let prompt = q
                .get("question")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if prompt.trim().is_empty() {
                return None;
            }
            let options = parse_options(q.get("options").unwrap_or(&Value::Null));
            Some(AskQuestion {
                prompt,
                options,
                multi_select: q
                    .get("multiSelect")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            })
        })
        .collect::<Vec<_>>();
    if questions.is_empty() {
        return None;
    }
    Some(ParsedAsk {
        kind: AskKind::Question,
        questions,
        raw: payload.clone(),
    })
}

fn parse_opencode(payload: &Value) -> Option<ParsedAsk> {
    let event = payload.get("hook_event_name").and_then(Value::as_str)?;
    match event {
        "question.asked" => {
            let raw_questions = payload
                .get("tool_input")
                .and_then(Value::as_object)
                .and_then(|tool_input| tool_input.get("questions"))
                .or_else(|| payload.get("questions"))
                .and_then(Value::as_array)?;
            if raw_questions.is_empty() {
                return None;
            }
            let questions = raw_questions
                .iter()
                .filter_map(|q| {
                    let prompt = q
                        .get("question")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    if prompt.trim().is_empty() {
                        return None;
                    }
                    let options = parse_options(q.get("options").unwrap_or(&Value::Null));
                    Some(AskQuestion {
                        prompt,
                        options,
                        multi_select: q.get("multiple").and_then(Value::as_bool).unwrap_or(false),
                    })
                })
                .collect::<Vec<_>>();
            if questions.is_empty() {
                return None;
            }
            Some(ParsedAsk {
                kind: AskKind::Question,
                questions,
                raw: payload.clone(),
            })
        }
        "permission.asked" => {
            let permission = payload
                .get("permission")
                .and_then(Value::as_str)
                .unwrap_or("permission request");
            let mut details = Vec::new();
            if let Some(patterns) = payload.get("patterns").and_then(Value::as_array) {
                let rendered = patterns
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .collect::<Vec<_>>()
                    .join(", ");
                if !rendered.is_empty() {
                    details.push(format!("patterns: {}", rendered));
                }
            }
            if let Some(tool) = payload.get("tool").and_then(Value::as_object) {
                if let Some(message_id) = tool.get("messageID").and_then(Value::as_str) {
                    details.push(format!("message: {}", message_id));
                }
                if let Some(call_id) = tool.get("callID").and_then(Value::as_str) {
                    details.push(format!("call: {}", call_id));
                }
            }
            if let Some(metadata) = payload.get("metadata").and_then(Value::as_object)
                && let Some(description) = metadata.get("description").and_then(Value::as_str)
            {
                details.push(description.to_string());
            }
            let prompt = if details.is_empty() {
                permission.to_string()
            } else {
                format!("{}\n{}", permission, details.join("\n"))
            };
            Some(ParsedAsk {
                kind: AskKind::Permission,
                questions: vec![AskQuestion {
                    prompt,
                    options: vec![
                        AskOption {
                            key: "once".to_string(),
                            label: "Allow once".to_string(),
                        },
                        AskOption {
                            key: "always".to_string(),
                            label: "Allow always".to_string(),
                        },
                        AskOption {
                            key: "reject".to_string(),
                            label: "Reject".to_string(),
                        },
                    ],
                    multi_select: false,
                }],
                raw: payload.clone(),
            })
        }
        _ => None,
    }
}

fn parse_antigravity(payload: &Value) -> Option<ParsedAsk> {
    let event = payload
        .get("hookEventName")
        .or_else(|| payload.get("hook_event_name"))
        .and_then(Value::as_str)?;
    if event != "PreToolUse" {
        return None;
    }
    let tool_name = payload
        .pointer("/toolCall/name")
        .or_else(|| payload.get("tool_name"))
        .and_then(Value::as_str)?;
    let args = payload
        .pointer("/toolCall/args")
        .or_else(|| payload.get("tool_input"))
        .unwrap_or(&Value::Null);

    if tool_name == "ask_question" {
        let raw_questions = args
            .as_object()?
            .get("questions")
            .and_then(Value::as_array)?;
        if raw_questions.is_empty() {
            return None;
        }
        let mut question_prompts = Vec::new();
        let questions = raw_questions
            .iter()
            .filter_map(|q| {
                let prompt = q
                    .get("question")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                if prompt.trim().is_empty() {
                    return None;
                }
                question_prompts.push(prompt.clone());
                let options = parse_antigravity_options(q.get("options").unwrap_or(&Value::Null));
                let multi_select = q
                    .get("is_multi_select")
                    .or_else(|| q.get("isMultiSelect"))
                    .or_else(|| q.get("multiSelect"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                Some(AskQuestion {
                    prompt,
                    options,
                    multi_select,
                })
            })
            .collect::<Vec<_>>();
        if questions.is_empty() {
            return None;
        }
        return Some(ParsedAsk {
            kind: AskKind::AntigravityAskQuestion { question_prompts },
            questions,
            raw: payload.clone(),
        });
    }

    // Only `run_command` calls that leave the sandbox trigger agy's interactive
    // approval dialog. Sandboxed commands auto-run, so gating them would turn
    // every shell step into a Feishu round trip; let them pass through.
    if tool_name != "run_command" || !antigravity_bypasses_sandbox(args) {
        return None;
    }
    let preview = summarize_tool_args(args);
    Some(ParsedAsk {
        kind: AskKind::AntigravityPermission {
            tool_name: tool_name.to_string(),
        },
        questions: vec![AskQuestion {
            prompt: format!(
                "Antigravity wants to run `{}` outside the sandbox:\n{}",
                tool_name, preview
            ),
            options: vec![
                AskOption {
                    key: "allow".to_string(),
                    label: "Allow".to_string(),
                },
                AskOption {
                    key: "deny".to_string(),
                    label: "Deny".to_string(),
                },
            ],
            multi_select: false,
        }],
        raw: payload.clone(),
    })
}

fn antigravity_bypasses_sandbox(args: &Value) -> bool {
    ["BypassSandbox", "bypassSandbox", "bypass_sandbox"]
        .iter()
        .filter_map(|key| args.get(*key))
        .any(|value| match value {
            Value::Bool(b) => *b,
            Value::String(s) => s.trim().eq_ignore_ascii_case("true"),
            _ => false,
        })
}

/// Whether an Antigravity `PreToolUse` payload is the permission-gated
/// `run_command` case. In that case an omitted decision defaults to `allow`,
/// so fallback paths must explicitly ask instead of returning `{}`.
fn antigravity_permission_request(payload: &Value) -> bool {
    let event = payload
        .get("hookEventName")
        .or_else(|| payload.get("hook_event_name"))
        .and_then(Value::as_str);
    if event != Some("PreToolUse") {
        return false;
    }
    let tool_name = payload
        .pointer("/toolCall/name")
        .or_else(|| payload.get("tool_name"))
        .and_then(Value::as_str);
    if tool_name != Some("run_command") {
        return false;
    }
    let args = payload
        .pointer("/toolCall/args")
        .or_else(|| payload.get("tool_input"))
        .unwrap_or(&Value::Null);
    antigravity_bypasses_sandbox(args)
}

pub fn format_answer(cli_id: &str, answers: &[Vec<String>], parsed: &ParsedAsk) -> Result<String> {
    match cli_id {
        "claude-code" => {
            if matches!(parsed.kind, AskKind::ClaudePermission { .. }) {
                let first = answers
                    .first()
                    .and_then(|row| row.first())
                    .map(|s| s.trim().to_ascii_lowercase())
                    .unwrap_or_default();
                let decision = if first == "allow" {
                    serde_json::json!({ "behavior": "allow" })
                } else {
                    serde_json::json!({
                        "behavior": "deny",
                        "message": "Denied via Feishu"
                    })
                };
                let directive = serde_json::json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PermissionRequest",
                        "decision": decision
                    }
                });
                return Ok(serde_json::to_string(&directive)?);
            }
            let mut answers_map = serde_json::Map::new();
            for (idx, question) in parsed.questions.iter().enumerate() {
                let selected = answers.get(idx).cloned().unwrap_or_default();
                if selected.is_empty() {
                    continue;
                }
                let labels = selected
                    .iter()
                    .map(|key| {
                        question
                            .options
                            .iter()
                            .find(|opt| opt.key == *key)
                            .map(|opt| opt.label.clone())
                            .unwrap_or_else(|| key.clone())
                    })
                    .collect::<Vec<_>>();
                answers_map.insert(question.prompt.clone(), Value::String(labels.join(", ")));
            }
            let event_name = parsed
                .raw
                .get("hook_event_name")
                .and_then(Value::as_str)
                .unwrap_or("PreToolUse");
            let directive = if event_name == "PermissionRequest" {
                serde_json::json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PermissionRequest",
                        "decision": {
                            "behavior": "allow",
                            "updatedInput": {
                                "questions": parsed.raw.pointer("/tool_input/questions").cloned().unwrap_or(Value::Null),
                                "answers": answers_map,
                            }
                        }
                    }
                })
            } else {
                serde_json::json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "allow",
                        "updatedInput": {
                            "questions": parsed.raw.pointer("/tool_input/questions").cloned().unwrap_or(Value::Null),
                            "answers": answers_map,
                        }
                    }
                })
            };
            Ok(serde_json::to_string(&directive)?)
        }
        "opencode" => {
            let directive = if parsed.kind == AskKind::Permission {
                let reply = answers
                    .first()
                    .and_then(|row| row.first())
                    .map(String::as_str)
                    .unwrap_or("");
                if reply.is_empty() {
                    return Ok(String::new());
                }
                serde_json::json!({
                    "type": "permission",
                    "request_id": parsed
                        .raw
                        .get("id")
                        .and_then(Value::as_str)
                        .or_else(|| parsed.raw.get("requestID").and_then(Value::as_str))
                        .unwrap_or(""),
                    "reply": reply,
                })
            } else {
                serde_json::json!({
                    "type": "answer",
                    "answers": answers,
                })
            };
            Ok(serde_json::to_string(&directive)?)
        }
        "antigravity" => match &parsed.kind {
            AskKind::AntigravityAskQuestion { question_prompts } => {
                let mut lines = Vec::new();
                for (idx, question) in parsed.questions.iter().enumerate() {
                    let selected = answers.get(idx).cloned().unwrap_or_default();
                    let labels = selected
                        .iter()
                        .map(|key| {
                            question
                                .options
                                .iter()
                                .find(|opt| opt.key == *key)
                                .map(|opt| opt.label.clone())
                                .unwrap_or_else(|| key.clone())
                        })
                        .collect::<Vec<_>>();
                    let prompt_label = question_prompts
                        .get(idx)
                        .map(String::as_str)
                        .unwrap_or(&question.prompt);
                    lines.push(format!("- {}: {}", prompt_label, labels.join(", ")));
                }
                let reason = if lines.is_empty() {
                    "User responded via Feishu".to_string()
                } else {
                    format!("User answered via Feishu:\n{}", lines.join("\n"))
                };
                Ok(serde_json::to_string(&serde_json::json!({
                    "decision": "deny",
                    "reason": reason
                }))?)
            }
            AskKind::AntigravityPermission { .. } => {
                let first = answers
                    .first()
                    .and_then(|row| row.first())
                    .map(|s| s.trim().to_ascii_lowercase())
                    .unwrap_or_default();
                let directive = if first == "allow" {
                    serde_json::json!({ "decision": "allow" })
                } else {
                    serde_json::json!({
                        "decision": "deny",
                        "reason": "Denied via Feishu"
                    })
                };
                Ok(serde_json::to_string(&directive)?)
            }
            _ => Ok("{}".to_string()),
        },
        "codex" => Ok(String::new()),
        _ => Ok(String::new()),
    }
}

pub fn passthrough(cli_id: &str, payload: &Value) -> Result<String> {
    match cli_id {
        "antigravity" if antigravity_permission_request(payload) => {
            // Fall back to agy's native confirmation while still respecting
            // the user's "Always Allow" cache outside Beam sessions.
            Ok(serde_json::json!({ "decision": "ask" }).to_string())
        }
        "antigravity" => Ok("{}".to_string()),
        "codex" | "claude-code" | "opencode" => Ok(String::new()),
        _ => Ok(String::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_format_claude_question() {
        let payload = serde_json::json!({
            "hook_event_name": "PreToolUse",
            "tool_name": "AskUserQuestion",
            "tool_input": {
                "questions": [
                    {
                        "question": "pick one",
                        "multiSelect": false,
                        "options": [
                            { "label": "yes" },
                            { "label": "no" }
                        ]
                    }
                ]
            }
        });
        let parsed = parse_questions("claude-code", &payload).expect("parsed");
        let directive =
            format_answer("claude-code", &[vec!["yes".to_string()]], &parsed).expect("directive");
        assert!(directive.contains("\"hookSpecificOutput\""));
        assert!(directive.contains("pick one"));
    }

    #[test]
    fn parse_and_format_opencode_question() {
        let payload = serde_json::json!({
            "hook_event_name": "question.asked",
            "id": "q_123",
            "sessionID": "s_123",
            "questions": [
                {
                    "question": "pick many",
                    "multiple": true,
                    "options": [
                        { "label": "a", "description": "A" },
                        { "label": "b", "description": "B" }
                    ]
                }
            ]
        });
        let parsed = parse_questions("opencode", &payload).expect("parsed");
        let directive = format_answer(
            "opencode",
            &[vec!["a".to_string(), "b".to_string()]],
            &parsed,
        )
        .expect("directive");
        assert!(directive.contains("\"type\":\"answer\""));
        assert!(directive.contains("\"a\""));
    }

    #[test]
    fn parse_and_format_opencode_permission_request() {
        let payload = serde_json::json!({
            "hook_event_name": "permission.asked",
            "id": "perm_123",
            "permission": "bash",
            "patterns": ["git status", "git diff"],
            "metadata": { "description": "needs approval" },
            "tool": { "messageID": "msg_1", "callID": "call_1" }
        });
        let parsed = parse_questions("opencode", &payload).expect("parsed");
        assert_eq!(parsed.kind, AskKind::Permission);
        let directive =
            format_answer("opencode", &[vec!["once".to_string()]], &parsed).expect("directive");
        assert!(directive.contains("\"type\":\"permission\""));
        assert!(directive.contains("\"reply\":\"once\""));
        assert!(directive.contains("perm_123"));
    }

    #[test]
    fn parse_opencode_permission_ask_event() {
        let payload = serde_json::json!({
            "hook_event_name": "permission.asked",
            "id": "perm_ask",
            "permission": "external_directory"
        });
        let parsed = parse_questions("opencode", &payload).expect("parsed");
        assert_eq!(parsed.kind, AskKind::Permission);
        assert_eq!(parsed.questions[0].prompt, "external_directory");
    }

    #[test]
    fn codex_passthrough_is_empty() {
        let payload = serde_json::json!({});
        assert_eq!(passthrough("codex", &payload).unwrap(), "");
    }

    #[test]
    fn parse_and_format_claude_permission_request() {
        let payload = serde_json::json!({
            "hook_event_name": "PermissionRequest",
            "tool_name": "Bash",
            "tool_input": { "command": "cargo test" }
        });
        let parsed = parse_questions("claude-code", &payload).expect("parsed");
        assert_eq!(
            parsed.kind,
            AskKind::ClaudePermission {
                tool_name: "Bash".to_string()
            }
        );
        assert!(parsed.questions[0].prompt.contains("cargo test"));
        let allow: Value = serde_json::from_str(
            &format_answer("claude-code", &[vec!["allow".to_string()]], &parsed).unwrap(),
        )
        .unwrap();
        assert_eq!(
            allow.pointer("/hookSpecificOutput/decision/behavior"),
            Some(&Value::String("allow".to_string()))
        );
        let deny: Value = serde_json::from_str(
            &format_answer("claude-code", &[vec!["deny".to_string()]], &parsed).unwrap(),
        )
        .unwrap();
        assert_eq!(
            deny.pointer("/hookSpecificOutput/decision/behavior"),
            Some(&Value::String("deny".to_string()))
        );
    }

    #[test]
    fn parse_and_format_antigravity_ask_question() {
        let payload = serde_json::json!({
            "hookEventName": "PreToolUse",
            "toolCall": {
                "id": "call_1",
                "name": "ask_question",
                "args": {
                    "questions": [{
                        "question": "Deploy to prod?",
                        "options": ["(Recommended) Canary", "Full rollout"],
                        "is_multi_select": false
                    }]
                }
            }
        });
        let parsed = parse_questions("antigravity", &payload).expect("parsed");
        assert_eq!(parsed.questions[0].options.len(), 2);
        let out: Value = serde_json::from_str(
            &format_answer(
                "antigravity",
                &[vec!["(Recommended) Canary".to_string()]],
                &parsed,
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(out["decision"], "deny");
        assert!(
            out["reason"]
                .as_str()
                .unwrap()
                .contains("(Recommended) Canary")
        );
        assert_eq!(passthrough("antigravity", &payload).unwrap(), "{}");
    }

    #[test]
    fn parse_and_format_antigravity_run_command() {
        let payload = serde_json::json!({
            "hookEventName": "PreToolUse",
            "toolCall": {
                "id": "call_2",
                "name": "run_command",
                "args": { "CommandLine": "rm -rf build", "BypassSandbox": true }
            }
        });
        let parsed = parse_questions("antigravity", &payload).expect("parsed");
        assert!(parsed.questions[0].prompt.contains("rm -rf build"));
        let allow: Value = serde_json::from_str(
            &format_answer("antigravity", &[vec!["allow".to_string()]], &parsed).unwrap(),
        )
        .unwrap();
        assert_eq!(allow, serde_json::json!({ "decision": "allow" }));
        let deny: Value = serde_json::from_str(
            &format_answer("antigravity", &[vec!["deny".to_string()]], &parsed).unwrap(),
        )
        .unwrap();
        assert_eq!(deny["decision"], "deny");
    }

    #[test]
    fn antigravity_passthrough_asks_for_permission_fallbacks() {
        let permission = serde_json::json!({
            "hookEventName": "PreToolUse",
            "toolCall": {
                "id": "call_3",
                "name": "run_command",
                "args": { "CommandLine": "rm -rf build", "BypassSandbox": true }
            }
        });
        assert_eq!(
            passthrough("antigravity", &permission).unwrap(),
            r#"{"decision":"ask"}"#
        );

        let sandboxed = serde_json::json!({
            "hookEventName": "PreToolUse",
            "toolCall": {
                "id": "call_4",
                "name": "run_command",
                "args": { "CommandLine": "cargo test" }
            }
        });
        assert_eq!(passthrough("antigravity", &sandboxed).unwrap(), "{}");

        let question = serde_json::json!({
            "hookEventName": "PreToolUse",
            "toolCall": {
                "id": "call_5",
                "name": "ask_question",
                "args": { "questions": [{ "question": "Proceed?", "options": ["Yes", "No"] }] }
            }
        });
        assert_eq!(passthrough("antigravity", &question).unwrap(), "{}");
        assert_eq!(passthrough("antigravity", &Value::Null).unwrap(), "{}");
    }

    #[test]
    fn antigravity_sandboxed_run_command_passes_through() {
        for args in [
            serde_json::json!({ "CommandLine": "cargo test" }),
            serde_json::json!({ "CommandLine": "cargo test", "BypassSandbox": false }),
        ] {
            let payload = serde_json::json!({
                "hookEventName": "PreToolUse",
                "toolCall": { "id": "c", "name": "run_command", "args": args }
            });
            assert!(parse_questions("antigravity", &payload).is_none());
        }
    }

    #[test]
    fn antigravity_other_tools_pass_through() {
        let payload = serde_json::json!({
            "hookEventName": "PreToolUse",
            "toolCall": {
                "id": "c",
                "name": "view_file",
                "args": { "Path": "/etc/hosts", "BypassSandbox": true }
            }
        });
        assert!(parse_questions("antigravity", &payload).is_none());
    }
}
