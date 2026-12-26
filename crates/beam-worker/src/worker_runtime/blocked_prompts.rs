//! Deterministic parser for terminal confirmation/selection dialogs when a mux
//! backend (`herdr` / `herdr-core`) reports `status = "blocked"`.

use beam_core::TuiPromptOption;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DetectedBlockedPrompt {
    pub description: String,
    pub options: Vec<TuiPromptOption>,
    pub multi_select: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedChoice {
    text: String,
    selected: bool,
}

fn is_divider_line(line: &str) -> bool {
    let trimmed = line.trim();
    trimmed.len() >= 3
        && trimmed
            .chars()
            .all(|ch| matches!(ch, '─' | '━' | '═' | '-' | '=' | '_' | '┄' | '┈'))
}

fn normalize_lines(screen: &str) -> Vec<String> {
    let plain = super::strip_ansi(screen).replace('\r', "");
    let lines = plain
        .lines()
        .map(str::trim_end)
        .filter(|line| !line.trim().is_empty())
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    let keep = lines.len().saturating_sub(35);
    lines.into_iter().skip(keep).collect()
}

fn strip_cursor_prefix(line: &str) -> (bool, &str) {
    let trimmed = line.trim_start();
    for marker in ['❯', '›', '▶', '●'] {
        if let Some(rest) = trimmed.strip_prefix(marker) {
            return (true, rest.trim_start());
        }
    }
    if let Some(rest) = trimmed.strip_prefix("> ") {
        return (true, rest.trim_start());
    }
    (false, trimmed)
}

fn parse_numbered_choice(line: &str) -> Option<(bool, usize, String)> {
    let (selected, rest) = strip_cursor_prefix(line);
    let rest = if let Some(inner) = rest.strip_prefix('[') {
        let end = inner.find(']')?;
        let num = inner[..end].trim().parse::<usize>().ok()?;
        let label = inner[end + 1..].trim();
        if label.is_empty() {
            return None;
        }
        return Some((selected, num, label.to_string()));
    } else {
        rest
    };

    let digits_len = rest
        .bytes()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    if digits_len == 0 {
        return None;
    }
    let after_digits = &rest[digits_len..];
    let sep_len = if after_digits.starts_with(". ") || after_digits.starts_with(") ") {
        2
    } else if after_digits.starts_with('.') || after_digits.starts_with(')') {
        1
    } else {
        return None;
    };
    let num = rest[..digits_len].parse::<usize>().ok()?;
    let label = after_digits[sep_len..].trim();
    if label.is_empty() {
        return None;
    }
    Some((selected, num, label.to_string()))
}

fn extract_numbered_menu(lines: &[String]) -> Option<(usize, Vec<ParsedChoice>)> {
    let mut end = lines.len();
    while end > 0 {
        let start_candidate = end - 1;
        if parse_numbered_choice(&lines[start_candidate]).is_some() {
            let mut items = Vec::new();
            let mut idx = start_candidate;
            let mut expected_next: Option<usize> = None;
            while let Some((selected, num, text)) = parse_numbered_choice(&lines[idx]) {
                if let Some(expected) = expected_next
                    && num + 1 != expected
                {
                    break;
                }
                expected_next = Some(num);
                items.push(ParsedChoice { text, selected });
                if idx == 0 {
                    break;
                }
                idx -= 1;
                if parse_numbered_choice(&lines[idx]).is_none() {
                    break;
                }
            }
            if items.len() >= 2 {
                items.reverse();
                let first_menu_idx = end - items.len();
                return Some((first_menu_idx, items));
            }
        }
        end -= 1;
    }
    None
}

fn looks_like_short_choice_line(line: &str) -> bool {
    let trimmed = line.trim();
    !trimmed.is_empty()
        && !is_divider_line(trimmed)
        && trimmed.chars().count() <= 72
        && !trimmed.ends_with(':')
        && !trimmed.ends_with('?')
}

fn extract_cursor_menu(lines: &[String]) -> Option<(usize, Vec<ParsedChoice>)> {
    for anchor in (0..lines.len()).rev() {
        let (has_cursor, text) = strip_cursor_prefix(&lines[anchor]);
        if !has_cursor || text.is_empty() || !looks_like_short_choice_line(text) {
            continue;
        }
        let mut start = anchor;
        while start > 0 {
            let prev = &lines[start - 1];
            let (_, prev_text) = strip_cursor_prefix(prev);
            if looks_like_short_choice_line(prev_text) && prev.starts_with(char::is_whitespace) {
                start -= 1;
            } else {
                break;
            }
        }
        let mut end = anchor + 1;
        while end < lines.len() {
            let next = &lines[end];
            let (_, next_text) = strip_cursor_prefix(next);
            if looks_like_short_choice_line(next_text) && next.starts_with(char::is_whitespace) {
                end += 1;
            } else {
                break;
            }
        }
        if end - start >= 2 {
            let choices = lines[start..end]
                .iter()
                .map(|line| {
                    let (selected, label) = strip_cursor_prefix(line);
                    ParsedChoice {
                        text: label.to_string(),
                        selected,
                    }
                })
                .collect::<Vec<_>>();
            return Some((start, choices));
        }
    }
    None
}

fn build_navigation_options(choices: &[ParsedChoice]) -> Vec<TuiPromptOption> {
    let selected_idx = choices.iter().position(|c| c.selected).unwrap_or(0);
    choices
        .iter()
        .enumerate()
        .map(|(i, choice)| {
            let mut keys = Vec::new();
            if i > selected_idx {
                for _ in 0..(i - selected_idx) {
                    keys.push("Down".to_string());
                }
            } else if i < selected_idx {
                for _ in 0..(selected_idx - i) {
                    keys.push("Up".to_string());
                }
            }
            keys.push("Enter".to_string());
            TuiPromptOption {
                label: Some((i + 1).to_string()),
                text: choice.text.clone(),
                selected: i == selected_idx,
                option_type: Some("select".to_string()),
                keys,
            }
        })
        .collect()
}

fn build_context_excerpt(lines: &[String], max_lines: usize) -> String {
    let filtered = lines
        .iter()
        .map(|line| line.trim())
        .filter(|line| !line.is_empty() && !is_divider_line(line))
        .collect::<Vec<_>>();
    let start = filtered.len().saturating_sub(max_lines);
    let joined = filtered[start..].join("\n");
    if joined.chars().count() <= 400 {
        joined
    } else {
        joined.chars().take(400).collect::<String>() + "…"
    }
}

fn detect_yes_no_prompt(lines: &[String]) -> Option<DetectedBlockedPrompt> {
    let tail_start = lines.len().saturating_sub(6);
    let tail = &lines[tail_start..];
    let marker_hit = tail.iter().rev().any(|line| {
        let lower = line.to_ascii_lowercase();
        lower.contains("[y/n]")
            || lower.contains("(y/n)")
            || lower.contains("[yes/no]")
            || lower.contains("(yes/no)")
            || (lower.trim_end().ends_with('?')
                && (lower.contains("allow")
                    || lower.contains("approve")
                    || lower.contains("proceed")
                    || lower.contains("confirm")
                    || lower.contains("permission")))
    });
    if !marker_hit {
        return None;
    }
    let default_no = tail
        .iter()
        .any(|line| line.contains("[y/N]") || line.contains("(y/N)") || line.contains("[yes/No]"));
    let description = build_context_excerpt(tail, 5);
    Some(DetectedBlockedPrompt {
        description: if description.is_empty() {
            "Confirmation requested".to_string()
        } else {
            description
        },
        options: vec![
            TuiPromptOption {
                label: Some("1".to_string()),
                text: "Yes / Allow".to_string(),
                selected: !default_no,
                option_type: Some("select".to_string()),
                keys: vec!["y".to_string(), "Enter".to_string()],
            },
            TuiPromptOption {
                label: Some("2".to_string()),
                text: "No / Deny".to_string(),
                selected: default_no,
                option_type: Some("select".to_string()),
                keys: vec!["n".to_string(), "Enter".to_string()],
            },
        ],
        multi_select: false,
    })
}

pub(crate) fn detect_blocked_prompt(screen: &str) -> DetectedBlockedPrompt {
    let lines = normalize_lines(screen);

    if let Some((menu_start, choices)) =
        extract_numbered_menu(&lines).or_else(|| extract_cursor_menu(&lines))
    {
        let context = build_context_excerpt(&lines[..menu_start], 6);
        return DetectedBlockedPrompt {
            description: if context.is_empty() {
                "Waiting for selection".to_string()
            } else {
                context
            },
            options: build_navigation_options(&choices),
            multi_select: false,
        };
    }

    if let Some(yes_no) = detect_yes_no_prompt(&lines) {
        return yes_no;
    }

    let excerpt = build_context_excerpt(&lines, 6);
    let description = if excerpt.is_empty() {
        "Terminal waiting for confirmation".to_string()
    } else {
        format!("Terminal waiting for confirmation:\n{excerpt}")
    };
    DetectedBlockedPrompt {
        description,
        options: vec![
            TuiPromptOption {
                label: Some("1".to_string()),
                text: "Allow / Confirm (Enter)".to_string(),
                selected: true,
                option_type: Some("select".to_string()),
                keys: vec!["Enter".to_string()],
            },
            TuiPromptOption {
                label: Some("2".to_string()),
                text: "Option 2 (↓ + Enter)".to_string(),
                selected: false,
                option_type: Some("select".to_string()),
                keys: vec!["Down".to_string(), "Enter".to_string()],
            },
            TuiPromptOption {
                label: Some("3".to_string()),
                text: "Deny / Cancel (Esc)".to_string(),
                selected: false,
                option_type: Some("select".to_string()),
                keys: vec!["Escape".to_string()],
            },
        ],
        multi_select: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_numbered_cursor_menu_from_first_item() {
        let screen = "\
\x1b[1mRun shell command?\x1b[0m
  rm -rf ./dist
────────────────────
❯ 1. Allow once
  2. Always allow
  3. Deny
";
        let prompt = detect_blocked_prompt(screen);
        assert!(!prompt.multi_select);
        assert!(prompt.description.contains("Run shell command?"));
        assert!(prompt.description.contains("rm -rf ./dist"));
        assert_eq!(prompt.options.len(), 3);
        assert_eq!(prompt.options[0].text, "Allow once");
        assert!(prompt.options[0].selected);
        assert_eq!(prompt.options[0].keys, vec!["Enter"]);
        assert_eq!(prompt.options[1].text, "Always allow");
        assert_eq!(prompt.options[1].keys, vec!["Down", "Enter"]);
        assert_eq!(prompt.options[2].text, "Deny");
        assert_eq!(prompt.options[2].keys, vec!["Down", "Down", "Enter"]);
    }

    #[test]
    fn computes_up_navigation_when_middle_item_selected() {
        let screen = "\
Approve file write?
  1. Allow once
❯ 2. Always allow
  3. Cancel
";
        let prompt = detect_blocked_prompt(screen);
        assert_eq!(prompt.options.len(), 3);
        assert_eq!(prompt.options[0].keys, vec!["Up", "Enter"]);
        assert_eq!(prompt.options[1].keys, vec!["Enter"]);
        assert!(prompt.options[1].selected);
        assert_eq!(prompt.options[2].keys, vec!["Down", "Enter"]);
    }

    #[test]
    fn parses_unnumbered_cursor_choices() {
        let screen = "\
Run git status?
  Allow once
› Always allow
  Deny
";
        let prompt = detect_blocked_prompt(screen);
        assert_eq!(prompt.options.len(), 3);
        assert_eq!(prompt.options[0].text, "Allow once");
        assert_eq!(prompt.options[0].keys, vec!["Up", "Enter"]);
        assert_eq!(prompt.options[1].text, "Always allow");
        assert_eq!(prompt.options[1].keys, vec!["Enter"]);
        assert_eq!(prompt.options[2].keys, vec!["Down", "Enter"]);
    }

    #[test]
    fn parses_yes_no_prompt() {
        let screen = "Apply patch to Cargo.toml? [y/N]\n";
        let prompt = detect_blocked_prompt(screen);
        assert_eq!(prompt.options.len(), 2);
        assert_eq!(prompt.options[0].keys, vec!["y", "Enter"]);
        assert_eq!(prompt.options[1].keys, vec!["n", "Enter"]);
        assert!(prompt.options[1].selected);
    }

    #[test]
    fn falls_back_to_generic_actions_for_unknown_blocked_screen() {
        let screen = "Waiting for user action in custom dialog\nPress Enter or Esc\n";
        let prompt = detect_blocked_prompt(screen);
        assert_eq!(prompt.options.len(), 3);
        assert_eq!(prompt.options[0].keys, vec!["Enter"]);
        assert_eq!(prompt.options[1].keys, vec!["Down", "Enter"]);
        assert_eq!(prompt.options[2].keys, vec!["Escape"]);
        assert!(
            prompt
                .description
                .contains("Terminal waiting for confirmation")
        );
    }
}
