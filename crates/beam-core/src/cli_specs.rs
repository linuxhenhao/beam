//! Static metadata for supported CLI adapters.
//!
//! Single source of truth for per-CLI registration data shared by
//! beam-cli (setup wizard), beam-daemon (zellij adopt, workflow resume),
//! and beam-worker (spawn env, prompt passing). Adding a new CLI adapter
//! requires exactly one new row in [`CLI_SPECS`] here (plus the adapter
//! implementation in beam-worker).

/// How the worker decides a TUI CLI is ready for its first input.
///
/// The gate exists because TUI CLIs drop keystrokes typed before their input
/// UI is initialized, so the first input of a fresh session waits for one of
/// these signals. Keeping the signal structural ([`ReadyProbe::PromptLine`])
/// rather than a literal prompt character means a CLI that restyles its
/// composer (`›` -> `❯` -> `->`) keeps working without a code change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadyProbe {
    /// No gate: the CLI takes the initial prompt via spawn args, or the
    /// adapter gates itself.
    None,
    /// Ready when any of these substrings appears in the viewport
    /// (case-insensitive), e.g. a CLI's welcome banner.
    Text(&'static [&'static str]),
    /// Ready when a composer input line appears in the viewport: the leading
    /// non-whitespace cell of a line is a prompt glyph (codex `›`, traex `❯`,
    /// kimi `>`), optionally behind a box border.
    PromptLine,
}

/// Static description of one supported CLI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CliSpec {
    /// Canonical CLI identifier used in bot config and session records.
    pub cli_id: &'static str,
    /// Human-readable label shown in the setup wizard.
    pub label: &'static str,
    /// Binary names probed on PATH by the setup wizard, in priority order.
    pub bin_candidates: &'static [&'static str],
    /// Default launch args suggested by the setup wizard for this CLI.
    pub default_cli_args: &'static [&'static str],
    /// Lowercase substrings matched (in [`CLI_SPECS`] order) against a zellij
    /// pane command basename to recognize this CLI during adopt. Empty means
    /// the CLI is never auto-recognized from a pane command.
    pub adopt_command_patterns: &'static [&'static str],
    /// Whether the adapter implements `init.resume` (workflow resume).
    pub supports_resume: bool,
    /// Whether the CLI accepts an initial prompt via spawn args while staying
    /// interactive (opencode `--prompt`, gemini `-i`).
    pub passes_initial_prompt_via_args: bool,
    /// Signal the CLI's TUI emits once its input UI is initialized. The worker
    /// waits for it before the first `write_input` so keystrokes typed during
    /// TUI boot are not dropped.
    pub ready_probe: ReadyProbe,
    /// Whether the worker injects `TERM=xterm-256color` when the inherited
    /// TERM is missing/empty/`dumb` (codex/traex require it).
    pub inject_term_xterm: bool,
}

/// All supported CLIs, in setup-wizard display order.
pub const CLI_SPECS: &[CliSpec] = &[
    CliSpec {
        cli_id: "claude-code",
        label: "Claude",
        bin_candidates: &["claude"],
        default_cli_args: &[
            "--dangerously-skip-permissions",
            "--settings",
            r#"{"skipDangerousModePermissionPrompt":true,"permissions":{"defaultMode":"bypassPermissions"}}"#,
            "--disallowed-tools",
            "EnterPlanMode,ExitPlanMode",
        ],
        adopt_command_patterns: &["claude"],
        supports_resume: true,
        passes_initial_prompt_via_args: false,
        ready_probe: ReadyProbe::Text(&["Welcome"]),
        inject_term_xterm: false,
    },
    CliSpec {
        cli_id: "codex",
        label: "Codex",
        bin_candidates: &["codex"],
        default_cli_args: &[
            "--dangerously-bypass-approvals-and-sandbox",
            "--no-alt-screen",
        ],
        adopt_command_patterns: &["codex"],
        supports_resume: true,
        passes_initial_prompt_via_args: false,
        ready_probe: ReadyProbe::PromptLine,
        inject_term_xterm: true,
    },
    CliSpec {
        cli_id: "traex",
        label: "Traex",
        bin_candidates: &["traex"],
        default_cli_args: &["-y"],
        adopt_command_patterns: &["traex"],
        supports_resume: true,
        passes_initial_prompt_via_args: false,
        ready_probe: ReadyProbe::PromptLine,
        inject_term_xterm: true,
    },
    CliSpec {
        cli_id: "coco",
        label: "CoCo",
        bin_candidates: &["coco"],
        default_cli_args: &[
            "--yolo",
            "--disallowed-tool",
            "EnterPlanMode",
            "--disallowed-tool",
            "ExitPlanMode",
        ],
        adopt_command_patterns: &[],
        supports_resume: true,
        passes_initial_prompt_via_args: false,
        ready_probe: ReadyProbe::Text(&["Welcome"]),
        inject_term_xterm: false,
    },
    CliSpec {
        cli_id: "gemini",
        label: "Gemini",
        bin_candidates: &["gemini"],
        default_cli_args: &["--yolo"],
        adopt_command_patterns: &["gemini"],
        supports_resume: false,
        passes_initial_prompt_via_args: true,
        ready_probe: ReadyProbe::None,
        inject_term_xterm: false,
    },
    CliSpec {
        cli_id: "opencode",
        label: "OpenCode",
        bin_candidates: &["opencode-cli", "opencode"],
        default_cli_args: &[],
        adopt_command_patterns: &["opencode"],
        supports_resume: false,
        passes_initial_prompt_via_args: true,
        ready_probe: ReadyProbe::None,
        inject_term_xterm: false,
    },
    CliSpec {
        cli_id: "hermes",
        label: "Hermes",
        bin_candidates: &["hermes"],
        default_cli_args: &["--yolo", "--accept-hooks", "--pass-session-id"],
        adopt_command_patterns: &["hermes"],
        supports_resume: true,
        passes_initial_prompt_via_args: false,
        ready_probe: ReadyProbe::Text(&["Welcome"]),
        inject_term_xterm: false,
    },
    CliSpec {
        cli_id: "antigravity",
        label: "Antigravity",
        bin_candidates: &["agy"],
        default_cli_args: &["--dangerously-skip-permissions"],
        adopt_command_patterns: &[],
        supports_resume: true,
        passes_initial_prompt_via_args: false,
        ready_probe: ReadyProbe::Text(&["Welcome"]),
        inject_term_xterm: false,
    },
    CliSpec {
        cli_id: "kimi",
        label: "Kimi",
        bin_candidates: &["kimi"],
        default_cli_args: &["--yolo"],
        adopt_command_patterns: &["kimi"],
        supports_resume: true,
        passes_initial_prompt_via_args: false,
        ready_probe: ReadyProbe::Text(&["Welcome to Kimi Code"]),
        inject_term_xterm: false,
    },
    CliSpec {
        cli_id: "grok",
        label: "Grok Build",
        bin_candidates: &["grok"],
        default_cli_args: &["--always-approve", "--no-alt-screen"],
        adopt_command_patterns: &["grok"],
        supports_resume: true,
        passes_initial_prompt_via_args: false,
        ready_probe: ReadyProbe::Text(&["Grok"]),
        inject_term_xterm: false,
    },
];

/// Look up the spec for a CLI id. Returns `None` for unknown ids.
pub fn cli_spec(cli_id: &str) -> Option<&'static CliSpec> {
    CLI_SPECS.iter().find(|spec| spec.cli_id == cli_id)
}

/// Whether the worker adapter for `cli_id` has a reliable transcript
/// occurrence model for binding submitted input to completed output.
///
/// This is used to freeze `Session.strict_turn_attribution` at session
/// creation. Keep it in sync with the adapters that override
/// `Adapter::supports_turn_attribution` in beam-worker.
pub fn supports_turn_attribution(cli_id: &str) -> bool {
    matches!(cli_id, "claude-code" | "codex" | "traex")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_spec_has_id_label_and_bins() {
        for spec in CLI_SPECS {
            assert!(!spec.cli_id.is_empty(), "empty cli_id");
            assert!(!spec.label.is_empty(), "{}: empty label", spec.cli_id);
            assert!(
                !spec.bin_candidates.is_empty(),
                "{}: empty bin_candidates",
                spec.cli_id
            );
        }
    }

    #[test]
    fn cli_spec_lookup() {
        assert_eq!(cli_spec("kimi").map(|s| s.label), Some("Kimi"));
        assert!(cli_spec("no-such-cli").is_none());
    }

    #[test]
    fn cli_ids_are_unique() {
        let mut ids: Vec<_> = CLI_SPECS.iter().map(|s| s.cli_id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), CLI_SPECS.len(), "duplicate cli_id in CLI_SPECS");
    }

    #[test]
    fn turn_attribution_support_is_limited_to_verified_adapters() {
        assert!(supports_turn_attribution("claude-code"));
        assert!(supports_turn_attribution("codex"));
        assert!(supports_turn_attribution("traex"));
        for spec in CLI_SPECS {
            if !matches!(spec.cli_id, "claude-code" | "codex" | "traex") {
                assert!(
                    !supports_turn_attribution(spec.cli_id),
                    "{} must stay on legacy attribution",
                    spec.cli_id
                );
            }
        }
    }

    // The assertions below lock the flags to the behavior that was previously
    // hard-coded at the individual call sites. Update them only when a CLI
    // genuinely changes capability.

    #[test]
    fn resume_support_matches_legacy_allow_list() {
        let resume: Vec<_> = CLI_SPECS
            .iter()
            .filter(|s| s.supports_resume)
            .map(|s| s.cli_id)
            .collect();
        assert_eq!(
            resume,
            vec![
                "claude-code",
                "codex",
                "traex",
                "coco",
                "hermes",
                "antigravity",
                "kimi",
                "grok"
            ]
        );
    }

    #[test]
    fn initial_prompt_via_args_matches_legacy_list() {
        let pass: Vec<_> = CLI_SPECS
            .iter()
            .filter(|s| s.passes_initial_prompt_via_args)
            .map(|s| s.cli_id)
            .collect();
        assert_eq!(pass, vec!["gemini", "opencode"]);
    }

    #[test]
    fn ready_probes_match_expected_list() {
        let gated: Vec<_> = CLI_SPECS
            .iter()
            .filter_map(|s| match s.ready_probe {
                ReadyProbe::None => None,
                probe => Some((s.cli_id, probe)),
            })
            .collect();
        assert_eq!(
            gated,
            vec![
                ("claude-code", ReadyProbe::Text(&["Welcome"])),
                ("codex", ReadyProbe::PromptLine),
                ("traex", ReadyProbe::PromptLine),
                ("coco", ReadyProbe::Text(&["Welcome"])),
                ("hermes", ReadyProbe::Text(&["Welcome"])),
                ("antigravity", ReadyProbe::Text(&["Welcome"])),
                ("kimi", ReadyProbe::Text(&["Welcome to Kimi Code"])),
                ("grok", ReadyProbe::Text(&["Grok"])),
            ]
        );
    }

    #[test]
    fn term_injection_matches_legacy_list() {
        let term: Vec<_> = CLI_SPECS
            .iter()
            .filter(|s| s.inject_term_xterm)
            .map(|s| s.cli_id)
            .collect();
        assert_eq!(term, vec!["codex", "traex"]);
    }

    #[test]
    fn default_args_match_legacy_values() {
        assert_eq!(
            cli_spec("claude-code").unwrap().default_cli_args,
            &[
                "--dangerously-skip-permissions",
                "--settings",
                r#"{"skipDangerousModePermissionPrompt":true,"permissions":{"defaultMode":"bypassPermissions"}}"#,
                "--disallowed-tools",
                "EnterPlanMode,ExitPlanMode",
            ]
        );
        assert_eq!(
            cli_spec("codex").unwrap().default_cli_args,
            &[
                "--dangerously-bypass-approvals-and-sandbox",
                "--no-alt-screen"
            ]
        );
        assert_eq!(cli_spec("traex").unwrap().default_cli_args, &["-y"]);
        assert_eq!(
            cli_spec("coco").unwrap().default_cli_args,
            &[
                "--yolo",
                "--disallowed-tool",
                "EnterPlanMode",
                "--disallowed-tool",
                "ExitPlanMode",
            ]
        );
        assert_eq!(cli_spec("gemini").unwrap().default_cli_args, &["--yolo"]);
        assert!(cli_spec("opencode").unwrap().default_cli_args.is_empty());
        assert_eq!(
            cli_spec("hermes").unwrap().default_cli_args,
            &["--yolo", "--accept-hooks", "--pass-session-id"]
        );
        assert_eq!(
            cli_spec("antigravity").unwrap().default_cli_args,
            &["--dangerously-skip-permissions"]
        );
        assert_eq!(cli_spec("kimi").unwrap().default_cli_args, &["--yolo"]);
        assert_eq!(
            cli_spec("grok").unwrap().default_cli_args,
            &["--always-approve", "--no-alt-screen"]
        );
    }

    #[test]
    fn adopt_patterns_match_legacy_recognition() {
        let recognized: Vec<_> = CLI_SPECS
            .iter()
            .filter(|s| !s.adopt_command_patterns.is_empty())
            .map(|s| s.cli_id)
            .collect();
        assert_eq!(
            recognized,
            vec![
                "claude-code",
                "codex",
                "traex",
                "gemini",
                "opencode",
                "hermes",
                "kimi",
                "grok"
            ]
        );
    }

    #[test]
    fn adopt_patterns_do_not_overlap_across_clis() {
        // A pattern of one CLI must not be a substring of another CLI's
        // pattern, otherwise CLI_SPECS ordering would decide recognition.
        for (i, a) in CLI_SPECS.iter().enumerate() {
            for b in CLI_SPECS.iter().skip(i + 1) {
                for pa in a.adopt_command_patterns {
                    for pb in b.adopt_command_patterns {
                        assert!(
                            !pa.contains(pb) && !pb.contains(pa),
                            "adopt patterns overlap: {} ({}) vs {} ({})",
                            a.cli_id,
                            pa,
                            b.cli_id,
                            pb
                        );
                    }
                }
            }
        }
    }
}
