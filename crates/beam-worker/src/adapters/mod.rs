pub mod antigravity;
pub mod claude;
pub mod coco;
pub mod codex;
pub mod gemini;
pub mod grok;
pub mod hermes;
pub mod kimi;
pub mod opencode;

use anyhow::{Result, bail};
use beam_core::InitConfig;
use beam_core::cli_specs::ReadyProbe;

use crate::adapter::{Adapter, CliAdapter};

type AdapterFactory = fn(&InitConfig) -> Box<dyn Adapter>;

/// cli_id → adapter factory.
///
/// Adding a new adapter takes three steps: a new module in this directory
/// implementing [`Adapter`], one row here, and one row in beam-core's
/// `cli_specs::CLI_SPECS` (setup wizard / adopt / resume metadata). See
/// `docs/design/add-cli-adapter.md`.
static REGISTRY: &[(&str, AdapterFactory)] = &[
    ("claude-code", claude::create),
    ("codex", codex::create),
    ("traex", codex::create_traex),
    ("opencode", opencode::create),
    ("gemini", gemini::create),
    ("coco", coco::create),
    ("hermes", hermes::create),
    ("antigravity", antigravity::create),
    ("kimi", kimi::create),
    ("grok", grok::create),
];

pub fn create_adapter(init: &InitConfig) -> Result<CliAdapter> {
    let Some((_, factory)) = REGISTRY.iter().find(|(cli_id, _)| *cli_id == init.cli_id) else {
        bail!("unsupported cli adapter: {}", init.cli_id);
    };
    Ok(CliAdapter::new(factory(init)))
}

pub fn passes_initial_prompt_via_args(cli_id: &str) -> bool {
    beam_core::cli_specs::cli_spec(cli_id)
        .map(|spec| spec.passes_initial_prompt_via_args)
        .unwrap_or(false)
}

/// The ready signal the worker waits for before the first `write_input`.
/// `ReadyProbe::None` disables the gate for CLIs that accept the initial prompt
/// via spawn args.
pub fn ready_probe(cli_id: &str) -> ReadyProbe {
    beam_core::cli_specs::cli_spec(cli_id)
        .map(|spec| spec.ready_probe)
        .unwrap_or(ReadyProbe::None)
}

#[cfg(test)]
mod tests {
    use super::{create_adapter, ready_probe};
    use crate::adapter::test_support::{home_test_lock, test_init};
    use beam_core::cli_specs::ReadyProbe;

    #[test]
    fn create_adapter_rejects_unknown_cli_ids() {
        let err = create_adapter(&test_init("unknown-cli")).expect_err("unknown cli should fail");
        assert!(err.to_string().contains("unsupported cli adapter"));
    }

    #[test]
    fn create_adapter_accepts_traex() {
        let init = test_init("traex");
        let adapter = create_adapter(&init).expect("traex should be supported");

        let spec = adapter.build_spawn_spec(&beam_core::InitConfig {
            cli_args: vec!["-y".to_string()],
            ..test_init("traex")
        });
        assert_eq!(spec.bin, "traex");
        assert!(spec.args.iter().any(|arg| arg == "-y"));
    }

    #[test]
    fn ready_probe_lookup() {
        assert_eq!(
            ready_probe("kimi"),
            ReadyProbe::Text(&["Welcome to Kimi Code"])
        );
        assert_eq!(ready_probe("claude-code"), ReadyProbe::Text(&["Welcome"]));
        assert_eq!(ready_probe("coco"), ReadyProbe::Text(&["Welcome"]));
        assert_eq!(ready_probe("hermes"), ReadyProbe::Text(&["Welcome"]));
        assert_eq!(ready_probe("antigravity"), ReadyProbe::PromptLine);
        assert_eq!(ready_probe("grok"), ReadyProbe::Text(&["Grok"]));
        assert_eq!(ready_probe("codex"), ReadyProbe::PromptLine);
        assert_eq!(ready_probe("traex"), ReadyProbe::PromptLine);
        assert_eq!(ready_probe("gemini"), ReadyProbe::None);
        assert_eq!(ready_probe("unknown-cli"), ReadyProbe::None);
    }

    /// Screen rows captured from a live Antigravity CLI 1.6.4 start-up: the
    /// UI has no "Welcome" banner, only its bare `>` composer above the
    /// shortcut/model footer, so the ready probe must accept that composer.
    #[test]
    fn antigravity_ready_probe_accepts_composer_above_footer() {
        let screen = concat!(
            "huangyu@yunas:~$ agy --dangerously-skip-permissions\n",
            " Antigravity CLI 1.6.4\n",
            " diwang90@gmail.com (Google AI Pro)\n",
            " Gemini Neon (High)\n",
            "────────────────────────────────────────────────────────────\n",
            ">\n",
            "────────────────────────────────────────────────────────────\n",
            "? for shortcuts                                    auto · Gemini Neon · high\n",
        );
        assert!(
            crate::adapter::probe_matches(screen, ready_probe("antigravity")),
            "antigravity composer should satisfy the ready gate"
        );
    }

    #[test]
    fn registry_covers_every_cli_spec() {
        // Adapter factories can touch process-global state (e.g. the hermes
        // runtime reset in `state_from_init`) or read HOME, so serialize with
        // the other adapter tests to avoid cross-test races.
        let _lock = home_test_lock()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        for spec in beam_core::cli_specs::CLI_SPECS {
            let init = test_init(spec.cli_id);
            let adapter = create_adapter(&init).unwrap_or_else(|err| {
                panic!(
                    "CLI_SPECS entry {} has no adapter factory: {err}",
                    spec.cli_id
                )
            });
            let spawn = adapter.build_spawn_spec(&init);
            assert!(
                !spawn.bin.trim().is_empty(),
                "CLI_SPECS entry {} built an empty spawn binary",
                spec.cli_id
            );
        }
    }
}
