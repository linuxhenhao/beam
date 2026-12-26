use super::*;

/// Which deterministic detector currently owns the active TUI prompt card.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PromptSource {
    GrokPlan,
    MuxBlocked,
}

/// Shared TUI prompt state for deterministic prompt detectors (grok plan
/// approval, mux `blocked` dialogs) and the Feishu prompt-card round trip.
#[derive(Debug, Clone, Default)]
pub(crate) struct PromptRuntime {
    active: Option<PromptSource>,
}

impl PromptRuntime {
    /// Activate the prompt for `source` if no other prompt is active.
    pub(crate) fn activate(&mut self, source: PromptSource) -> bool {
        if self.active.is_some() {
            return false;
        }
        self.active = Some(source);
        true
    }

    /// Clear the active prompt only if `source` owns it.
    pub(crate) fn clear_if(&mut self, source: PromptSource) -> bool {
        if self.active != Some(source) {
            return false;
        }
        self.active = None;
        true
    }

    /// Clear any active prompt (used when the user answers via Feishu or sends
    /// new input in the terminal).
    pub(crate) fn clear_any(&mut self) -> bool {
        self.active.take().is_some()
    }

    #[cfg(test)]
    pub(crate) fn active_source(&self) -> Option<PromptSource> {
        self.active
    }
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prompt_sources_do_not_clear_each_other() {
        let mut runtime = PromptRuntime::default();
        assert!(runtime.activate(PromptSource::GrokPlan));
        assert!(!runtime.activate(PromptSource::MuxBlocked));
        assert!(!runtime.clear_if(PromptSource::MuxBlocked));
        assert_eq!(runtime.active_source(), Some(PromptSource::GrokPlan));

        assert!(runtime.clear_if(PromptSource::GrokPlan));
        assert!(runtime.activate(PromptSource::MuxBlocked));
        assert!(!runtime.clear_if(PromptSource::GrokPlan));
        assert_eq!(runtime.active_source(), Some(PromptSource::MuxBlocked));

        assert!(runtime.clear_any());
        assert!(runtime.active_source().is_none());
    }
}
