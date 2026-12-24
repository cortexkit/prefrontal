//! What the tools of the open sidekick sessions keep until their session ends.

use prefrontal_core::held_memory::{HeldBytes, HeldReport, TryHold, LOCK_WAIT};

use super::{ReaderWebSearchRegistry, SessionTools, SidekickToolRegistry, WebSearchBudget};

impl SidekickToolRegistry {
    pub(in crate::manager_runtime) fn held_memory(&self, report: &mut HeldReport) {
        report.nested(
            "sidekick.sessions",
            &self.sessions,
            |sessions, meter| {
                let names: usize = sessions.keys().map(|name| name.held_bytes(meter)).sum();
                (names, sessions.values().cloned().collect::<Vec<_>>())
            },
            |tools, meter| {
                let calls = tools
                    .calls
                    .try_hold(LOCK_WAIT, |calls| calls.held_bytes(meter));
                let submitted = tools
                    .submitted
                    .try_hold(LOCK_WAIT, |submitted| submitted.held_bytes(meter));
                std::mem::size_of::<SessionTools>() + calls.unwrap_or(0) + submitted.unwrap_or(0)
            },
        );
    }
}

impl ReaderWebSearchRegistry {
    pub(in crate::manager_runtime) fn held_memory(&self, report: &mut HeldReport) {
        report.measured(
            "sidekick.web_search_sessions",
            &self.sessions,
            |sessions, meter| {
                let names: usize = sessions.keys().map(|name| name.held_bytes(meter)).sum();
                let each = std::mem::size_of::<(String, WebSearchBudget)>();
                (sessions.len(), names + sessions.len() * each)
            },
        );
    }
}
