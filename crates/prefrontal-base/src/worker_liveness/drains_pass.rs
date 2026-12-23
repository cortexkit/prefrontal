//! The drains ledger label and the non-terminal census shared across passes.

use prefrontal_core_store::task_census::NonTerminalCensus;

/// Names the drains step in progress in the store ledger (`drains:<step>`) and puts
/// the enclosing label back when the step ends.
pub struct DrainsStepLabel(Option<String>);

impl DrainsStepLabel {
    pub fn enter(step: &'static str) -> Self {
        Self(prefrontal_core::write_ledger::replace_store_label(format!(
            "drains:{step}"
        )))
    }
}

impl Drop for DrainsStepLabel {
    fn drop(&mut self) {
        if let Some(previous) = self.0.take() {
            prefrontal_core::write_ledger::replace_store_label(previous);
        }
    }
}

/// One census per work service, refreshed on every read rather than tied to one
/// drains pass. The mutex keeps overlapping readers from publishing out of order.
pub type TaskCensus = tokio::sync::Mutex<Option<NonTerminalCensus>>;
