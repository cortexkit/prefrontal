//! Activating a head's persona: the catalog persona a hire installed, and the
//! selected revision before a head's plan is composed.

use super::ManagerRuntime;

impl ManagerRuntime {
    /// Read a stored local hire revision or the persona in the applied plan.
    pub fn activate_selected_head_persona(
        &self,
        agent_id: &str,
        _operator: Option<&str>,
    ) -> Result<Option<String>, subc_protocol::ErrorBody> {
        crate::persona::ledger::applied_head_revision(&self.store, agent_id)
            .map_err(|error| subc_protocol::ErrorBody::new(error.code, error.message))
    }
}
