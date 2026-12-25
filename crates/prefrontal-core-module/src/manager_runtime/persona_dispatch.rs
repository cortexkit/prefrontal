use serde_json::Value;

use super::ManagerRuntime;
use crate::persona::wire::AuthenticatedActor;

impl ManagerRuntime {
    pub(super) fn dispatch_persona_with_facts(
        &self,
        method: &str,
        params: Value,
        actor: Option<AuthenticatedActor>,
        project_root: Option<&std::path::Path>,
        tool_catalog: Option<&crate::persona::ToolCatalog>,
        facts: Option<crate::persona::ops::PersonaRuntimeFacts>,
    ) -> Value {
        let runtime_facts = match facts {
            Some(facts) => facts,
            None => self.resolve_persona_runtime_facts(
                &params,
                actor.as_ref().map(|actor| actor.session_id.as_str()),
            ),
        };
        let reconciler = match self.flows.require_flow_reconciler() {
            Ok(reconciler) => reconciler,
            Err(error) => {
                return crate::persona::wire::WireError::new(error.code, error.message).envelope();
            }
        };
        let mut reply = crate::persona::ops::dispatch_with_reconciler(
            method,
            params.clone(),
            actor,
            &self.store,
            project_root,
            tool_catalog,
            Some(&runtime_facts),
            reconciler,
            self.persona.campaign_pin_resumer(),
            self.persona.catalog_consumer(),
        );
        if method == crate::persona::wire::OP_CHECK {
            if let Err(error) = crate::persona::catalog::check::enrich_check_reply(
                &self.store,
                project_root,
                tool_catalog,
                &params,
                &mut reply,
            ) {
                return error.envelope();
            }
        }
        reply
    }
}
