use crate::clock::now_ms;
use crate::manager_runtime::ManagerRuntime;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;
use std::sync::Arc;

pub fn runtime() -> (ScratchDir, Arc<ManagerRuntime>, String) {
    runtime_with_approval_owner(Some(false))
}

pub fn runtime_with_approval_owner(
    owner: Option<bool>,
) -> (ScratchDir, Arc<ManagerRuntime>, String) {
    let dir = ScratchDir::new("consent-runtime");
    let path = dir.join("store.sqlite");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor("consent-runtime", path.to_string_lossy()))
            .unwrap(),
    );
    let machine = store.ensure_local_machine_binding().unwrap();
    let agent = store
        .claim_for_create(
            &CreateAgentRow {
                name: "ALF".into(),
                tag: "alf".into(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({"server":"local","session":"ses_head","version":1})
                        .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            },
            None,
        )
        .unwrap()
        .agent_id;
    store.reconcile_session_scopes(now_ms(), 60_000).unwrap();
    rusqlite::Connection::open(&path).unwrap().execute("UPDATE session_scope SET scope_ref='0123456789abcdef0123456789abcdef' WHERE agent_id=?1", [&agent]).unwrap();
    let runtime = Arc::new(ManagerRuntime::new_for_tests(
        store,
        dir.join("subc.json"),
        path,
        dir.join("project"),
    ));
    // Consent fixtures exercise local approvals without starting a daemon.
    if let Some(basal) = owner {
        runtime.flows.set_approval_owner_for_tests(basal);
    }
    (dir, runtime, agent)
}
