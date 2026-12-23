use prefrontal_core_store::{
    agent_registry::{AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState},
    AlfonsoCoreStore,
};
use serde_json::{json, Value};
use std::sync::Arc;

pub fn catalog() -> Value {
    json!({"tools":[
        {"name":"z_tool","description":"verbatim\nZ ","input_schema":{"type":"object","properties":{}},"capabilities":["web.search/v1"]},
        {"name":"a_tool","description":"A","input_schema":{"type":"object","properties":{}},"capabilities":["ungranted","code.search.public/v1"]},
        {"name":"hidden","description":"hidden","input_schema":{},"capabilities":["ungranted"]},
        {"name":"untagged","description":"hidden","input_schema":{}}
    ]})
}

pub fn fixture_store() -> Arc<AlfonsoCoreStore> {
    store_with_harness(true, ResidenceHarness::OpenCode)
}

pub fn store_with_harness(
    register_scope: bool,
    harness: ResidenceHarness,
) -> Arc<AlfonsoCoreStore> {
    let store = crate::relay_custody::test_store();
    let machine = store.ensure_local_machine_binding().unwrap();
    let head = store
        .create_agent_row(&CreateAgentRow {
            name: "ALF".into(),
            tag: "alf".into(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness,
                address_json: if harness == ResidenceHarness::Broca {
                    json!({"session":"head","project_root":"/project"})
                } else {
                    json!({"server":"local","session":"head","version":1})
                }
                .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    if register_scope {
        store
            .register_head_session_scope(&head.agent_id, 1)
            .unwrap();
    }
    store
}
