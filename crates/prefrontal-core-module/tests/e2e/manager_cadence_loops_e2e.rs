use crate::common;

use common::host_rig::{HostState, Rig};
use rusqlite::Connection;
use serde_json::json;

#[tokio::test]
#[ignore]
async fn ask_silence_module_owned_answer_delivery_and_proceed_wakes() {
    let mut rig = Rig::start("cadence-ask", "prov-cadence-ask", HostState::default()).await;
    let enabled: bool = Connection::open(rig.core_store_path())
        .unwrap()
        .query_row(
            "SELECT enabled FROM manager_cadence_config WHERE key='silence_loops'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(enabled, "core enables cadence at boot");
    // Answers and proceed notices are inbox items for the asking head, so both
    // askers are live head agents, as every real head is.
    common::ensure_head(&rig.core_store_path(), "opencode", "session-1");
    common::ensure_head(&rig.core_store_path(), "opencode", "ses_asker");

    let filed = rig
        .head_tool(
            "session-1",
            "ask",
            json!({
                "action": "create",
                "question": "Pick a path?",
                "options": ["Use A", "Use B"],
                "default_decision": "Use A",
                "why_it_matters": "The path decides which fixture runs.",
                "scope": "This rig",
                "reversibility": 0.9,
            }),
        )
        .await;
    let answered = common::head_runner::filed_ask_id(&filed);
    // Let the wire operation stamp the real current time so retention does not
    // remove the answer before its delivery pass.
    rig.op_as_operator(
        "ask.persist_answer",
        json!({ "requestID": answered, "answer": "Use B" }),
    )
    .await;

    // The module computes the silence policy itself from config (a client-supplied policy is
    // ignored). With hands_off, an easily undone ask is a pure FYI under the fixed silence
    // constants, so the next sweep proceeds on the default without a veto window.
    let project_config_dir = rig.project_root.join(".cortexkit");
    std::fs::create_dir_all(&project_config_dir).unwrap();
    std::fs::write(
        project_config_dir.join("prefrontal.jsonc"),
        r#"{ "autonomy": { "level": 0.9 } }"#,
    )
    .unwrap();
    let filed = rig
        .head_tool(
            "ses_asker",
            "ask",
            json!({
                "action": "create",
                "question": "Proceed on default?",
                "options": ["Continue safely", "Stop"],
                "default_decision": "Continue safely",
                "why_it_matters": "Silence continues the rig's work.",
                "scope": "This rig",
                "reversibility": 0.95,
            }),
        )
        .await;
    common::head_runner::filed_ask_id(&filed);

    rig.sweep().await;
}
