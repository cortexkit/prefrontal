//! The module half of the Pi Qwen persona contract.
//! `test-vectors/pi-persona-material-qwen-v1/request.json` is the
//! `persona.material` request CortexKit's former Pi plugin sent for a
//! router-selected Qwen model. Keep that capture pinned; verify that its request without an agent ID is refused, then replay
//! the captured model on a registered head's applied plan.

use prefrontal_core_module::persona::manifest::ToolCatalog;
use prefrontal_core_module::persona::ops::dispatch_with_project;
use prefrontal_core_module::persona::wire::{AuthenticatedActor, OP_MATERIAL};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use serde_json::Value;
use sha2::{Digest, Sha256};

const REQUEST: &str =
    include_str!("../../../../test-vectors/pi-persona-material-qwen-v1/request.json");
const MANIFEST: &str =
    include_str!("../../../../test-vectors/pi-persona-material-qwen-v1/SHA256SUMS");

#[test]
fn pi_qwen_request_vector_matches_its_manifest() {
    let (digest, name) = MANIFEST.trim_end().split_once("  ").unwrap();
    assert_eq!(name, "request.json");
    assert_eq!(format!("{:x}", Sha256::digest(REQUEST.as_bytes())), digest);
}

#[test]
fn module_accepts_the_pi_selected_qwen_model_on_an_applied_plan() {
    let root = prefrontal_test_support::scratch_root()
        .join(format!("pi-persona-qwen-vector-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let store = open_migrated_for_tests(&dev_descriptor(
        "pi-persona-qwen-vector",
        root.join("store.db").to_string_lossy().to_string(),
    ))
    .unwrap();
    let mut request: Value = serde_json::from_str(REQUEST).unwrap();
    assert_eq!(request["target"]["role"], "alfonso");
    assert_eq!(request["context"]["agent"]["role"], "alfonso");
    // The actor is the session the request correlates with, as the Pi route
    // authenticates it.
    let session_id = request["correlation"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    let actor = AuthenticatedActor {
        session_id: session_id.clone(),
        person: false,
    };
    let serve = |params| {
        dispatch_with_project(
            OP_MATERIAL,
            params,
            Some(actor.clone()),
            &store,
            Some(&root),
            Some(&ToolCatalog::default()),
        )
    };
    let historical_reply = serve(request.clone());
    assert_eq!(
        historical_reply["error"]["code"], "invalid_request",
        "{historical_reply}"
    );

    request["target"]["role"] = "swe-head".into();
    request["context"]["agent"]["role"] = "swe-head".into();
    let null_reply = serve(request.clone());
    assert_eq!(
        null_reply["error"]["code"], "persona_not_ready",
        "{null_reply}"
    );

    let agent = "qwen-head";
    store
        .register_inbox_test_head(agent, "pi", &session_id)
        .unwrap();
    prefrontal_core_module::persona_selection_test_support::seed_applied_head_persona(
        &store, agent,
    );
    let role = "cortexkit.persona-swe-head";
    request["target"]["role"] = role.into();
    request["target"]["agent_id"] = agent.into();
    request["context"]["agent"]["role"] = role.into();
    request["context"]["agent"]["agent_id"] = agent.into();
    request["context"]["agent"]["name"] = store.get_agent_row(agent).unwrap().unwrap().name.into();
    let reply = serve(request);
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
    assert!(
        reply["bytes_utf8"]
            .as_str()
            .is_some_and(|text| text.contains("Fixture persona.")),
        "module refused the Pi request: {reply}"
    );
}
