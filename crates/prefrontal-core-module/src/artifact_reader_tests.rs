use super::*;

use base64::Engine;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const PHONE_SESSION: &str = "ses_artifact_reader_phone";
const PHONE_AGENT_ID: &str = "agent_0000000000000001";
const PHONE_PROJECT_ID: &str = "phone-reader-project";
const OTHER_PROJECT_ID: &str = "another-project";
const OTHER_AGENT_ID: &str = "agent_0000000000000002";
const PHONE_HARNESS: &str = "fed-phone:artifact-reader-fixture";
const FIXED_CREATED_AT: i64 = 1_700_000_000_000;
const PAGE_BYTES: usize = 32 * 1024;

fn phone_route() -> RouteContext {
    RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: PathBuf::from("/tmp/artifact-reader-v1-phone-project"),
        classified_project_id: Some(PHONE_PROJECT_ID.to_string()),
        provisional: false,
        provisional_since: None,
        generation: Some(1),
        active_identity_aware: true,
        harness: PHONE_HARNESS.to_string(),
        session: PHONE_SESSION.to_string(),
        surface: RouteSurface::Management,
        fed_operator: true,
        principal: Some("reserved:callosum".to_string()),
        carrier: None,
        scope: None,
    }
}

fn phone_route_wire(route: &RouteContext) -> Value {
    json!({
        "harness": route.harness,
        "operator": route.fed_operator,
        "principal": route.principal,
        "project_id": route.classified_project_id,
        "session": route.session,
    })
}

fn fixture_store() -> (SharedStore, PathBuf) {
    let scratch = prefrontal_test_support::ScratchDir::new("artifact-reader-v1-vectors");
    let database = scratch.path().join("store.sqlite");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "artifact-reader-v1-vectors",
            database.to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch),
    );
    (store, database)
}

fn register_phone_session(store: &SharedStore, database: &Path) {
    let machine = store.ensure_local_machine_binding().unwrap();
    let created = store
        .create_agent_row(&CreateAgentRow {
            name: "artifact reader phone".to_string(),
            tag: "synthetic phone-route fixture".to_string(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: json!({
                    "server": "local",
                    "session": PHONE_SESSION,
                    "version": 1,
                })
                .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();

    // The serving path resolves a transport session to its live owner. Pin the
    // generated test identity so captured replies remain byte-for-byte stable.
    let connection = Connection::open(database).unwrap();
    // Writes through the agent view report no changed rows, so the lookup
    // below is what proves the identity moved.
    connection
        .execute(
            "UPDATE agent SET agent_id = ?1 WHERE agent_id = ?2",
            params![PHONE_AGENT_ID, created.agent_id],
        )
        .unwrap();
    assert!(matches!(
        store.resolve_live_agent_id_by_session_id(PHONE_SESSION).unwrap(),
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(ref id)
            if id == PHONE_AGENT_ID
    ));
}

fn register_project_agent(
    store: &SharedStore,
    database: &Path,
    session: &str,
    agent_id: &str,
    role: AgentRole,
    project_id: &str,
) {
    let machine = store.ensure_local_machine_binding().unwrap();
    let created = store
        .create_agent_row(&CreateAgentRow {
            name: "Reader fixture".to_string(),
            tag: "project route".to_string(),
            role,
            project_id: Some(project_id.to_string()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: json!({
                    "server": "local",
                    "session": session,
                    "version": 1,
                })
                .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();

    let connection = Connection::open(database).unwrap();
    // Writes through the agent view report no changed rows, so the lookup
    // below is what proves the identity moved.
    connection
        .execute(
            "UPDATE agent SET agent_id = ?1 WHERE agent_id = ?2",
            params![agent_id, created.agent_id],
        )
        .unwrap();
    assert!(matches!(
        store.resolve_live_agent_id_by_session_id(session).unwrap(),
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(ref id)
            if id == agent_id
    ));
}

fn pin_artifact(store: &SharedStore, database: &Path, fixed_id: &str, generated_id: &str) {
    let connection = Connection::open(database).unwrap();
    let changed = connection
        .execute(
            "UPDATE artifact SET artifact_id = ?1, created_at = ?2, \
             sealed_at = CASE WHEN sealed_at IS NULL THEN NULL ELSE ?2 END \
             WHERE artifact_id = ?3",
            params![fixed_id, FIXED_CREATED_AT, generated_id],
        )
        .unwrap();
    assert_eq!(
        changed, 1,
        "generated artifact {generated_id} must be pinned"
    );
    assert_eq!(
        store.artifact(fixed_id).unwrap().unwrap().artifact_id,
        fixed_id
    );
}

fn phone_dispatch(
    route: &RouteContext,
    store: &SharedStore,
    method: &str,
    params: Value,
) -> Vec<u8> {
    let principal = bound_session(Some(route))
        .expect("a paired phone route supplies its authenticated session");
    assert_eq!(principal, PHONE_SESSION);
    let binding = route
        .binding_snapshot()
        .expect("the phone route has a project binding");
    // Original fixtures pin project-bound access; these cases verify that a paired phone
    // authenticated by the daemon can read the user's artifacts from another project.
    let result = crate::management_request::store::call(
        crate::operations::Op::from_name(method).unwrap(),
        params,
        store,
        crate::management_request::store::StoreContext {
            route_project_root: Some(route.route_origin_path.as_path()),
            principal: Some(principal),
            route_binding: (Some(binding)).as_ref(),
            ..Default::default()
        },
    );
    let envelope = match result {
        Ok(value) => json!({ "result": value }),
        Err(error) => json!({
            "error": { "code": error.code, "message": error.message }
        }),
    };
    serde_json::to_vec(&envelope).unwrap()
}

fn authenticated_route_dispatch(
    route: &RouteContext,
    store: &SharedStore,
    method: &str,
    params: Value,
) -> Vec<u8> {
    let principal =
        bound_session(Some(route)).expect("the bound route supplies its authenticated session");
    let binding = route.binding_snapshot();
    let result = crate::management_request::store::call(
        crate::operations::Op::from_name(method).unwrap(),
        params,
        store,
        crate::management_request::store::StoreContext {
            route_project_root: Some(route.route_origin_path.as_path()),
            principal: Some(principal),
            route_binding: (binding).as_ref(),
            operator_app: paired_phone_caller(Some(route)),
            ..Default::default()
        },
    );
    let envelope = match result {
        Ok(value) => json!({ "result": value }),
        Err(error) => json!({
            "error": { "code": error.code, "message": error.message }
        }),
    };
    serde_json::to_vec(&envelope).unwrap()
}

fn create_through_phone(
    route: &RouteContext,
    store: &SharedStore,
    database: &Path,
    fixed_id: &str,
    params: Value,
) {
    let reply = phone_dispatch(route, store, "artifact.create", params);
    let envelope: Value = serde_json::from_slice(&reply).unwrap();
    assert!(
        envelope.get("error").is_none(),
        "artifact fixture creation: {envelope}"
    );
    let generated_id = envelope["result"]["artifact_id"].as_str().unwrap();
    pin_artifact(store, database, fixed_id, generated_id);
}

fn create_foreign_project_artifact(store: &SharedStore, database: &Path) {
    let created = prefrontal_core_module::artifacts_v2::create_artifact(
        json!({
            "kind": "file",
            "title": "foreign-project.txt",
            "mime": "text/plain",
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(b"foreign project bytes"),
        }),
        store.as_ref(),
        &prefrontal_core_module::artifacts_v2::ArtifactCaller {
            agent_id: OTHER_AGENT_ID.to_string(),
            project_id: Some(OTHER_PROJECT_ID.to_string()),
        },
    )
    .unwrap();
    pin_artifact(
        store,
        database,
        "art_0000000000000006",
        created["artifact_id"].as_str().unwrap(),
    );
}

fn request_value(method: &str, params: Value, route: &RouteContext) -> Value {
    json!({
        "method": method,
        "params": params,
        "route": phone_route_wire(route),
    })
}

fn vector_bytes(request: Value, reply: &[u8]) -> Vec<u8> {
    let fixture = json!({
        "request": request,
        "reply": String::from_utf8(reply.to_vec()).unwrap(),
    });
    format!("{}\n", serde_json::to_string_pretty(&fixture).unwrap()).into_bytes()
}

fn run_case(
    route: &RouteContext,
    store: &SharedStore,
    name: &str,
    method: &str,
    params: Value,
) -> (String, Vec<u8>, Vec<u8>) {
    let request = request_value(method, params.clone(), route);
    let reply = phone_dispatch(route, store, method, params);
    (name.to_string(), vector_bytes(request, &reply), reply)
}

fn run_authenticated_case(
    route: &RouteContext,
    store: &SharedStore,
    name: &str,
    method: &str,
    params: Value,
) -> (String, Vec<u8>, Vec<u8>) {
    let request = request_value(method, params.clone(), route);
    let reply = authenticated_route_dispatch(route, store, method, params);
    (name.to_string(), vector_bytes(request, &reply), reply)
}

#[test]
fn artifact_reader_vectors_match_phone_route_dispatch() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/artifact-reader-v1");
    let update = std::env::var_os("UPDATE_ARTIFACT_READER_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }

    let (store, database) = fixture_store();
    register_phone_session(&store, &database);
    let route = phone_route();
    let text = b"A small synthetic phone artifact.\n";
    let png = [
        0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1f,
        0x15, 0xc4, 0x89, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0xf8,
        0xcf, 0xf0, 0xff, 0x3f, 0x00, 0x06, 0xfe, 0x02, 0xfe, 0x0c, 0x75, 0x89, 0xde, 0x00, 0x00,
        0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
    ];
    let decoded_png = image::load_from_memory(&png).unwrap();
    assert_eq!((decoded_png.width(), decoded_png.height()), (1, 1));
    let paged = (0..PAGE_BYTES + 13)
        .map(|index| (index % 251) as u8)
        .collect::<Vec<_>>();

    let operations = crate::served_operations();
    for method in [
        prefrontal_core_module::artifacts_v2::OP_GET,
        prefrontal_core_module::artifacts_v2::OP_READ,
    ] {
        assert!(
            operations.iter().any(|operation| operation.name == method),
            "the core management surface must register {method}"
        );
        assert_eq!(
            bound_session(Some(&route)),
            Some(PHONE_SESSION),
            "a bound phone route authenticates as its own session"
        );
    }

    create_through_phone(
        &route,
        &store,
        &database,
        "art_0000000000000001",
        json!({
            "kind": "file", "title": "file.txt", "mime": "text/plain",
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(b"file metadata fixture\n"),
        }),
    );
    create_through_phone(
        &route,
        &store,
        &database,
        "art_0000000000000002",
        json!({
            "kind": "link", "title": "reference", "mime": "text/uri-list",
            "url": "https://example.test/reference",
        }),
    );
    create_through_phone(
        &route,
        &store,
        &database,
        "art_0000000000000003",
        json!({
            "kind": "file", "title": "note.txt", "mime": "text/plain",
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(text),
        }),
    );
    create_through_phone(
        &route,
        &store,
        &database,
        "art_0000000000000004",
        json!({
            "kind": "file", "title": "pixel.png", "mime": "image/png",
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(png),
        }),
    );
    create_through_phone(
        &route,
        &store,
        &database,
        "art_0000000000000005",
        json!({
            "kind": "file", "title": "paged.bin", "mime": "application/octet-stream",
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(&paged),
        }),
    );
    create_foreign_project_artifact(&store, &database);

    let source = database.parent().unwrap().join("source-note.txt");
    std::fs::write(&source, b"Stored source-path fixture\n").unwrap();
    let source = std::fs::canonicalize(source).unwrap();
    let bytes = std::fs::read(&source).unwrap();
    let caller = prefrontal_core_module::artifacts_v2::caller_from_route(
        &store,
        Some(PHONE_SESSION),
        Some(PHONE_PROJECT_ID),
    )
    .unwrap();
    let from_path = prefrontal_core_module::artifacts_v2::create_from_read_path(
        json!({
            "kind":"file", "title":"source-note.txt", "mime":"text/plain",
            "bytes_b64":base64::engine::general_purpose::STANDARD.encode(bytes)
        }),
        &store,
        &caller,
        &source,
    )
    .unwrap();
    pin_artifact(
        &store,
        &database,
        "art_0000000000000007",
        from_path["artifact_id"].as_str().unwrap(),
    );

    let mut vectors = BTreeMap::<String, Vec<u8>>::new();
    let params = json!({"artifact_id":"art_0000000000000007"});
    let reply = phone_dispatch(
        &route,
        &store,
        prefrontal_core_module::artifacts_v2::OP_GET,
        params.clone(),
    );
    let value: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(
        value["result"]["sourcePath"],
        source.to_str().unwrap(),
        "{value}"
    );
    // Replace the JSON string token, so escaped Windows path separators match too.
    let source_json = serde_json::to_string(source.to_str().unwrap()).unwrap();
    let normalized = String::from_utf8(reply)
        .unwrap()
        .replace(&source_json, r#""/fixture/attached/source-note.txt""#);
    vectors.insert(
        "get-source-file".into(),
        vector_bytes(
            request_value(prefrontal_core_module::artifacts_v2::OP_GET, params, &route),
            normalized.as_bytes(),
        ),
    );
    let (name, bytes, reply) = run_case(
        &route,
        &store,
        "get-file",
        prefrontal_core_module::artifacts_v2::OP_GET,
        json!({ "artifact_id": "art_0000000000000001" }),
    );
    assert!(serde_json::from_slice::<Value>(&reply).unwrap()["result"]
        .get("sourcePath")
        .is_none());
    vectors.insert(name, bytes);
    let (name, bytes, reply) = run_case(
        &route,
        &store,
        "get-link",
        prefrontal_core_module::artifacts_v2::OP_GET,
        json!({ "artifact_id": "art_0000000000000002" }),
    );
    assert!(serde_json::from_slice::<Value>(&reply).unwrap()["result"]
        .get("sourcePath")
        .is_none());
    vectors.insert(name, bytes);
    let (name, bytes, _) = run_case(
        &route,
        &store,
        "read-text",
        prefrontal_core_module::artifacts_v2::OP_READ,
        json!({ "artifact_id": "art_0000000000000003", "offset": 0 }),
    );
    vectors.insert(name, bytes);
    let (name, bytes, _) = run_case(
        &route,
        &store,
        "read-image",
        prefrontal_core_module::artifacts_v2::OP_READ,
        json!({ "artifact_id": "art_0000000000000004", "offset": 0 }),
    );
    vectors.insert(name, bytes);

    let (name, bytes, first_reply) = run_case(
        &route,
        &store,
        "read-paged-1",
        prefrontal_core_module::artifacts_v2::OP_READ,
        json!({ "artifact_id": "art_0000000000000005", "offset": 0 }),
    );
    let first_envelope: Value = serde_json::from_slice(&first_reply).unwrap();
    let next_offset = first_envelope["result"]["next_offset"].as_i64().unwrap();
    assert_eq!(next_offset, PAGE_BYTES as i64);
    vectors.insert(name, bytes);

    let (name, bytes, second_reply) = run_case(
        &route,
        &store,
        "read-paged-2",
        prefrontal_core_module::artifacts_v2::OP_READ,
        json!({ "artifact_id": "art_0000000000000005", "offset": next_offset }),
    );
    let second_envelope: Value = serde_json::from_slice(&second_reply).unwrap();
    assert_eq!(second_envelope["result"]["offset"], next_offset);
    assert_eq!(second_envelope["result"]["next_offset"], paged.len() as i64);
    vectors.insert(name, bytes);

    let (name, bytes, link_reply) = run_case(
        &route,
        &store,
        "refusal-not-byte-backed",
        prefrontal_core_module::artifacts_v2::OP_READ,
        json!({ "artifact_id": "art_0000000000000002", "offset": 0 }),
    );
    assert!(String::from_utf8_lossy(&link_reply).contains("artifact_not_byte_backed"));
    vectors.insert(name, bytes);

    let (name, bytes, foreign_reply) = run_case(
        &route,
        &store,
        "refusal-other-project",
        prefrontal_core_module::artifacts_v2::OP_GET,
        json!({ "artifact_id": "art_0000000000000006" }),
    );
    assert!(String::from_utf8_lossy(&foreign_reply).contains("artifact_foreign_project"));
    vectors.insert(name, bytes);

    let (name, bytes, unknown_reply) = run_case(
        &route,
        &store,
        "refusal-unknown-id",
        prefrontal_core_module::artifacts_v2::OP_GET,
        json!({ "artifact_id": "art_00000000000000ff" }),
    );
    assert!(String::from_utf8_lossy(&unknown_reply).contains("artifact_unknown"));
    vectors.insert(name, bytes);

    let (name, bytes, range_reply) = run_case(
        &route,
        &store,
        "refusal-range-invalid",
        prefrontal_core_module::artifacts_v2::OP_READ,
        json!({
            "artifact_id": "art_0000000000000003",
            "offset": text.len() as i64 + 1,
        }),
    );
    assert!(String::from_utf8_lossy(&range_reply).contains("artifact_range_invalid"));
    vectors.insert(name, bytes);

    let (name, bytes, over_cap_reply) = run_case(
        &route,
        &store,
        "read-clamped-1mib",
        prefrontal_core_module::artifacts_v2::OP_READ,
        json!({
            "artifact_id": "art_0000000000000005",
            "offset": 0,
            "max_bytes": 1024 * 1024,
        }),
    );
    let over_cap_envelope: Value = serde_json::from_slice(&over_cap_reply).unwrap();
    let over_cap_bytes = base64::engine::general_purpose::STANDARD
        .decode(over_cap_envelope["result"]["content_b64"].as_str().unwrap())
        .unwrap();
    assert_eq!(over_cap_bytes.len(), PAGE_BYTES);
    assert_eq!(
        over_cap_envelope["result"]["next_offset"],
        PAGE_BYTES as i64
    );
    vectors.insert(name, bytes);

    let mut sums = String::new();
    for (name, bytes) in vectors {
        let path = root.join(format!("{name}.json"));
        if update {
            std::fs::write(&path, &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "artifact reader vector {name} drifted"
        );
        sums.push_str(&format!("{:x}  {name}.json\n", Sha256::digest(&bytes)));
    }

    let sums_path = root.join("SHA256SUMS");
    if update {
        std::fs::write(&sums_path, &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(sums_path).unwrap(),
        sums,
        "artifact reader SHA256SUMS drifted"
    );
}

#[test]
fn artifact_reader_v1_1_vectors_match_unbound_operator_and_agent_routes() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/artifact-reader-v1.1");
    let update = std::env::var_os("UPDATE_ARTIFACT_READER_V1_1_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }

    const AGENT_PROJECT_ID: &str = "chat-agent-project";
    const HEAD_PROJECT_ID: &str = "head-route-project";
    const SIM_PROJECT_ID: &str = "sim-route-project";
    const OWNER_AGENT_ID: &str = "agent_0000000000000011";
    const HEAD_SESSION: &str = "ses_artifact_reader_head";
    const HEAD_AGENT_ID: &str = "agent_0000000000000012";
    const SIM_SESSION: &str = "ses_artifact_reader_sim";
    const SIM_AGENT_ID: &str = "agent_0000000000000013";
    const UNREGISTERED_SIM_SESSION: &str = "ses_artifact_reader_sim_unregistered";

    let (store, database) = fixture_store();
    register_project_agent(
        &store,
        &database,
        "ses_artifact_reader_owner",
        OWNER_AGENT_ID,
        AgentRole::Head,
        AGENT_PROJECT_ID,
    );
    register_project_agent(
        &store,
        &database,
        HEAD_SESSION,
        HEAD_AGENT_ID,
        AgentRole::Head,
        HEAD_PROJECT_ID,
    );
    register_project_agent(
        &store,
        &database,
        SIM_SESSION,
        SIM_AGENT_ID,
        AgentRole::Head,
        SIM_PROJECT_ID,
    );

    let phone = RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: PathBuf::from("/tmp/artifact-reader-v1.1-phone-app"),
        classified_project_id: None,
        provisional: false,
        provisional_since: None,
        generation: Some(1),
        active_identity_aware: true,
        harness: PHONE_HARNESS.to_string(),
        session: PHONE_SESSION.to_string(),
        surface: RouteSurface::Management,
        fed_operator: true,
        principal: Some("reserved:callosum".to_string()),
        carrier: None,
        scope: None,
    };
    let head = RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: PathBuf::from("/tmp/artifact-reader-v1.1-head"),
        classified_project_id: None,
        provisional: false,
        provisional_since: None,
        generation: Some(1),
        active_identity_aware: true,
        harness: "opencode".to_string(),
        session: HEAD_SESSION.to_string(),
        surface: RouteSurface::Management,
        fed_operator: false,
        principal: None,
        carrier: Some(subc_protocol::Principal::Reserved {
            module_id: "thalamus-harness".into(),
        }),
        scope: None,
    };
    let simulator = RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: PathBuf::from("/tmp/artifact-reader-v1.1-sim"),
        classified_project_id: None,
        provisional: false,
        provisional_since: None,
        generation: Some(1),
        active_identity_aware: true,
        harness: "fed-sim:artifact-reader-fixture".to_string(),
        session: SIM_SESSION.to_string(),
        surface: RouteSurface::Management,
        fed_operator: true,
        principal: Some("reserved:callosum".to_string()),
        carrier: None,
        scope: None,
    };
    let unregistered_simulator = RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: PathBuf::from("/tmp/artifact-reader-v1.1-sim-unregistered"),
        classified_project_id: None,
        provisional: false,
        provisional_since: None,
        generation: Some(1),
        active_identity_aware: true,
        harness: "fed-sim:unregistered-fixture".to_string(),
        session: UNREGISTERED_SIM_SESSION.to_string(),
        surface: RouteSurface::Management,
        fed_operator: false,
        principal: None,
        carrier: Some(subc_protocol::Principal::Reserved {
            module_id: "callosum".into(),
        }),
        scope: None,
    };
    assert!(phone.classified_project_id.is_none());
    assert!(head.classified_project_id.is_none());
    assert!(simulator.classified_project_id.is_none());
    assert!(unregistered_simulator.classified_project_id.is_none());

    let owner = prefrontal_core_module::artifacts_v2::ArtifactCaller {
        agent_id: OWNER_AGENT_ID.to_string(),
        project_id: Some(AGENT_PROJECT_ID.to_string()),
    };
    let created = prefrontal_core_module::artifacts_v2::create_artifact(
        json!({
            "kind": "file",
            "title": "agent-project-report.txt",
            "mime": "text/plain",
            "bytes_b64": base64::engine::general_purpose::STANDARD
                .encode(b"report from the chat agent project\n"),
        }),
        store.as_ref(),
        &owner,
    )
    .unwrap();
    pin_artifact(
        &store,
        &database,
        "art_0000000000000011",
        created["artifact_id"].as_str().unwrap(),
    );

    let mut vectors = BTreeMap::<String, Vec<u8>>::new();
    for (method, suffix) in [
        (prefrontal_core_module::artifacts_v2::OP_GET, "get"),
        (prefrontal_core_module::artifacts_v2::OP_READ, "read"),
    ] {
        let mut params = json!({
            "artifact_id": "art_0000000000000011",
            "harness": "ck-app",
            "session": "ckios-00000000-0000-0000-0000-000000000001",
            "sessionId": "ckios-00000000-0000-0000-0000-000000000001",
            "callerDirectory": "/tmp/artifact-reader-v1.1-phone-app",
        });
        if method == prefrontal_core_module::artifacts_v2::OP_READ {
            params["offset"] = json!(0);
        }

        let (name, bytes, phone_reply) = run_authenticated_case(
            &phone,
            &store,
            &format!("{suffix}-agent-project-phone"),
            method,
            params.clone(),
        );
        let phone_envelope: Value = serde_json::from_slice(&phone_reply).unwrap();
        assert!(phone_envelope.get("error").is_none(), "{phone_envelope}");
        if method == prefrontal_core_module::artifacts_v2::OP_GET {
            assert_eq!(phone_envelope["result"]["owner_agent_id"], OWNER_AGENT_ID);
        } else {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(phone_envelope["result"]["content_b64"].as_str().unwrap())
                .unwrap();
            assert_eq!(bytes, b"report from the chat agent project\n");
        }
        vectors.insert(name, bytes);

        for (route, suffix, name) in [
            (
                &head,
                "head",
                format!("{suffix}-agent-project-head-unbound"),
            ),
            (
                &simulator,
                "sim",
                format!("{suffix}-agent-project-sim-unbound"),
            ),
        ] {
            let (case_name, bytes, reply) =
                run_authenticated_case(route, &store, &name, method, params.clone());
            let envelope: Value = serde_json::from_slice(&reply).unwrap();
            assert_eq!(
                envelope["error"]["code"], "artifact_foreign_project",
                "{suffix} route should remain project-scoped: {envelope}"
            );
            vectors.insert(case_name, bytes);
        }
    }

    let unregistered_sim_params = json!({
        "artifact_id": "art_0000000000000011",
        "harness": "ck-app",
        "session": "ckios-00000000-0000-0000-0000-000000000001",
        "sessionId": "ckios-00000000-0000-0000-0000-000000000001",
        "callerDirectory": "/tmp/artifact-reader-v1.1-phone-app",
    });
    let (name, bytes, reply) = run_authenticated_case(
        &unregistered_simulator,
        &store,
        "get-agent-project-sim-unregistered",
        prefrontal_core_module::artifacts_v2::OP_GET,
        unregistered_sim_params,
    );
    let envelope: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(envelope["error"]["code"], "artifact_identity_required");
    vectors.insert(name, bytes);

    let mut sums = String::new();
    for (name, bytes) in vectors {
        let path = root.join(format!("{name}.json"));
        if update {
            std::fs::write(&path, &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "artifact reader v1.1 vector {name} drifted"
        );
        sums.push_str(&format!("{:x}  {name}.json\n", Sha256::digest(&bytes)));
    }

    let sums_path = root.join("SHA256SUMS");
    if update {
        std::fs::write(&sums_path, &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(sums_path).unwrap(),
        sums,
        "artifact reader v1.1 SHA256SUMS drifted"
    );
}

/// A worker route whose daemon scope stamp names one project while the route's
/// own fields name another is authorized by the stamp: it reads the stamped
/// project's artifact and is refused the route-field project's. A head route
/// whose scope stamp names no folder or project (an OpenCode head, whose host
/// reports no folder) still resolves through the route's fields.
#[test]
fn artifact_reads_are_authorized_by_the_scope_stamp_project_over_the_route_fields() {
    const STAMP_PROJECT_ID: &str = "pj-stamped-checkout";
    const ROUTE_PROJECT_ID: &str = "pj-route-field";
    const WORKER_SESSION: &str = "ses_stamped_worker";
    const WORKER_AGENT_ID: &str = "agent_0000000000000021";
    const HEAD_SESSION: &str = "ses_unstamped_head";
    const HEAD_AGENT_ID: &str = "agent_0000000000000022";
    const OWNER_AGENT_ID: &str = "agent_0000000000000023";
    const STAMP_FOLDER: &str =
        prefrontal_test_support::test_absolute_path!("/tmp/stamped-checkout");
    const ROUTE_FOLDER: &str =
        prefrontal_test_support::test_absolute_path!("/tmp/route-field-folder");

    let (store, database) = fixture_store();
    register_project_agent(
        &store,
        &database,
        WORKER_SESSION,
        WORKER_AGENT_ID,
        AgentRole::Head,
        STAMP_PROJECT_ID,
    );
    register_project_agent(
        &store,
        &database,
        HEAD_SESSION,
        HEAD_AGENT_ID,
        AgentRole::Head,
        ROUTE_PROJECT_ID,
    );
    register_project_agent(
        &store,
        &database,
        "ses_artifact_owner",
        OWNER_AGENT_ID,
        AgentRole::Head,
        "pj-artifact-owner",
    );
    let create = |project_id: &str, title: &str| {
        prefrontal_core_module::artifacts_v2::create_artifact(
            json!({
                "kind": "file",
                "title": title,
                "mime": "text/plain",
                "bytes_b64": base64::engine::general_purpose::STANDARD.encode(title.as_bytes()),
            }),
            store.as_ref(),
            &prefrontal_core_module::artifacts_v2::ArtifactCaller {
                agent_id: OWNER_AGENT_ID.to_string(),
                project_id: Some(project_id.to_string()),
            },
        )
        .unwrap()["artifact_id"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let stamped_artifact = create(STAMP_PROJECT_ID, "stamped-project.txt");
    let route_field_artifact = create(ROUTE_PROJECT_ID, "route-field-project.txt");

    let route = |session: &str, scope: Option<subc_protocol::scope::ScopeStamp>| RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: PathBuf::from(ROUTE_FOLDER),
        classified_project_id: Some(ROUTE_PROJECT_ID.to_string()),
        provisional: false,
        provisional_since: None,
        generation: Some(1),
        active_identity_aware: true,
        harness: "broca".to_string(),
        session: session.to_string(),
        surface: RouteSurface::Management,
        fed_operator: false,
        principal: None,
        carrier: None,
        scope,
    };
    let mut stamp = subc_protocol::scope::ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        "0123456789abcdef0123456789abcdef",
        1,
        subc_protocol::scope::ScopeKind::Worker,
    );
    stamp.workdir = Some(STAMP_FOLDER.into());
    stamp.project_id = Some(STAMP_PROJECT_ID.into());
    let worker = route(WORKER_SESSION, Some(stamp));

    // An OpenCode head's scope is stamped without a folder or project.
    let mut head = route(
        HEAD_SESSION,
        Some(subc_protocol::scope::ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            "fedcba9876543210fedcba9876543210",
            1,
            subc_protocol::scope::ScopeKind::Head,
        )),
    );
    head.harness = "opencode".into();
    let caller = head.caller_project_from_stamp_or_unstamped_route();
    assert_eq!(caller.folder, Some(Path::new(ROUTE_FOLDER)));
    assert_eq!(caller.project_id, Some(ROUTE_PROJECT_ID));

    let read = |route: &RouteContext, artifact_id: &str| -> Value {
        let reply = authenticated_route_dispatch(
            route,
            &store,
            prefrontal_core_module::artifacts_v2::OP_GET,
            json!({"artifact_id": artifact_id}),
        );
        serde_json::from_slice(&reply).unwrap()
    };
    let granted = read(&worker, &stamped_artifact);
    assert!(granted.get("error").is_none(), "{granted}");
    let refused = read(&worker, &route_field_artifact);
    assert_eq!(
        refused["error"]["code"], "artifact_foreign_project",
        "{refused}"
    );

    let caller = worker.caller_project_from_stamp_or_unstamped_route();
    assert_eq!(caller.folder, Some(Path::new(STAMP_FOLDER)));
    assert_eq!(caller.project_id, Some(STAMP_PROJECT_ID));

    let granted = read(&head, &route_field_artifact);
    assert!(granted.get("error").is_none(), "{granted}");
    let refused = read(&head, &stamped_artifact);
    assert_eq!(
        refused["error"]["code"], "artifact_foreign_project",
        "{refused}"
    );
}
