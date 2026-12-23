use super::*;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use subc_protocol::scope::ScopeStamp;

const OWN: &str = "art_0000000000000030";
const FOREIGN: &str = "art_0000000000000031";
const AUDIO: &[u8] = b"RIFF\x24\0\0\0WAVE";

async fn bind_provider(
    module: &mut ModuleHarness,
    channel: u16,
    stamp: Option<ScopeStamp>,
) -> RouteHandle {
    let request = RouteBindRequest::new(
        RouteHandle::detached(channel, 1),
        RouteTarget::ManagementSurface {
            module_id: PREFRONTAL_MODULE_ID.into(),
        },
        BindIdentity::new("colliculus", "transcription-job"),
    )
    .with_principal(Principal::Reserved {
        module_id: "colliculus".into(),
    });
    module
        .bind_route(match stamp {
            Some(stamp) => request.with_scope(stamp.with_owner_authorized(false)),
            None => request,
        })
        .await
}

fn artifact_params(inline: bool) -> Value {
    let mut params = json!({"kind": "file", "title": "sample.wav", "mime": "audio/wav"});
    if inline {
        params["bytes_b64"] = json!(base64::engine::general_purpose::STANDARD.encode(AUDIO));
    }
    params
}

fn seed_sealed(store: &SharedStore, caller: &ArtifactCaller, id: &str) {
    let created = artifacts_v2::dispatch(
        artifacts_v2::OP_CREATE,
        artifact_params(true),
        store,
        caller,
    )
    .unwrap();
    assert_eq!(
        store
            .with_board_write_for_test(|conn| conn.execute(
                "UPDATE artifact SET artifact_id = ?1 WHERE artifact_id = ?2",
                [id, created["artifact_id"].as_str().unwrap()],
            ))
            .unwrap(),
        1
    );
}

fn project_agent(store: &SharedStore, role: AgentRole, project: &str) -> ArtifactCaller {
    let agent = store
        .create_agent_row(&CreateAgentRow {
            name: "Another agent".into(),
            tag: "other-agent".into(),
            role,
            project_id: Some(project.into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: store.ensure_local_machine_binding().unwrap().machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: json!({"version":1,"server":"srv","session":"ses_other"}).to_string(),
                epoch: 1,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    ArtifactCaller {
        agent_id: agent.agent_id,
        project_id: agent.project_id,
    }
}

#[tokio::test]
async fn scoped_provider_read_vectors() {
    let (handler, head) = crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let stamp = head.scope.unwrap();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_sealed(
        store,
        &ArtifactCaller {
            agent_id: stamp.attributes.agent_id.clone().unwrap(),
            project_id: Some("pj-caller".into()),
        },
        OWN,
    );
    seed_sealed(
        store,
        &project_agent(store, AgentRole::Head, "pj-other"),
        FOREIGN,
    );

    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = bind_provider(&mut module, 1121, Some(stamp.clone())).await;
    let reopened = bind_provider(&mut module, 1122, Some(stamp.clone())).await;
    let stat_request = json!({"method": "artifact.stat", "params": {"artifactId": OWN}});
    let stat_reply = call(&mut module, route, stat_request.clone()).await;
    assert_eq!(
        stat(&stat_reply),
        json!({"artifactId": OWN, "size": AUDIO.len(), "sealed": true,
            "mime": "audio/wav", "title": "sample.wav",
            "sha256": format!("{:x}", Sha256::digest(AUDIO))}),
    );

    let range_request = json!({"method": "artifact.read_range",
        "params": {"artifactId": OWN, "offset": 4, "length": 8}});
    let range_reply = call(&mut module, reopened, range_request.clone()).await;
    bytes(&range_reply, b"\x24\0\0\0WAVE");

    let foreign_request = json!({"method": "artifact.stat", "params": {"artifactId": FOREIGN}});
    let foreign_reply = call(&mut module, route, foreign_request.clone()).await;
    error(&foreign_reply, "artifact_foreign_project");
    error(
        &call(
            &mut module,
            reopened,
            json!({"method": "artifact.read_range",
            "params": {"artifactId": FOREIGN, "offset": 4, "length": 8}}),
        )
        .await,
        "artifact_foreign_project",
    );

    assert_eq!(
        store
            .with_board_write_for_test(|conn| conn.execute(
                "UPDATE session_scope SET scope_epoch = scope_epoch + 1 WHERE scope_ref = ?1",
                [&stamp.scope_ref],
            ))
            .unwrap(),
        1,
    );
    let stale_reply = call(&mut module, route, stat_request.clone()).await;
    error(&stale_reply, "artifact_head_scope_required");
    module.shutdown().await;

    let update = std::env::var_os("UPDATE_ARTIFACT_PROVIDER_READ_VECTORS");
    let root = update
        .as_ref()
        .filter(|value| *value != "1")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/artifact-provider-reads-v1")
        });
    for (name, request, reply) in [
        ("stat", stat_request.clone(), stat_reply),
        ("read-range", range_request, range_reply),
        ("refused-foreign-project", foreign_request, foreign_reply),
        ("refused-stale-scope", stat_request, stale_reply),
    ] {
        record_range_vector(&root, update.is_some(), name, request, &reply);
    }
}

#[tokio::test]
async fn scoped_provider_can_read_growing_project_files_but_not_ask_attachments() {
    let (handler, head) = crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let stamp = head.scope.unwrap();
    let state = handler.state().unwrap();
    let store = &state.store;
    let peer = project_agent(store, AgentRole::Hiree, "pj-caller");
    let created = artifacts_v2::dispatch(
        artifacts_v2::OP_CREATE,
        artifact_params(false),
        store,
        &peer,
    )
    .unwrap();
    let id = created["artifact_id"].as_str().unwrap();
    artifacts_v2::dispatch(
        artifacts_v2::OP_APPEND,
        json!({"artifact_id": id, "offset": 0,
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(AUDIO)}),
        store,
        &peer,
    )
    .unwrap();

    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = bind_provider(&mut module, 1123, Some(stamp.clone())).await;
    let unscoped = bind_provider(&mut module, 1124, None).await;
    let stat_request = json!({"method": "artifact.stat", "params": {"artifactId": id}});
    assert_eq!(
        stat(&call(&mut module, route, stat_request.clone()).await),
        json!({"artifactId": id, "size": AUDIO.len(), "sealed": false,
            "mime": "audio/wav", "title": "sample.wav"}),
    );
    bytes(
        &call(
            &mut module,
            route,
            json!({"method": "artifact.read_range",
            "params": {"artifactId": id, "offset": 0, "length": 32}}),
        )
        .await,
        AUDIO,
    );
    // The address form is refused before looking up an ask or its attachments.
    for (method, mut params) in [
        (
            "artifact.stat",
            json!({"requestID": "ask_example", "index": 0}),
        ),
        (
            "artifact.read_range",
            json!({"requestID": "ask_example", "artifactId": id}),
        ),
    ] {
        if method == "artifact.read_range" {
            params["offset"] = json!(0);
            params["length"] = json!(1);
        }
        error(
            &call(
                &mut module,
                route,
                json!({"method": method, "params": params}),
            )
            .await,
            "artifact_identity_required",
        );
    }
    error(
        &call(&mut module, unscoped, stat_request.clone()).await,
        "artifact_identity_required",
    );

    // Keep the scope row live to exercise the agent check even if the daemon
    // has not yet closed the route after the Alfonso retires.
    assert_eq!(
        store
            .with_board_write_for_test(|conn| conn.execute(
                "UPDATE agent_identity_replica_agent SET terminal_reason='deleted', terminal_at_ms=10, updated_at_ms=10
                 WHERE agent_id=?1",
                [stamp.attributes.agent_id.as_deref().unwrap()],
            ))
            .unwrap(),
        1,
    );
    error(
        &call(&mut module, route, stat_request).await,
        "artifact_scope_agent_not_head",
    );
    module.shutdown().await;
}
