use super::*;
use common::host_rig::{
    hello_supervised_stand_in, run_tool_role_manifest, spawn_run_tool_role_provider,
    start_daemon_with_only_stand_ins,
};
use prefrontal_base::scope_owner::{
    AcceptedApply, AcceptedSync, RunScopeChange, ScopeOwner, ScopeSyncPort, SyncOutcome,
};
use prefrontal_core_store::agent_move::MoveScopeRestore;
use prefrontal_core_store::run_scope::{NewOwnedRunScope, RunScopeOwner};
use prefrontal_core_store::{dev_descriptor, open_cut_migrated_for_tests, ScratchDir};
use std::sync::Arc;
use subc_client_rs::ScopeCallError;
use subc_protocol::scope::ScopeRecord;
use subc_protocol::session::{ModuleControlRequestFromModule, ModuleControlResponseToModule};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::net::TcpStream;
use tokio::sync::Mutex;

const CUT: &str = "11111111111111111111111111111111";
const AGENT: &str = "head";
const BASAL_TOOLS: &[(&str, &[&str])] = &[("codemode", &["basal:codemode/v1"])];
const AFT_TOOLS: &[(&str, &[&str])] = &[("read", &["aft:read/v1"])];

// The supervised stand-in adopts its daemon-issued nonce over a raw HELLO;
// send the scope owner's control calls over that same authenticated connection.
struct DaemonPort(Mutex<TcpStream>);

impl DaemonPort {
    async fn call(
        &self,
        generation: u64,
        request: ModuleControlRequestFromModule,
    ) -> Result<ModuleControlResponseToModule, ScopeCallError> {
        let mut wire = self.0.lock().await;
        let frame = common::control_rpc(
            &mut wire,
            generation,
            serde_json::to_value(request).unwrap(),
        )
        .await;
        if frame.header.ty != FrameType::Response {
            return Err(ScopeCallError::Protocol(
                String::from_utf8_lossy(&frame.body).into_owned(),
            ));
        }
        serde_json::from_slice(&frame.body)
            .map_err(|error| ScopeCallError::Protocol(error.to_string()))
    }
}

#[async_trait]
impl ScopeSyncPort for DaemonPort {
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        let ModuleControlResponseToModule::ScopeSync {
            generation,
            results,
            ended,
            ..
        } = self
            .call(
                generation,
                ModuleControlRequestFromModule::ScopeSync { generation, scopes },
            )
            .await?
        else {
            return Err(ScopeCallError::Protocol("expected scope.sync reply".into()));
        };
        Ok(AcceptedSync {
            generation,
            results,
            ended,
        })
    }

    async fn scope_apply(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        let (upsert, end) = match change {
            RunScopeChange::Open(record) => (vec![record], vec![]),
            RunScopeChange::End(record) => (vec![], vec![record]),
        };
        let ModuleControlResponseToModule::ScopeApply {
            generation,
            results,
            end_results,
            ended,
        } = self
            .call(
                generation,
                ModuleControlRequestFromModule::ScopeApply {
                    generation,
                    upsert,
                    end,
                },
            )
            .await?
        else {
            return Err(ScopeCallError::Protocol(
                "expected scope.apply reply".into(),
            ));
        };
        Ok(AcceptedApply {
            generation,
            results,
            end_results,
            ended,
        })
    }
}

async fn sync(owner: &ScopeOwner<DaemonPort>, now: i64) {
    let outcome = owner.sync_once(now).await;
    assert!(
        matches!(&outcome, SyncOutcome::Sent { refused, .. } if refused.is_empty()),
        "{outcome:?}"
    );
}

async fn assert_scope_close(wire: &mut TcpStream, channel: u64) {
    loop {
        let frame = common::read_frame_timeout(wire, "scope route.close").await;
        if frame.header.ty != FrameType::Push || frame.header.channel != 0 {
            continue;
        }
        let push: Value = serde_json::from_slice(&frame.body).unwrap();
        if push["op"] == "route.closed"
            && push["channels"]
                .as_array()
                .is_some_and(|channels| channels.contains(&json!(channel)))
        {
            assert!(
                matches!(
                    push["reason"].as_str(),
                    Some("scope_ended" | "scope_parent_ended")
                ),
                "{push}"
            );
            return;
        }
    }
}

fn assert_bind_refused(reply: Frame) {
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.header.ty, FrameType::Error, "{body}");
    assert!(
        matches!(
            body["code"].as_str(),
            Some(
                "scope_ended"
                    | "scope_epoch_ended"
                    | "scope_not_live"
                    | "scope_changed"
                    | "scope_parent_ended"
            )
        ),
        "{body}"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn agent_move_export_ends_head_and_program_routes_and_abort_reopens_only_the_new_epoch() {
    let owner_manifest = ModuleManifest::builder(common::MODULE_ID, "0.0.0")
        .trust_tier(Some(TrustTier::FirstParty))
        .protocol_ver(PROTOCOL_VERSION)
        .build();
    let (daemon, identities) = start_daemon_with_only_stand_ins(
        "scope-owner-agent-move",
        &[
            owner_manifest.clone(),
            run_tool_role_manifest("basal", BASAL_TOOLS),
        ],
    )
    .await;
    let connection = &daemon.connection_file;
    let nonce = &identities["basal"].nonce;
    let (basal, _) =
        spawn_run_tool_role_provider(connection, "basal", BASAL_TOOLS, Some(nonce)).await;
    let (aft, _) = spawn_run_tool_role_provider(connection, "aft", AFT_TOOLS, None).await;
    let _providers = (basal, aft);
    let wire = hello_supervised_stand_in(
        connection,
        owner_manifest,
        &identities[common::MODULE_ID].nonce,
    )
    .await;

    // The test owns the only writer on this store. The daemon supervises a
    // wire stand-in, not another core process trying to open the store.
    let scratch = ScratchDir::new("agent-move-scope-store");
    let store = Arc::new(
        open_cut_migrated_for_tests(&dev_descriptor(
            common::MODULE_ID,
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    store.with_board_write_for_test(|db| {
        db.execute_batch("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('local-machine','local','local');
            INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
            VALUES('head','Head',1,1,'head','[]','head','project-head',1,1,1,'{}');")?;
        db.execute("INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,updated_at_ms)
            VALUES(?1,'local-machine','opencode',?2,1,'live',1)", params![AGENT, json!({"version":1,"server":"fixture","session":HEAD_SESSION}).to_string()])?;
        Ok(())
    }).unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    store.register_head_session_scope(AGENT, now).unwrap();
    let head = store.session_scope_for_agent(AGENT).unwrap().unwrap();
    let (scope_ref, old_epoch) = (head.scope_ref, head.scope_epoch);
    let run = store
        .insert_owned_run_scope(&NewOwnedRunScope {
            run_id: "move-program".into(),
            outer_call_key: None,
            owner: RunScopeOwner::Head(AGENT.into()),
            invoking_ref: scope_ref.clone(),
            invoking_epoch: old_epoch,
            expires_at_ms: now + 90_000,
            catalog_json: json!([{"module":"aft"}]).to_string(),
        })
        .unwrap()
        .row;
    assert!(store.start_run_scope(&run.run_id).unwrap());
    let owner = ScopeOwner::new(
        Arc::clone(&store),
        DaemonPort(Mutex::new(wire)),
        common::MODULE_ID,
    )
    .with_scope_apply_supported(true);
    sync(&owner, now).await;
    let reader = connect_reader(connection).await;
    describe_until(&reader, &run.scope_ref, "linked program scope", |reply| {
        reply.status == ScopeStatus::Live
            && reply
                .scope
                .as_ref()
                .is_some_and(|stamp| stamp.parent_state == Some(ParentState::Linked))
    })
    .await;
    let mut head_wire = common::connect_consumer(connection).await;
    let mut program_wire = common::connect_consumer(connection).await;
    let program_bind = json!({
        "op":"route.open", "target":RouteTarget::ToolProvider{module_id:"aft".into()},
        "identity":BindIdentity::new("opencode", HEAD_SESSION),
        "consumer_identity":{"module_id":"basal", "launch_nonce":nonce},
        "scope":{"owner":core_owner(), "ref":run.scope_ref, "scope_epoch":run.scope_epoch}
    });
    let opened = common::control_rpc(&mut program_wire, 71_002, program_bind.clone()).await;
    let body: Value = serde_json::from_slice(&opened.body).unwrap();
    assert_eq!(opened.header.ty, FrameType::Response, "{body}");
    let program_channel = body["route_channel"].as_u64().unwrap();
    // Basal can also call AFT under the head's own scope.
    let mut head_bind = program_bind.clone();
    head_bind["scope"] = json!({"owner":core_owner(), "ref":scope_ref, "scope_epoch":old_epoch});
    let opened = common::control_rpc(&mut head_wire, 71_001, head_bind.clone()).await;
    let body: Value = serde_json::from_slice(&opened.body).unwrap();
    assert_eq!(opened.header.ty, FrameType::Response, "{body}");
    let head_channel = body["route_channel"].as_u64().unwrap();

    // The test stands in for the move driver and its Engram upload only up to
    // the prepared checkpoint. The store commits export and core syncs it.
    store.with_board_write_for_test(|db| {
        db.execute(
            "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms) VALUES(?1,?2,'[]','prepared',?3)",
            params![CUT, AGENT, now],
        )?;
        db.execute(
            "INSERT INTO agent_move_freeze VALUES(?1,?2,0,1)",
            params![AGENT, CUT],
        )?;
        Ok(())
    }).unwrap();
    assert!(store
        .finish_move_export(CUT, &json!({}), &json!({}), common::MODULE_ID, now)
        .unwrap());

    sync(&owner, now).await;
    assert_scope_close(&mut head_wire, head_channel).await;
    assert_scope_close(&mut program_wire, program_channel).await;
    assert_bind_refused(common::control_rpc(&mut head_wire, 71_003, head_bind.clone()).await);
    let retired = store.unconfirmed_move_scope_removal(CUT).unwrap().unwrap();
    assert_eq!(retired.scope_epoch, old_epoch);
    store.confirm_move_scope_removal(CUT, &retired).unwrap();
    let MoveScopeRestore::Staged(restored) = store
        .stage_move_scope_restore(AGENT, CUT, now, false)
        .unwrap()
    else {
        panic!("expected a replacement epoch");
    };
    assert_eq!(restored.scope_ref, scope_ref);
    assert!(restored.scope_epoch > old_epoch);
    sync(&owner, now).await;
    describe_until(&reader, &scope_ref, "replacement head scope", |reply| {
        reply.status == ScopeStatus::Live && reply.scope_epoch == Some(restored.scope_epoch)
    })
    .await;
    assert!(store
        .abort_agent_move(
            AGENT,
            CUT,
            &json!([]),
            &json!({}),
            &json!({}),
            now,
            Some(&restored)
        )
        .unwrap());
    assert_bind_refused(common::control_rpc(&mut program_wire, 71_004, program_bind).await);
    assert_bind_refused(common::control_rpc(&mut head_wire, 71_005, head_bind.clone()).await);
    head_bind["scope"]["scope_epoch"] = json!(restored.scope_epoch);
    let response = common::control_rpc(&mut head_wire, 71_006, head_bind).await;
    assert_eq!(
        response.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
}
