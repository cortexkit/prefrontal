use super::*;
use crate::flow_approvals::fixture::{ready_cache, revoked_event};
use crate::projects_consumer::DisabledProjectsConsumer;
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};

pub(super) fn run_stamp(flow: &str, install: Option<&str>, agent: Option<&str>) -> ScopeStamp {
    ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: "basal".into(),
        },
        "0123456789abcdef0123456789abcdef",
        1,
        ScopeKind::Head,
    )
    .with_attributes(
        ScopeAttributes::new()
            .with_flow_id(Some(flow.into()))
            .with_flow_version(Some(1))
            .with_flow_install_id(install.map(str::to_owned))
            .with_flow_code_hash(Some("0".repeat(64)))
            .with_agent_id(agent.map(str::to_owned)),
    )
    .with_owner_authorized(true)
}

#[tokio::test]
async fn flow_sink_cutover_requires_basal_and_refuses_missing_or_revoked_install_ids() {
    let (_dir, store, _conn, holder) = fixture(false);
    let (store, holder) = (Arc::new(store), Arc::new(holder));
    let (revocations, _delivery) = ready_cache().await;
    let dispatch = |principal, request, revoked, scope| {
        dispatch_live_with_revocations(
            &store,
            &holder,
            &DisabledProjectsConsumer,
            principal,
            DIGEST_OP,
            request,
            20,
            revoked,
            scope,
        )
    };
    let mut request = digest();
    request["flow_id"] = json!("daily");
    request["code_hash"] = json!("0".repeat(64));
    request["agent_id"] = json!("ag_test");
    let missing_id = run_stamp("daily", None, Some("ag_test"));
    let stamp = run_stamp("daily", Some("daily-install"), Some("ag_test"));
    assert_eq!(
        dispatch(
            Some("reserved:basal"),
            request.clone(),
            Some(revocations.clone()),
            Some(&missing_id),
        )
        .await
        .unwrap_err()
        .code,
        "sink_install_id_required"
    );
    request["flow_install_id"] = json!("daily-install");
    assert_eq!(
        dispatch(
            Some("reserved:not-basal"),
            request.clone(),
            Some(revocations.clone()),
            Some(&stamp),
        )
        .await
        .unwrap_err()
        .code,
        "sink_principal_refused"
    );
    assert_eq!(
        dispatch(Some("reserved:basal"), request.clone(), None, None)
            .await
            .unwrap_err()
            .code,
        "sink_flow_stamp_required"
    );
    let stored = dispatch(
        Some("reserved:basal"),
        request.clone(),
        Some(revocations.clone()),
        Some(&stamp),
    )
    .await
    .unwrap();
    assert_eq!(stored["disposition"], "stored");
    revocations.apply(&revoked_event().await);
    assert_eq!(
        dispatch(
            Some("reserved:basal"),
            request,
            Some(revocations.clone()),
            Some(&stamp)
        )
        .await
        .unwrap_err()
        .code,
        "sink_install_revoked"
    );
}

#[tokio::test]
async fn flow_digest_from_basal_owned_scope_lands_without_local_approval() {
    use prefrontal_core_store::inbox::{
        ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, InboxClaim,
        InboxTarget, ReceiptOutcome, RenderedMember,
    };

    for basal_owned in [true, false] {
        let (_dir, store, conn, holder) = fixture(false);
        conn.execute_batch(
            "UPDATE agent SET residence_harness='opencode',
                residence_address_json='{\"server\":\"fixture\",\"session\":\"head\",\"version\":1}',
            residence_machine_id='sink_local',residence_epoch=1,residence_state='live'
            WHERE agent_id='ag_test'",
        )
        .unwrap();
        let store = Arc::new(store);
        let (revocations, _delivery) = ready_cache().await;
        let mut stamp = run_stamp("new-flow", Some("new-install"), Some("ag_test"));
        if !basal_owned {
            stamp.owner = crate::scope_owner::reserved(prefrontal_core::MODULE_ID);
        }
        let mut request = digest();
        request["flow_id"] = json!("new-flow");
        request["agent_id"] = json!("ag_test");
        let result = dispatch_live_with_revocations(
            &store,
            &Arc::new(holder),
            &DisabledProjectsConsumer,
            Some("reserved:basal"),
            DIGEST_OP,
            request,
            100,
            Some(revocations),
            Some(&stamp),
        )
        .await;
        if !basal_owned {
            assert_eq!(result.unwrap_err().code, "sink_flow_stamp_required");
            assert!(digest_items(&store, "ag_test").is_empty());
            continue;
        }
        let stored = result.unwrap();
        let item_id = stored["fire_id"].as_str().unwrap();
        let reply = store
            .inbox_claim(&InboxClaim {
                target: InboxTarget::Head("ag_test".into()),
                candidate_ids: vec![item_id.into()],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: 101,
            })
            .unwrap();
        {
            let ClaimReply::Claimed(claim) = reply else {
                panic!("a Basal-owned flow digest must be claimable: {reply:?}");
            };
            assert_eq!(claim.items[0].item_id, item_id);
            let attempt_id = claim.attempt.attempt_id;
            assert_eq!(
                store
                    .inbox_commit_bytes(&BytesCommit {
                        attempt_id: attempt_id.clone(),
                        members: vec![RenderedMember {
                            item_id: item_id.into(),
                            kept: true,
                            render_failed: false,
                            counted_only: false,
                        }],
                        bytes: b"digest body".to_vec(),
                        bytes_hash: "hash".into(),
                        wire_request: json!({}),
                        named_unconfirmed: vec![],
                        ride_only_ids: vec![],
                        now_ms: 102,
                    })
                    .unwrap(),
                BytesReply::Ready
            );
            assert!(store.inbox_mark_sending(&attempt_id, 102).unwrap());
            store
                .inbox_receipt(&attempt_id, &ReceiptOutcome::Landed, 103)
                .unwrap();
        }
        let (state, reason): (String, Option<String>) = conn
            .query_row(
                "SELECT state,retired_reason FROM inbox_item WHERE item_id=?1",
                [item_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, "landed");
        assert_eq!(reason, None);
    }
}

#[tokio::test]
async fn flow_sink_cutover_refuses_a_missing_daemon_stamp_or_any_body_stamp_mismatch() {
    let (_dir, store, _conn, holder) = fixture(false);
    let (store, holder) = (Arc::new(store), Arc::new(holder));
    let (revocations, _delivery) = ready_cache().await;
    let stamp = run_stamp("flow-x", Some("daily-install"), Some("ag_other"));
    let dispatch = |request, scope| {
        dispatch_live_with_revocations(
            &store,
            &holder,
            &DisabledProjectsConsumer,
            Some("reserved:basal"),
            DIGEST_OP,
            request,
            20,
            Some(revocations.clone()),
            scope,
        )
    };
    let mut request = digest();
    request["code_hash"] = json!("0".repeat(64));
    request["flow_install_id"] = json!("daily-install");
    request["agent_id"] = json!("ag_other");
    assert_eq!(
        dispatch(request.clone(), None).await.unwrap_err().code,
        "sink_flow_stamp_required"
    );
    for (field, wrong) in [
        ("flow_id", json!("other-flow")),
        ("flow_version", json!(2)),
        ("code_hash", json!("1".repeat(64))),
        ("flow_install_id", json!("other-install")),
        ("agent_id", json!("ag_test")),
    ] {
        let mut changed = request.clone();
        changed[field] = wrong;
        assert_eq!(
            dispatch(changed, Some(&stamp)).await.unwrap_err().code,
            "sink_flow_stamp_mismatch",
            "{field}"
        );
    }
    let mut omitted = request.clone();
    omitted.as_object_mut().unwrap().remove("agent_id");
    assert_eq!(
        dispatch(omitted, Some(&stamp)).await.unwrap_err().code,
        "sink_flow_stamp_mismatch"
    );
    request.as_object_mut().unwrap().remove("flow_install_id");
    assert_eq!(
        dispatch(request, Some(&stamp)).await.unwrap()["disposition"],
        "stored"
    );
}

#[tokio::test]
async fn flow_sink_cutover_board_read_requires_and_honors_explicit_audience() {
    let (_dir, store, _conn, holder) = board_fixture();
    let (store, holder) = (Arc::new(store), Arc::new(holder));
    let (revocations, _delivery) = ready_cache().await;
    let mut params = json!({"stamp":{"flow_id":"no-local-row","flow_version":1,"code_hash":"0".repeat(64),"flow_install_id":"board-install","agent_id":"ag_test"}});
    let stamp = run_stamp("no-local-row", Some("board-install"), Some("ag_test"));
    let dispatch = |request| {
        dispatch_live_with_revocations(
            &store,
            &holder,
            &DisabledProjectsConsumer,
            Some("reserved:basal"),
            BOARD_READ_OP,
            request,
            20,
            Some(revocations.clone()),
            Some(&stamp),
        )
    };
    assert_eq!(
        dispatch(params.clone()).await.unwrap_err().code,
        "sink_board_audience_required"
    );
    params["audience"] = json!({"agents":["ag_other"]});
    let page = dispatch(params.clone()).await.unwrap();
    assert_eq!(page["boards"].as_array().unwrap().len(), 1);
    assert_eq!(page["boards"][0]["agent_id"], "ag_other");
    params["agent"] = json!("ag_test");
    assert_eq!(
        dispatch(params).await.unwrap_err().code,
        "board_read_target_not_granted"
    );
}

#[tokio::test]
async fn flow_sink_cutover_work_unsettled_uses_the_same_daemon_flow_identity() {
    let (_dir, store, _conn, holder) = fixture(false);
    let (store, holder) = (Arc::new(store), Arc::new(holder));
    let (revocations, _delivery) = ready_cache().await;
    for (flow, agent) in [
        ("agent-flow", Some("ag_test")),
        ("operator-flow", None),
        ("template-instance", Some("ag_other")),
    ] {
        let stamp = run_stamp(flow, Some("work-install"), agent);
        let mut params = json!({"stamp":{"flow_id":flow,"flow_version":1,"code_hash":"0".repeat(64),"flow_install_id":"work-install"}});
        if let Some(agent) = agent {
            params["stamp"]["agent_id"] = json!(agent);
        }
        let reply = dispatch_live_with_revocations(
            &store,
            &holder,
            &DisabledProjectsConsumer,
            Some("reserved:basal"),
            crate::work_unsettled::OP,
            params,
            20,
            Some(revocations.clone()),
            Some(&stamp),
        )
        .await
        .unwrap();
        assert_eq!(reply["items"], json!([]));
    }
}
