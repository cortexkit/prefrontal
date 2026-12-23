use super::super::create_recovery::{recover_local_creates_with_clock, CREATE_RECOVERY_BATCH};
use super::*;
use prefrontal_core_store::agent_registry::{AgentResidence, ResidenceHarness, ResidenceState};

const HEAD: &str = "agent_00000001";
const ASSISTANT: &str = "agent_00000002";

fn store_with_live_assistant() -> (ScratchDir, Arc<AlfonsoCoreStore>) {
    let (dir, store) = store_with(false, false);
    let mut live = snapshot(false);
    // The fixture's second agent is retired; recovery can bind only a live agent.
    live.agents[1].status = "live".into();
    live.agents[1].terminal_at_ms = None;
    live.claims[1].released_at_ms = None;
    let epoch = store.begin_agent_identity_sync("test").unwrap();
    store
        .replace_agent_identity_snapshot(&live, epoch, 2)
        .unwrap();
    store.activate_agent_identity_replica(3).unwrap();
    (dir, store)
}

fn unhosted(replies: Vec<Result<Value, RelayFailure>>) -> Script {
    let mut link = Script::new(replies);
    link.runner_harnesses.clear();
    link
}

/// A durable upstream receipt with no local bind, as after a process interruption.
fn record_create(
    store: &AlfonsoCoreStore,
    mut params: Value,
    created_at: i64,
    registration_root: Option<&str>,
) -> RelayIntent {
    let key = params["request_key"].as_str().unwrap().to_owned();
    for caller in ["callerHarness", "callerSession"] {
        params.as_object_mut().unwrap().remove(caller);
    }
    let (body, local) = ops::prepare_identity_relay(ops::OP_CREATE, params).unwrap();
    let mut local = local.unwrap();
    if let Some(root) = registration_root {
        local["registration_project_root"] = json!(root);
    }
    let intent = new_intent(ops::OP_CREATE, body, Some(key));
    let frozen = store
        .freeze_agent_identity_relay(
            &intent,
            Some(&local),
            Some("opencode"),
            Some("operator"),
            created_at,
        )
        .unwrap();
    let (id, name) = if intent.body["role"] == "head" {
        (HEAD, "Ada")
    } else {
        (ASSISTANT, "Bea")
    };
    let mut reply = upstream_digest(name);
    reply["agent"]["agent_id"] = json!(id);
    reply["agent"]["role"] = intent.body["role"].clone();
    store
        .record_agent_identity_relay_outcome(
            &frozen.request_key,
            "success",
            &reply,
            Some(&pair(&reply).unwrap()),
            Some(id),
            created_at,
        )
        .unwrap();
    frozen
}

fn record_assistant(store: &AlfonsoCoreStore, key: &str, created_at: i64) {
    let mut params = create(key);
    params["role"] = json!("assistant");
    params["residence"]["address_json"]["session"] = json!("assistant-session");
    record_create(store, params, created_at, None);
}

fn assert_settled(store: &AlfonsoCoreStore, key: &str, state: &str, code: &str) {
    let (actual_state, completed, relay_outcome, relay_completed) = store
        .with_agent_identity_read(|c, _| {
            c.query_row(
                "SELECT k.state,k.completed_at_ms IS NOT NULL,r.outcome_kind,r.completed_at_ms IS NOT NULL
                 FROM agent_identity_relay r JOIN agent_identity_create_continuation k USING(request_key)
                 WHERE r.request_key=?1",
                [key],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?, row.get::<_, String>(2)?, row.get::<_, bool>(3)?)),
            )
        }).unwrap();
    assert_eq!(
        (
            actual_state.as_str(),
            completed,
            relay_outcome.as_str(),
            relay_completed
        ),
        (state, true, "success", true)
    );
    assert_eq!(
        store.agent_identity_create_refusal(key).unwrap().unwrap()["code"],
        code
    );
}

#[tokio::test]
async fn a_refused_create_does_not_block_recovery_of_a_later_create() {
    let (_dir, store) = store_with_live_assistant();
    let elsewhere =
        json!({"known":true,"status":"held_elsewhere","epoch":2,"holder":"other","stale":false});
    let params = own_session_create("refused-head");
    let link = unhosted(vec![
        Ok(upstream_digest("Ada")),
        Ok(elsewhere.clone()),
        Ok(elsewhere),
    ]);
    let refusal =
        dispatch_completing_create(&store, &link, ops::OP_CREATE, params.clone(), &Ok, None)
            .await
            .unwrap_err();
    assert_eq!(refusal.code, "agent_held_elsewhere");
    let later_at = now() + 1;
    record_assistant(&store, "crashed-assistant", later_at);
    let due = store.due_agent_identity_creates(later_at, 8).unwrap();
    assert_eq!(
        due.iter()
            .map(|row| row.request_key.as_str())
            .collect::<Vec<_>>(),
        ["refused-head", "crashed-assistant"]
    );

    let recovery = recover_local_creates_with_clock(&store, &link, || later_at).await;
    assert_eq!(
        store
            .find_live_agent_id_by_residence_session("opencode", "assistant-session")
            .unwrap()
            .as_deref(),
        Some(ASSISTANT),
        "the later create was not recovered; recovery returned {recovery:?}",
    );
    assert_eq!(recovery.unwrap(), 1);
    assert_settled(&store, "refused-head", "closed", "agent_held_elsewhere");
    assert!(store.session_scope_for_agent(HEAD).unwrap().is_none());
    assert_eq!(recover_local_creates(&store, &link).await.unwrap(), 0);
    assert_eq!(
        dispatch_completing_create(&store, &link, ops::OP_CREATE, params, &Ok, None)
            .await
            .unwrap_err(),
        refusal,
    );
    assert_eq!(link.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn recovery_records_residence_changed_without_registering_or_rebinding() {
    let (_dir, store) = store_with(true, false);
    let key = "residence-race";
    let intent = record_create(&store, own_session_create(key), 3, None);
    let competing = AgentResidence {
        machine_id: "machine".into(),
        harness: ResidenceHarness::OpenCode,
        address_json: json!({"version":1,"server":"server","session":"winning-session"})
            .to_string(),
        epoch: 0,
        state: ResidenceState::Live,
    };
    assert!(store
        .bind_agent_first_residence(HEAD, &competing, None, 4)
        .unwrap());
    let link = Script::new(vec![]);
    let error = recover_local_creates(&store, &link).await.unwrap_err();
    assert_eq!(error.code, "residence_changed");
    assert_settled(&store, key, "bound_elsewhere", "residence_changed");
    assert_eq!(
        store
            .get_agent_row(HEAD)
            .unwrap()
            .unwrap()
            .residence
            .unwrap()
            .address_json,
        competing.address_json
    );
    assert_eq!(recover_local_creates(&store, &link).await.unwrap(), 0);
    let saved = store
        .agent_identity_relay_intent(&intent.request_key)
        .unwrap()
        .unwrap();
    assert_eq!(resume(&store, &link, saved).await.unwrap_err(), error);
    assert!(link.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn recovery_closes_archived_broad_root_and_malformed_creates() {
    for (code, root, replies, calls) in [
        (
            "agent_archived",
            REGISTRATION_ROOT,
            vec![Ok(
                json!({"known":true,"status":"archived","epoch":2,"holder":null,"stale":false}),
            )],
            1,
        ),
        ("project_root_too_broad", "/", vec![], 0),
        ("transient_storage_failure", REGISTRATION_ROOT, vec![], 0),
    ] {
        let (_dir, store) = store_with(true, false);
        record_create(&store, own_session_create(code), 3, Some(root));
        if code == "transient_storage_failure" {
            store
                .with_agent_identity_read(|c, _| {
                    c.execute(
                        "UPDATE agent_identity_create_continuation
                 SET local_fields_json=json_remove(local_fields_json,'$.residence.address_json')
                 WHERE request_key=?1",
                        [code],
                    )
                })
                .unwrap();
        }
        let link = Script::new(replies);
        let error = recover_local_creates(&store, &link).await.unwrap_err();
        assert_eq!(error.code, code);
        assert_settled(&store, code, "closed", code);
        assert!(store
            .get_agent_row(HEAD)
            .unwrap()
            .unwrap()
            .residence
            .is_none());
        assert_eq!(recover_local_creates(&store, &link).await.unwrap(), 0);
        let saved = store.agent_identity_relay_intent(code).unwrap().unwrap();
        assert_eq!(resume(&store, &link, saved).await.unwrap_err(), error);
        assert_eq!(link.calls.lock().unwrap().len(), calls);
    }
}

#[tokio::test(start_paused = true)]
async fn unread_claim_uses_one_attempt_and_durable_capped_backoff_without_blocking() {
    let (dir, store) = store_with_live_assistant();
    record_create(&store, own_session_create("unread-head"), 3, None);
    record_assistant(&store, "later-assistant", 4);
    let unread = json!({"known":false,"status":"unclaimed","epoch":0,"holder":null,"stale":false});
    let link = unhosted(vec![Ok(unread.clone())]);
    let started = tokio::time::Instant::now();
    let mut at = 1_000;
    assert_eq!(
        recover_local_creates_with_clock(&store, &link, || at)
            .await
            .unwrap(),
        1
    );
    assert_eq!(link.calls.lock().unwrap().len(), 1);
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "recovery slept waiting for a claim"
    );
    assert_eq!(
        store
            .find_live_agent_id_by_residence_session("opencode", "assistant-session")
            .unwrap()
            .as_deref(),
        Some(ASSISTANT)
    );
    drop(store);

    let store = AlfonsoCoreStore::reopen_agent_identity_for_test(&dev_descriptor(
        "identity-relay",
        dir.path().join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    for (attempt, delay) in [
        5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000,
    ]
    .into_iter()
    .enumerate()
    {
        at += delay;
        assert_eq!(
            recover_local_creates_with_clock(&store, &link, || at - 1)
                .await
                .unwrap(),
            0
        );
        assert_eq!(link.calls.lock().unwrap().len(), attempt + 1);
        *link.replies.lock().unwrap() = vec![Ok(unread.clone())].into();
        let error = recover_local_creates_with_clock(&store, &link, || at)
            .await
            .unwrap_err();
        assert_eq!(error.code, "agent_claim_unavailable");
        assert_eq!(error.detail.unwrap()["cause"], "claim_unknown");
        assert_eq!(link.calls.lock().unwrap().len(), attempt + 2);
    }
    at += 300_000;
    *link.replies.lock().unwrap() = vec![head_registration_replies().remove(0)].into();
    assert_eq!(
        recover_local_creates_with_clock(&store, &link, || at)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .find_live_agent_id_by_residence_session("opencode", "head-session")
            .unwrap()
            .as_deref(),
        Some(HEAD)
    );
}

#[tokio::test]
async fn recovery_batches_ready_successes_without_visiting_upstream_refusals() {
    let (_dir, store) = store_with_live_assistant();
    for seq in 0..CREATE_RECOVERY_BATCH + 1 {
        record_assistant(&store, &format!("ready-{seq}"), i64::from(seq) + 10);
    }
    record_create(&store, own_session_create("not-applied"), 3, None);
    let body = json!({"role":"head"});
    let refused = new_intent(ops::OP_CREATE, body, Some("upstream-refusal".into()));
    store
        .freeze_agent_identity_relay(&refused, Some(&json!({})), None, None, 1)
        .unwrap();
    store
        .record_agent_identity_relay_outcome(
            "upstream-refusal",
            "refusal",
            &json!({}),
            None,
            None,
            2,
        )
        .unwrap();
    store
        .with_agent_identity_read(|c, _| {
            c.execute(
                "UPDATE agent_identity_relay SET generation=generation+1 WHERE request_key='not-applied'",
                [],
            )
        })
        .unwrap();

    let link = Script::new(vec![]);
    assert_eq!(recover_local_creates(&store, &link).await.unwrap(), 1);
    let due = store.due_agent_identity_creates(now(), 100).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].request_key, format!("ready-{CREATE_RECOVERY_BATCH}"));
    assert_eq!(recover_local_creates(&store, &link).await.unwrap(), 0);
    assert!(store
        .due_agent_identity_creates(now(), 100)
        .unwrap()
        .is_empty());
    let unchanged = store
        .with_agent_identity_read(|c, _| {
            c.query_row(
                "SELECT count(*) FROM agent_identity_create_continuation
                 WHERE state='pending' AND (
                     (request_key='upstream-refusal' AND recovery_at_ms IS NULL) OR
                     (request_key='not-applied' AND recovery_at_ms=3))",
                [],
                |r| r.get::<_, u32>(0),
            )
        })
        .unwrap();
    assert_eq!(unchanged, 2);
    assert!(link.calls.lock().unwrap().is_empty());
}
