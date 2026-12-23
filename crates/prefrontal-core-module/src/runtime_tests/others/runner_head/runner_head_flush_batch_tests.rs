use std::sync::Mutex;

use async_trait::async_trait;
use prefrontal_core_store::{runner_head::RunnerHeadBinding, AlfonsoCoreStore};
use subc_protocol::ErrorBody;
use tokio::sync::oneshot;

use crate::fetch_plan::plan::FetchPlan;
use crate::runner_head::AdoptRequest;
use crate::runner_head_runtime::{RunnerHeadPlanTarget, RunnerHeadStartBackend};

pub(super) const UNCHANGED_HEAD: &str = "agent_00000033";

pub(super) fn seed_runner_head(
    store: &AlfonsoCoreStore,
    dir: &prefrontal_test_support::ScratchDir,
    id: &str,
) {
    let mut binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    binding.agent_id = id.to_owned();
    binding.native_session = format!("ses_{id}");
    binding.adopted_at_ms = None;
    let conn = rusqlite::Connection::open(dir.join("store.sqlite")).unwrap();
    conn.execute(
        "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
         SELECT ?1,?1,tag,role,?1,residence_machine_id,residence_harness,?2,residence_epoch,residence_state,created_at_ms,updated_at_ms FROM agent WHERE agent_id=?3",
        rusqlite::params![id, json!({"session": binding.native_session}).to_string(), HEAD],
    )
    .unwrap();
    // Writes through the agent view report no changed rows, so read the copy back.
    assert_eq!(
        conn.query_row("SELECT count(*) FROM agent WHERE agent_id=?1", [id], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    store.record_runner_head_plan(&binding, 1).unwrap();
    store
        .mark_runner_head_adopted(id, &binding.plan_identity, 2)
        .unwrap();
}

pub(super) async fn capture_batch_vectors(vectors: &mut BTreeMap<String, Value>) {
    let (runtime, backend, _, dir) = fixture();
    let store = &backend.base.store;
    seed_runner_head(store, &dir, UNCHANGED_HEAD);
    let binding = store.runner_head_binding(HEAD).unwrap().unwrap();
    assert_eq!(accept_pending(store, &binding.plan, None), 1);

    let cap_ids: Vec<_> = std::iter::once(HEAD.to_owned())
        .chain((100..150).map(|id| format!("agent_{id:08}")))
        .collect();
    for (name, params) in [
        ("batch-refused-empty", json!({"agent_ids": []})),
        ("batch-refused-over-cap", json!({"agent_ids": cap_ids})),
        (
            "batch-refused-duplicate",
            json!({"agent_ids": [HEAD, HEAD]}),
        ),
        (
            "batch-refused-both",
            json!({"agent_id": HEAD, "agent_ids": [HEAD]}),
        ),
    ] {
        let refusal = runtime
            .runner_head_flush_using(params.clone(), true, &backend)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "invalid_params", "{name}");
        capture(
            vectors,
            name,
            OP_FLUSH,
            params,
            true,
            serde_json::to_value(refusal).unwrap(),
        );
    }
    for params in [
        json!({"agent_ids": [HEAD, "  "]}),
        json!({"agent_ids": [HEAD, 42]}),
        json!({"agent_id": null, "agent_ids": [HEAD]}),
        json!({"agent_id": HEAD, "agent_ids": null}),
        json!({"agent_ids": [HEAD], "operator": true}),
        json!({"agent_ids": [HEAD], "when": "later"}),
        json!({"agent_ids": [HEAD], "pending_generation": 1}),
        json!({"agent_ids": [HEAD], "pending_generation": {(HEAD): "1"}}),
        json!({"agent_ids": [HEAD], "pending_generation": {"agent_not_in_batch": 1}}),
        json!({"agent_id": HEAD, "pending_generation": "1"}),
        json!({"agent_id": HEAD, "when": null}),
    ] {
        let refusal = runtime
            .runner_head_flush_using(params, true, &backend)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "invalid_params");
    }
    for params in [json!({"agent_ids": [HEAD]}), json!({"agent_ids": []}), json!({"agent_id": HEAD, "when": "next_view"})] {
        let refusal = runtime
            .runner_head_flush_using(params, false, &backend)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "operator_required");
    }
    assert!(backend.base.calls.lock().unwrap().is_empty());

    backend.replies.lock().unwrap().extend([
        Ok(json!({"state":"ready","baseline":{"accepted_generation":1,"applied_generation":0,"pending":{"generation":1,"policy":"notes_until_rebuild"}}})),
        Ok(json!({"accepted_generation":2,"pending":{"generation":2,"policy":"immediately"},"run_in_progress":false,"applies_from_next_run":true})),
    ]);
    let params = json!({"agent_ids": [PLUGIN_HEAD, HEAD, UNCHANGED_HEAD]});
    let reply = runtime
        .runner_head_flush_using(params.clone(), true, &backend)
        .await
        .unwrap();
    assert_eq!(
        reply,
        json!({"results": [
            {"agent_id":PLUGIN_HEAD,"outcome":"refused","code":"runner_head_not_runner_head","message":"This agent isn't running on a runner."},
            {"agent_id":HEAD,"generation":2,"applied_generation":0,"outcome":"accepted","run_in_progress":false,"applies_from_next_run":true},
            {"agent_id":UNCHANGED_HEAD,"generation":0,"applied_generation":0,"outcome":"unchanged","run_in_progress":false,"applies_from_next_run":false},
        ]})
    );
    assert_eq!(backend.base.calls.lock().unwrap().len(), 2);
    capture(vectors, "batch-mixed", OP_FLUSH, params, true, reply);
}

#[tokio::test]
async fn runner_head_flush_batch_accepts_fifty_distinct_ids() {
    let (runtime, backend, _, _dir) = fixture();
    let ids: Vec<_> = std::iter::once(HEAD.to_owned())
        .chain((0..49).rev().map(|id| format!("missing_{id}")))
        .collect();
    let reply = runtime
        .runner_head_flush_using(json!({"agent_ids": ids}), true, &backend)
        .await
        .unwrap();
    let results = reply["results"].as_array().unwrap();
    assert_eq!(results.len(), 50);
    assert_eq!(results[0]["outcome"], "unchanged");
    for (i, (result, id)) in results.iter().zip(ids).enumerate() {
        assert_eq!(result["agent_id"], id);
        if i > 0 {
            assert_eq!(result["outcome"], "refused");
        }
    }
    assert!(backend.base.calls.lock().unwrap().is_empty());
}

struct GatedBackend {
    gates: Mutex<BTreeMap<String, oneshot::Receiver<()>>>,
    completed: Mutex<Vec<String>>,
}

#[async_trait]
impl RunnerHeadStartBackend for GatedBackend {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        let gate = self
            .gates
            .lock()
            .unwrap()
            .remove(&request.agent_id)
            .unwrap();
        gate.await.unwrap();
        self.completed
            .lock()
            .unwrap()
            .push(request.agent_id.clone());
        Err(ErrorBody::new("test_refusal", "stand-in runner refusal"))
    }

    async fn compose(
        &self,
        _: &AdoptRequest,
        _: &RunnerHeadPlanTarget,
        _: bool,
    ) -> Result<FetchPlan, ErrorBody> {
        unreachable!("pending plans are flushed without composition")
    }

    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        unreachable!("flush does not rebind the head")
    }

    async fn register(&self, _: &RunnerHeadBinding) {
        unreachable!("flush does not register a head")
    }
}

#[tokio::test]
async fn runner_head_flush_batch_bounds_concurrency_and_preserves_order() {
    let (runtime, backend, _, dir) = fixture();
    let store = &backend.base.store;
    let ids: Vec<_> = (50..55).rev().map(|id| format!("agent_{id:08}")).collect();
    let mut gates = BTreeMap::new();
    let mut release = BTreeMap::new();
    for id in &ids {
        seed_runner_head(store, &dir, id);
        let binding = store.runner_head_binding(id).unwrap().unwrap();
        assert_eq!(accept_pending_for(store, id, &binding.plan, None), 1);
        let (tx, rx) = oneshot::channel();
        release.insert(id, tx);
        gates.insert(id.clone(), rx);
    }
    let gated = GatedBackend {
        gates: Mutex::new(gates),
        completed: Mutex::default(),
    };
    let mut batch =
        std::pin::pin!(runtime.runner_head_flush_using(json!({"agent_ids": ids}), true, &gated));

    assert!(futures_util::poll!(&mut batch).is_pending());
    assert_eq!(
        gated
            .gates
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        [ids[4].clone()]
    );
    release.remove(&ids[1]).unwrap().send(()).unwrap();
    assert!(futures_util::poll!(&mut batch).is_pending());
    assert_eq!(*gated.completed.lock().unwrap(), [ids[1].clone()]);
    for tx in release.into_values() {
        tx.send(()).unwrap();
    }
    let reply = batch.await.unwrap();
    let expected: Vec<_> = ids
        .iter()
        .map(|id| {
            json!({
                "agent_id": id,
                "outcome": "refused",
                "code": "test_refusal",
                "message": "stand-in runner refusal",
            })
        })
        .collect();
    assert_eq!(reply, json!({"results": expected}));
}
