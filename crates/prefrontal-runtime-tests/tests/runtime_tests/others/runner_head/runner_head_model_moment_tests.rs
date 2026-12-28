use crate::runner_head::OP_MODEL_CHANGE_COSTS;

fn advertise(backend: &mut SelectionBackend) {
    backend.describe["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("mid_run_model"));
}

fn baseline(generation: u64, supported: bool) -> Result<Value, subc_protocol::ErrorBody> {
    Ok(
        json!({"state":"ready","baseline":{"accepted_generation":generation,"applied_generation":generation,
        "session_capabilities":{"mid_run_model":supported}}}),
    )
}

fn refresh_reply(generation: u64, from: &str) -> Result<Value, subc_protocol::ErrorBody> {
    Ok(
        json!({"accepted_generation":generation,"pending":{"generation":generation,"policy":"immediately"},
        "run_in_progress":true,"applies_from_next_run":from == "next_run","model_from":from}),
    )
}

fn sent_params(backend: &SelectionBackend, method: &str) -> Vec<Value> {
    backend
        .base
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(name, _)| name == method)
        .map(|(_, params)| params.clone())
        .collect()
}

pub(super) async fn samples(vectors: &mut BTreeMap<String, Value>) {
    for (name, from, supported) in [
        ("next-step", "next_step", true),
        ("next-run", "next_run", true),
        ("next-run-because-old-basis", "next_run", true),
        ("unsupported", "next_run", false),
    ] {
        let (runtime, mut backend, mut params, _dir) = fixture();
        advertise(&mut backend);
        if name == "next-run" {
            params["model_from"] = json!("next_run");
        } else {
            params["model_from"] = json!("next_step");
            params["model_basis"] = json!(if name == "next-run-because-old-basis" {
                "old"
            } else {
                "run-1/model-1"
            });
        }
        let mut reply = refresh_reply(1, from).unwrap();
        if !supported {
            reply.as_object_mut().unwrap().remove("model_from");
        }
        backend
            .replies
            .lock()
            .unwrap()
            .extend([baseline(0, supported), Ok(reply)]);
        let reply = runtime
            .runner_head_set_model_using(params.clone(), true, &backend)
            .await
            .unwrap();
        assert_eq!(reply["model_from"], from);
        assert_eq!(reply["changed"], true);
        let sent = sent_params(&backend, "session.refresh");
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["plan"]["model"], params["model"]);
        let mut expected = json!(
            cortexkit_role_llm_runner::session_change::RefreshRequest::new(
                sent[0]["plan"].as_object().unwrap().clone(),
                "immediately",
                1,
            )
        );
        if supported {
            expected["model_from"] = params["model_from"].clone();
            if let Some(basis) = params.get("model_basis") {
                expected["model_basis"] = basis.clone();
            }
        }
        assert_eq!(
            serde_json::to_vec(&sent[0]).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
        capture(vectors, name, OP_SET_MODEL, params, true, reply);
    }

    for supported in [true, false] {
        let (runtime, mut backend, params, _dir) = fixture();
        let binding = backend
            .base
            .store
            .runner_head_binding(HEAD)
            .unwrap()
            .unwrap();
        let expected = if supported {
            advertise(&mut backend);
            let answer = json!({"model":params["model"],"current":binding_model(&binding).unwrap().selection(),
                "run_id":"run-1","basis":"run-1/model-1","ask":true,"next_step":[
                    {"code":"reasoning_lost"},{"code":"turn_reasoning_lost"},
                    {"code":"cache_lost","values":{"tokens_at_most":32000}}],
                "next_run":[{"code":"reasoning_lost"}]});
            backend
                .replies
                .lock()
                .unwrap()
                .extend([baseline(0, true), Ok(answer.clone())]);
            answer
        } else {
            json!({"model":params["model"],"current":binding_model(&binding).unwrap().selection(),
                "ask":false,"next_step":[],"next_run":[]})
        };
        let _held = crate::runner_head_refresh::head_lock(HEAD).await;
        let reply = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            runtime.runner_head_model_change_costs_using(params.clone(), true, &backend),
        )
        .await
        .expect("cost reads must not take the head lock")
        .unwrap();
        let mut expected = expected;
        expected["agent_id"] = json!(HEAD);
        assert_eq!(reply, expected);
        let costs: cortexkit_role_llm_runner::head_selection::ModelChangeCosts =
            serde_json::from_value(reply.clone()).unwrap();
        assert!(costs.ask_consistent());
        assert_eq!(
            backend
                .base
                .store
                .runner_head_binding(HEAD)
                .unwrap()
                .unwrap()
                .plan,
            binding.plan
        );
        if supported {
            assert_eq!(
                sent_params(&backend, "session.model_change_costs"),
                [json!({"model":params["model"]})]
            );
        } else {
            assert!(backend.base.calls.lock().unwrap().is_empty());
        }
        capture(
            vectors,
            if supported {
                "costs"
            } else {
                "costs-unsupported"
            },
            OP_MODEL_CHANGE_COSTS,
            params,
            true,
            reply,
        );
    }
}

#[tokio::test]
async fn choosing_when_the_same_model_counts_sends_a_new_generation() {
    let (runtime, mut backend, mut params, _dir) = fixture();
    runtime
        .runner_head_set_model_using(params.clone(), true, &backend)
        .await
        .unwrap();
    let previous = sent_params(&backend, "session.refresh").pop().unwrap();
    advertise(&mut backend);
    backend.replies.lock().unwrap().extend([
        baseline(1, true),
        baseline(1, true),
        refresh_reply(2, "next_step"),
    ]);
    params["model_from"] = json!("next_step");
    let reply = runtime
        .runner_head_set_model_using(params, true, &backend)
        .await
        .unwrap();
    assert_eq!(reply["model_from"], "next_step");
    assert_eq!(reply["changed"], false);
    let sent = sent_params(&backend, "session.refresh");
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1]["plan"], previous["plan"]);
    assert_eq!(sent[1]["generation"], 2);
    assert_eq!(sent[1]["model_from"], "next_step");
    assert!(sent[1].get("model_basis").is_none());
}

#[tokio::test]
async fn cost_reads_keep_the_runner_refusal() {
    let (runtime, mut backend, params, _dir) = fixture();
    advertise(&mut backend);
    let error = subc_protocol::ErrorBody::new("busy", "runner refused")
        .with_detail(json!({"run_id":"run-1"}));
    backend
        .replies
        .lock()
        .unwrap()
        .extend([baseline(0, true), Err(error.clone())]);
    let reply = runtime
        .runner_head_model_change_costs_using(params, true, &backend)
        .await
        .unwrap_err();
    assert_eq!(reply.code, error.code);
    assert_eq!(reply.detail, error.detail);
}
