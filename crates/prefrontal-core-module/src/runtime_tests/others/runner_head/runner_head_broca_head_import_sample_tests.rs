// Broca handler bodies vendored at test-vectors/broca-head-import-v1/ for offline
// verification. The owner first-send and retry requests include Core's restart
// policy; their replies are from the original capture.
fn sample_bytes(name: &str) -> Vec<u8> {
    std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/broca-head-import-v1")
            .join(name),
    )
    .unwrap()
}

fn sample_json(name: &str) -> Value {
    serde_json::from_slice(&sample_bytes(name)).unwrap()
}

fn sample_reply(method: &str, name: &str) -> Result<Value, ErrorBody> {
    let bytes = sample_bytes(name);
    if name.ends_with(".error.json") {
        Err(crate::runner_head::call_error(
            method,
            subc_client_rs::CallError::Module(serde_json::from_slice(&bytes).unwrap()),
        ))
    } else {
        Ok(cortexkit_role_llm_runner::wire::read_reply::<Value>(&bytes).unwrap())
    }
}

fn fixture() -> (
    crate::manager_runtime::ManagerRuntime,
    Backend,
    Value,
    prefrontal_test_support::ScratchDir,
) {
    let (runtime, backend, params, dir) = broca_fixture();
    let agent_id = params["agent_id"].as_str().unwrap();
    let agent = backend.store.get_agent_row(agent_id).unwrap().unwrap();
    let old = agent.residence.unwrap();
    let mut source = old.clone();
    source.address_json =
        json!({"server":"local", "session":"ses_synthetic", "version":1}).to_string();
    source.epoch += 1;
    backend
        .store
        .set_runner_head_residence(agent_id, Some(&old), &source, 2)
        .unwrap();
    backend.store.reconcile_session_scopes(3, 60_000).unwrap();
    (runtime, backend, params, dir)
}

fn operator_request(params: &Value, wire: &Value) -> Value {
    let mut request = json!({"agent_id":params["agent_id"], "runner_module":"broca",
        "project_root":params["project_root"], "session":"ses_synthetic"});
    if wire["method"] == "session.import" {
        request["import"] = wire["params"].clone();
    } else {
        request["view"] = wire["params"]["view"].clone();
    }
    request
}

#[test]
fn broca_head_import_sample_checksums_pin_all_handler_bytes() {
    use sha2::{Digest, Sha256};
    let manifest = sample_bytes("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "e8efb2182d0d80c0f7e0dc3b575eb53afe6b2fa150005991010269a03c57107f"
    );
    let mut checked = 0;
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(sample_bytes(name))),
            expected,
            "{name}"
        );
        checked += 1;
    }
    assert_eq!(checked, 31);
}

#[tokio::test]
async fn broca_head_import_sample_history_requests_and_replies_are_lossless() {
    let (runtime, backend, params, _dir) = fixture();
    let agent_id = params["agent_id"].as_str().unwrap();
    let before = backend
        .store
        .get_agent_row(agent_id)
        .unwrap()
        .unwrap()
        .residence;
    for (case, reply_kind) in [
        ("session.import.success", "reply"),
        ("session.import.retry", "reply"),
        ("session.import.after_owner_retry", "reply"),
        ("session.import.digest_mismatch", "error"),
        ("session.import.open_call", "error"),
        ("session.import.path_refused", "error"),
        ("session.import.send_id_reuse", "error"),
        ("session.install_view.success", "reply"),
        ("session.install_view.after_step", "error"),
    ] {
        let wire = sample_json(&format!("{case}.request.json"));
        let method = wire["method"].as_str().unwrap();
        let reply_name = format!("{case}.{reply_kind}.json");
        let expected = sample_json(&reply_name);
        let port = HistoryRunner {
            calls: Default::default(),
            reply: sample_reply(method, &reply_name),
        };
        let actual = runtime
            .runner_head_history_using(operator_request(&params, &wire), method, Some(&port))
            .await;
        match actual {
            Ok(result) => assert_eq!(result, expected["result"], "{case}"),
            Err(error) => assert_eq!(serde_json::to_value(error).unwrap(), expected, "{case}"),
        }
        let calls = port.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "{case}");
        let body = crate::message_marks::wire_body(&calls[0].0, calls[0].1.clone()).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            wire,
            "{case}"
        );
        assert_eq!(
            backend
                .store
                .get_agent_row(agent_id)
                .unwrap()
                .unwrap()
                .residence,
            before,
            "{case}"
        );
        assert!(
            backend
                .store
                .runner_head_binding(agent_id)
                .unwrap()
                .is_none(),
            "{case}"
        );
    }
    assert_eq!(backend.compositions.load(Ordering::SeqCst), 0);
    assert_eq!(backend.syncs.load(Ordering::SeqCst), 0);
    for case in ["retry", "after_owner_retry"] {
        for kind in ["request", "reply"] {
            assert_eq!(
                sample_bytes(&format!("session.import.{case}.{kind}.json")),
                sample_bytes(&format!("session.import.success.{kind}.json"))
            );
        }
    }
}

#[tokio::test]
async fn broca_head_import_sample_first_send_and_retry_keep_plan_and_receipts() {
    let (runtime, backend, params, _dir) = fixture();
    let agent_id = params["agent_id"].as_str().unwrap();
    let scope = backend.store.resolve_head_scope("ses_synthetic").unwrap();
    for case in ["session.import.success", "session.install_view.success"] {
        let wire = sample_json(&format!("{case}.request.json"));
        let method = wire["method"].as_str().unwrap();
        let port = HistoryRunner {
            calls: Default::default(),
            reply: sample_reply(method, &format!("{case}.reply.json")),
        };
        runtime
            .runner_head_history_using(operator_request(&params, &wire), method, Some(&port))
            .await
            .unwrap();
    }
    let agent = backend.store.get_agent_row(agent_id).unwrap().unwrap();
    let old = agent.residence.unwrap();
    let destination = AgentResidence {
        machine_id: old.machine_id.clone(),
        harness: ResidenceHarness::Broca,
        address_json: json!({"project_root":params["project_root"], "session":"ses_synthetic"})
            .to_string(),
        epoch: old.epoch + 1,
        state: ResidenceState::Live,
    };
    backend
        .store
        .set_runner_head_residence(agent_id, Some(&old), &destination, 4)
        .unwrap();
    let started = runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    assert_eq!(started["session"], "ses_synthetic");
    assert_eq!(started["awaiting_first_send"], true);
    let mut replacement = params.clone();
    replacement["model"]["variant"] = json!("low");
    let refusal = runtime.runner_head_start_using(replacement, &backend).await.unwrap_err();
    assert_eq!(refusal.code, "runner_head_already_bound");
    assert!(backend.calls.lock().unwrap().is_empty());
    let bound_scope = backend.store.resolve_head_scope("ses_synthetic").unwrap();
    assert_eq!(bound_scope.agent_id, scope.agent_id);
    assert_eq!(bound_scope.scope_ref, scope.scope_ref);
    let selector = crate::outbound_scope::core_scope_selector(
        &bound_scope.scope_ref,
        bound_scope.scope_epoch,
        &bound_scope.attributes,
        "broca",
    )
    .unwrap();
    assert_eq!(
        selector,
        subc_client_rs::ScopeSelector::new(
            subc_protocol::Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into()
            },
            bound_scope.scope_ref,
            Some(bound_scope.scope_epoch)
        )
    );

    let current_send = |name: &str| {
        // Keep the published capture unchanged. Only the plan's admission stamp
        // differs when the same synthetic import runs on a current head.
        let mut sample = sample_json(name);
        assert_eq!(sample["params"]["plan"]["system_text_items"], json!([]));
        sample["params"]["plan"]["system_text_items"] = json!([
            {"provider":prefrontal_core::MODULE_ID,"params":{"options":{}}}
        ]);
        sample
    };
    let wire = current_send("session.send.first_owner.request.json");
    // Use Broca's synthetic plan to check how send parameters are formed without
    // depending on provider setup.
    // The start path above still has to reuse the imported session without sending.
    let mut binding = backend
        .store
        .runner_head_binding(agent_id)
        .unwrap()
        .unwrap();
    binding.plan = wire["params"]["plan"].clone();
    binding.model = binding.plan["model"].clone();
    binding.plan_identity = "captured-import-plan".into();
    let binding = backend
        .store
        .record_runner_head_plan_mode(&binding, false, 5)
        .unwrap();
    backend
        .store
        .await_typed_runner_head_first_send(&binding, 6)
        .unwrap();
    let mut send = wire["params"].clone();
    send.as_object_mut().unwrap().remove("plan");
    send["model"] = binding.model.clone();
    // Advertise head selection, but omit optional head cache and session class
    // capabilities so the send can be compared with the minimal sample body.
    let describe = json!({"capabilities":["head_selection"]});
    for case in ["session.send.first_owner", "session.send.retry"] {
        let port = HistoryRunner {
            calls: Default::default(),
            reply: sample_reply(OP_SESSION_SEND, &format!("{case}.reply.json")),
        };
        let result = runtime
            .runner_head_send_using(agent_id, send.clone(), &port, &describe)
            .await
            .unwrap();
        assert_eq!(
            result,
            sample_json(&format!("{case}.reply.json"))["result"],
            "{case}"
        );
        let calls = port.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let body = crate::message_marks::wire_body(&calls[0].0, calls[0].1.clone()).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            current_send(&format!("{case}.request.json")),
            "{case}"
        );
        send["prompt"] = json!("Changed caller text must not change the recorded first send");
    }
    let binding = backend.store.runner_head_binding(agent_id).unwrap().unwrap();
    let state = backend.store.typed_runner_head_first_send(&binding).unwrap();
    let saved_id = state.as_ref().unwrap().send_id.as_deref().unwrap();
    let saved = backend.store.replay_typed_runner_head_first_send(&binding, saved_id).unwrap().unwrap();
    let recorded =
        crate::message_marks::wire_body(OP_SESSION_SEND, saved.clone()).unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&recorded).unwrap(), wire);
    assert!(backend
        .store
        .runner_head_binding(agent_id)
        .unwrap()
        .unwrap()
        .adopted_at_ms
        .is_some());
    let without_plan = sample_json("session.send.without_plan.request.json");
    assert!(without_plan["params"].get("plan").is_none());
    assert!(saved.get("plan").is_some());
    for case in ["session.send.without_plan", "session.send.non_owner"] {
        let expected = sample_json(&format!("{case}.error.json"));
        let port = HistoryRunner {
            calls: Default::default(),
            reply: sample_reply(OP_SESSION_SEND, &format!("{case}.error.json")),
        };
        let error = runtime
            .runner_head_send_using(agent_id, send.clone(), &port, &describe)
            .await
            .unwrap_err();
        assert_eq!(serde_json::to_value(error).unwrap(), expected, "{case}");
    }
    let port = HistoryRunner {
        calls: Default::default(),
        reply: sample_reply(
            "session.import",
            "session.import.after_owner_retry.reply.json",
        ),
    };
    let import = sample_json("session.import.after_owner_retry.request.json");
    let result = runtime
        .runner_head_history_using(
            operator_request(&params, &import),
            "session.import",
            Some(&port),
        )
        .await
        .unwrap();
    assert_eq!(
        result,
        sample_json("session.import.success.reply.json")["result"]
    );
    assert_eq!(
        backend.store.typed_runner_head_first_send(&binding).unwrap(),
        state
    );
}

#[test]
fn broca_head_import_sample_move_ids_match_both_read_surfaces() {
    let imported = sample_reply("session.import", "session.import.success.reply.json").unwrap();
    let read = sample_reply("session.read", "session.read.imported.reply.json").unwrap();
    let entries = sample_json("session.entries.imported.reply.json");
    let messages = read["messages"].as_array().unwrap();
    let entries = entries["entries"].as_array().unwrap();
    assert_eq!(messages.len(), 8);
    assert_eq!(entries.len(), 8);
    let mut matched = 0;
    for row in imported["moves"]["rows"].as_array().unwrap() {
        let Some(ordinal) = row["entry"].as_u64() else {
            continue;
        };
        for rows in [messages, entries] {
            let entry = rows
                .iter()
                .find(|entry| entry["ordinal"] == ordinal)
                .unwrap();
            assert_eq!(entry["mid"], row["mid"], "ordinal {ordinal}");
        }
        if row["added"] == true {
            assert!(row["mid"].as_str().unwrap().starts_with('g'));
        } else {
            assert!(row["mid"].as_str().unwrap().starts_with("msg_"));
        }
        matched += 1;
    }
    assert_eq!(matched, 8);
}
