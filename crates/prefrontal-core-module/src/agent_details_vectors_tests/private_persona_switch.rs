use super::*;

pub(super) async fn record(
    module: &mut ModuleHarness,
    desktop: RouteHandle,
    store: &AlfonsoCoreStore,
    vectors: &mut BTreeMap<String, Value>,
    agent: &str,
) {
    const SET: &str = "agent.set_persona";
    const NAME: &str = "local:persona-switch-notes";
    let first = request_op(module, desktop, "persona.save", json!({
        "request_key":"switch-notes-create", "slug":"switch-notes", "title":"Switch Notes",
        "summary":"Keep notes.", "prompt":"Write short notes.", "capabilities":[], "skills":[], "flows":[], "options":[]
    })).await;
    let digest_a = first["result"]["digest"]
        .as_str()
        .unwrap_or_else(|| panic!("{first}"));
    let read = request_op(module, desktop, "persona.read", json!({"digest":digest_a})).await;
    let draft = &read["result"];
    let second = request_op(module, desktop, "persona.save", json!({
        "request_key":"switch-notes-edit", "digest":digest_a, "title":draft["title"], "summary":draft["summary"],
        "prompt":"Write detailed notes.", "body":draft["body"], "requires":draft["requires"],
    })).await;
    let digest_b = second["result"]["digest"]
        .as_str()
        .unwrap_or_else(|| panic!("{second}"));

    for (sample, apply, selector, digest) in [
        (
            "set-private-now.json",
            "now",
            json!({"package":NAME,"version":digest_a}),
            digest_a,
        ),
        (
            "set-private-next-refresh.json",
            "next_refresh",
            json!({"package":NAME}),
            digest_b,
        ),
    ] {
        let reply = capture_persona_op(
            module,
            desktop,
            vectors,
            sample,
            SET,
            json!({
                "agent_id":agent, "apply":apply, "persona":selector,
            }),
        )
        .await;
        assert_eq!(
            reply["result"],
            json!({"agent_id":agent,"persona":{"package":NAME,"version":digest},"plan_sent":false})
        );
        assert_eq!(
            store.agent_local_persona(agent).unwrap().unwrap().digest,
            digest
        );
        let row = store.agent_configuration(agent).unwrap().unwrap();
        assert_eq!(row.persona_id, NAME);
        assert!(row.persona_incarnation.is_none());
    }

    let list = capture_persona_op(
        module,
        desktop,
        vectors,
        "choices-private-versions.json",
        prefrontal_core_module::agent_persona::CHOICES_OP,
        json!({"agentId":agent}),
    )
    .await;
    let versions: Vec<_> = list["result"]["choices"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|choice| choice["id"] == NAME)
        .map(|choice| {
            assert_eq!(choice["title"], "Switch Notes");
            assert_eq!(choice["description"], "Keep notes.");
            (
                choice["selector"]["version"].as_str().unwrap(),
                &choice["latest"],
            )
        })
        .collect();
    assert_eq!(versions.len(), 2, "{list}");
    assert!(versions.contains(&(digest_a, &json!(false))), "{list}");
    assert!(versions.contains(&(digest_b, &json!(true))), "{list}");
    let details = capture_persona_op(
        module,
        desktop,
        vectors,
        "details-private.json",
        "agent.details",
        json!({"agentId":agent}),
    )
    .await;
    assert_eq!(
        details["result"]["persona"],
        json!({"id":NAME,"title":"Switch Notes","source":{"kind":"local","digest":digest_b}})
    );

    let before = store.catalog_plan_inputs(agent).unwrap();
    let missing = capture_persona_op(module, desktop, vectors, "refused-private-digest.json", SET, json!({
        "agent_id":agent, "apply":"now", "persona":{"package":"local:persona-someone-else","version":digest_a},
    })).await;
    assert_eq!(missing["code"], "private_persona_missing");
    assert_eq!(missing["detail"]["digest"], digest_a);
    assert_eq!(
        missing["detail"]["causes"][0]["code"],
        "persona_not_installed"
    );
    assert_eq!(store.catalog_plan_inputs(agent).unwrap(), before);

    let cleared = request_op(
        module,
        desktop,
        SET,
        json!({"agent_id":agent,"persona":null}),
    )
    .await;
    assert_eq!(cleared["result"]["persona"], Value::Null);
    assert!(!store.agent_has_local_persona(agent).unwrap());
    assert_eq!(
        store
            .agent_configuration(agent)
            .unwrap()
            .unwrap()
            .persona_id,
        prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA
    );
}
