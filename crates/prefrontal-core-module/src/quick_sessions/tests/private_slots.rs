use super::*;
use prefrontal_core_module::{
    persona_authoring::{DELETE as DELETE_PERSONA, READ, SAVE},
    persona_selection_test_support::{
        catalog_fixture, package_pin, private_parent_flow_pins, INHERITED_FLOW,
        PRIVATE_DEP_VERSION, PRIVATE_PARENT,
    },
};

fn draft(slug: &str, prompt: &str) -> Value {
    json!({"request_key":slug,"slug":slug,"title":slug,"summary":"Private quick-session fixture",
        "prompt":prompt,"capabilities":[],"skills":[],"flows":[],"options":[]})
}

fn slot(saved: &Value) -> String {
    format!(
        "{}@{}",
        saved["name"].as_str().unwrap(),
        saved["digest"].as_str().unwrap()
    )
}

fn request(name: &str, key: &str) -> Value {
    let mut request = open(name);
    request["request_key"] = json!(key);
    request
}

fn slots(name: &str) -> Value {
    json!({"personas":[name, SESSION_CHAT, SESSION_CODE]})
}

fn candidate<'a>(reply: &'a Value, name: &str) -> &'a Value {
    reply["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["persona"] == name)
        .unwrap_or_else(|| panic!("candidate {name} missing: {reply}"))
}

fn catalog_persona(root: &Path, name: &str, body: Value, direct: bool) -> Value {
    package_pin(
        root,
        json!({
            "schema":"ck-package/v1", "name":name, "version":"1.0.0", "kind":"persona",
            "summary":"Baseless persona fixture", "license":"MIT", "source":"https://example.test/",
            "requires":{"capabilities":[],"packages":{}}, "body":body,
        }),
        None,
        "Reply directly.\n",
        direct,
    )
}

#[tokio::test]
async fn quick_sessions_private_edits_freeze_bound_revision_without_head_tools() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = catalog_fixture(&state.manager, &root);
    let source = "@example/persona-with-reply";
    let mut pins = catalog_pins(&root);
    pins.push(catalog_persona(
        &root,
        source,
        json!({
            "prompt":"PROMPT.md", "capabilities":[], "skills":[], "flows":[],
            "options":[{"id":"reply","title":"Reply","default":"interactive","values":[
                {"id":"interactive","title":"Interactive","message_tool":"say"},
                {"id":"end_of_turn","title":"End of turn","message_tool":"notify"}
            ]}],
        }),
        false,
    ));
    catalog.publish(3, &pins).await;
    let dispatch = |method, params| state.manager.dispatch_persona_authoring(method, params);
    let a = dispatch(
        SAVE,
        json!({"request_key":"fork-reply","slug":"fork-reply",
        "from":{"name":source,"version":"1.0.0"}}),
    )
    .unwrap();
    let a_name = slot(&a);
    let fixture = Fixture::default();
    let service = service(&state);
    let catalog_ref = Some(catalog.consumer.as_ref());
    assert_eq!(
        service
            .set_personas(slots(source), catalog_ref)
            .unwrap_err()
            .code,
        "persona_not_installed"
    );
    service.set_personas(slots(&a_name), catalog_ref).unwrap();
    let opened = service
        .open(request(&a_name, "private-a"), &fixture, catalog_ref)
        .await
        .unwrap();
    assert_eq!(opened["session"]["persona_version"], a["digest"]);
    let read = dispatch(READ, json!({"digest":a["digest"]})).unwrap();
    let mut edit = json!({"request_key":"edit-reply","digest":a["digest"],"title":read["title"],
        "summary":read["summary"],"prompt":"Short replies only.","requires":read["requires"],"body":read["body"]});
    edit["body"]["capabilities"] = json!([
        {"capability":"prefrontal:board/v1","need":"optional","delivery":"direct"},
        {"capability":"code.read/v1","need":"optional","delivery":"pinned"}
    ]);
    let b = dispatch(SAVE, edit).unwrap();
    let read_slots = service.personas(json!({}), catalog_ref).unwrap();
    assert_eq!(read_slots["slots"][0]["persona"], slot(&b));
    assert_eq!(read_slots["slots"][0]["state"], "ready");
    let b_name = read_slots["slots"][0]["persona"].as_str().unwrap();
    let opened = service
        .open(request(b_name, "private-b"), &fixture, catalog_ref)
        .await
        .unwrap();
    assert_eq!(opened["session"]["persona_version"], b["digest"]);

    let render = |id| {
        let row = state.store.quick_session(id).unwrap().unwrap();
        text::render(
            &row,
            &json!({"system_text":{"preset":"session","params":{}}}),
            None,
        )
        .unwrap()["system_text"]["text"]
            .clone()
    };
    assert_eq!(render("qs_private-b"), "Short replies only.");
    let row_a = state.store.quick_session("qs_private-a").unwrap().unwrap();
    let a_plan = fixture.prepare(&row_a, &[]).await.unwrap();
    let a_text = render("qs_private-a");
    assert_eq!(a_text.as_str().unwrap().trim_end(), "Reply directly.");
    dispatch(
        DELETE_PERSONA,
        json!({"request_key":"delete-reply-a","digest":a["digest"]}),
    )
    .unwrap();
    let row_a = state.store.quick_session("qs_private-a").unwrap().unwrap();
    assert_eq!(fixture.prepare(&row_a, &[]).await.unwrap(), a_plan);
    assert_eq!(render("qs_private-a"), a_text);
    // Frozen private revisions own their templates; they aren't catalog blob references.
    assert!(state.store.quick_session_catalog_pins().unwrap().is_empty());
}

#[tokio::test]
async fn quick_sessions_private_inherited_flow_disappears_and_returns_without_repointing_slot() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = catalog_fixture(&state.manager, &root);
    let [parent, flow] = private_parent_flow_pins(&root);
    let mut pins = catalog_pins(&root);
    pins.push(parent);
    pins.push(flow.clone());
    catalog.publish(3, &pins).await;
    let mut input = draft("inherited-flow", "My private instructions.");
    input["extends"] = json!(PRIVATE_PARENT);
    let saved = state
        .manager
        .dispatch_persona_authoring(SAVE, input)
        .unwrap();
    let name = slot(&saved);
    let service = service(&state);
    let catalog_ref = Some(catalog.consumer.as_ref());
    let fixture = Fixture::default();

    let ready = service.set_personas(slots(&name), catalog_ref).unwrap();
    assert_eq!(ready["slots"][0]["version"], saved["digest"]);
    assert_eq!(ready["slots"][0]["state"], "ready");
    assert_eq!(
        candidate(&service.personas(json!({}), catalog_ref).unwrap(), &name)["eligible"],
        true
    );
    service
        .open(request(&name, "flow-installed"), &fixture, catalog_ref)
        .await
        .unwrap();

    pins.pop();
    catalog.publish(4, &pins).await;
    let attempt = service
        .set_personas(
            json!({"personas":[SESSION_CODE, &name, SESSION_WEB]}),
            catalog_ref,
        )
        .unwrap_err();
    assert_eq!(attempt.code, "persona_dependency_missing");
    assert_eq!(
        attempt.detail,
        Some(json!({"slot":1,"package":INHERITED_FLOW,"version":PRIVATE_DEP_VERSION}))
    );
    assert_eq!(
        state.store.quick_session_personas().unwrap().unwrap(),
        [name.clone(), SESSION_CHAT.into(), SESSION_CODE.into()]
    );
    let read = service.personas(json!({}), catalog_ref).unwrap();
    assert_eq!(read["slots"][0]["persona"], name);
    assert_eq!(read["slots"][0]["state"], "unsupported");
    let entry = candidate(&read, &name);
    assert_eq!(entry["eligible"], false);
    assert_eq!(
        entry["reason"],
        json!({"code":"persona_dependency_missing","package":INHERITED_FLOW,"version":PRIVATE_DEP_VERSION})
    );
    let unable_to_open = service
        .open(request(&name, "flow-removed"), &fixture, catalog_ref)
        .await
        .unwrap_err();
    assert_eq!(unable_to_open.code, "persona_dependency_missing");
    assert_eq!(
        unable_to_open.detail,
        Some(json!({"package":INHERITED_FLOW,"version":PRIVATE_DEP_VERSION}))
    );

    pins.push(flow);
    catalog.publish(5, &pins).await;
    let repaired = service.personas(json!({}), catalog_ref).unwrap();
    assert_eq!(repaired["slots"], ready["slots"]);
    service
        .open(request(&name, "flow-reinstalled"), &fixture, catalog_ref)
        .await
        .unwrap();
}

#[tokio::test]
async fn quick_sessions_checks_head_chains_and_declarations_before_delivery() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = catalog_fixture(&state.manager, &root);
    let base = "@cortexkit/persona-base";
    let unknown = "@example/persona-unknown-head-tool";
    let pinned = "@example/persona-with-pinned";
    let optional = "@example/persona-optional";
    let mut pins = catalog_pins(&root);
    pins.iter_mut().find(|pin| pin["name"] == base).unwrap()["root"] = json!(true);
    for (name, capabilities) in [
        (
            unknown,
            json!([
                {"capability":"prefrontal:unknown/v1","need":"recommended","delivery":"direct"},
                {"capability":"code.read/v1","need":"recommended","delivery":"pinned"},
            ]),
        ),
        (
            pinned,
            json!([{"capability":"code.read/v1","need":"recommended","delivery":"pinned"}]),
        ),
        (
            optional,
            json!([{"capability":"code.read/v1","need":"optional","delivery":"search"}]),
        ),
    ] {
        pins.push(catalog_persona(
            &root,
            name,
            json!({
                "prompt":"PROMPT.md", "capabilities":capabilities,"flows":[],"skills":[],
            }),
            true,
        ));
    }
    catalog.publish(3, &pins).await;
    let dispatch = |method, params| state.manager.dispatch_persona_authoring(method, params);
    let fork = dispatch(
        SAVE,
        json!({"request_key":"fork-base", "slug":"fork-base",
        "from":{"name":base,"version":"1.0.0"}}),
    )
    .unwrap();
    let mut builtin = draft("builtin", "Built on base.");
    builtin["extends"] = json!("base");
    let builtin = dispatch(SAVE, builtin).unwrap();
    let mut mandatory = draft("mandatory", "Non-optional tools.");
    mandatory["capabilities"] = json!([
        {"capability":"prefrontal:ask/v1","need":"mandatory"},
        {"capability":"code.read/v1","need":"recommended","delivery":"pinned"},
    ]);
    let mandatory = dispatch(SAVE, mandatory).unwrap();
    let catalog_ref = Some(catalog.consumer.as_ref());
    let service = service(&state);
    let baseline = service.set_personas(slots(optional), catalog_ref).unwrap();
    let read = service.personas(json!({}), catalog_ref).unwrap();
    let candidate_codes = [
        (unknown, json!({"code":"not_a_session_persona"})),
        (
            pinned,
            json!({"code":"session_delivery_unsupported","capability":"code.read/v1"}),
        ),
    ];
    for (name, reason) in candidate_codes {
        let row = candidate(&read, name);
        assert_eq!(row["eligible"], false);
        assert_eq!(row["reason"], reason);
    }
    let builtin = slot(&builtin);
    for name in [base, ALFONSO, &builtin, SESSION_ROOT] {
        assert!(read["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["persona"] != name));
    }
    let fixture = Fixture::default();
    for (index, name) in [
        base,
        ALFONSO,
        &slot(&fork),
        &builtin,
        unknown,
        &slot(&mandatory),
    ]
    .into_iter()
    .enumerate()
    {
        let refusal = service.set_personas(slots(name), catalog_ref).unwrap_err();
        assert_eq!(refusal.code, "not_a_session_persona", "{name}");
        assert_eq!(refusal.detail, Some(json!({"slot":0})), "{name}");
        let refused = service
            .open(
                request(name, &format!("head-chain-{index}")),
                &fixture,
                catalog_ref,
            )
            .await
            .unwrap_err();
        assert_eq!(refused.code, "not_a_session_persona", "{name}");
    }
    assert_eq!(
        service
            .set_personas(slots(pinned), catalog_ref)
            .unwrap_err()
            .detail,
        Some(json!({"slot":0,"capability":"code.read/v1"}))
    );
    assert_eq!(
        service.personas(json!({}), catalog_ref).unwrap()["slots"],
        baseline["slots"]
    );

    pins.retain(|pin| pin["name"] != base && pin["name"] != ALFONSO);
    pins.push(package_pin(
        &root,
        json!({
            "schema":"ck-package/v1", "name":base, "version":"2.0.0", "kind":"persona",
            "summary":"Newer base fixture", "license":"MIT", "source":"https://example.test/",
            "requires":{"capabilities":[],"packages":{}},
            "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":[]},
        }),
        None,
        "A newer persona-base with no capabilities.\n",
        true,
    ));
    catalog.publish(4, &pins).await;
    assert_eq!(
        service
            .set_personas(slots(base), catalog_ref)
            .unwrap_err()
            .code,
        "not_a_session_persona"
    );
}

#[test]
fn quick_sessions_slot_write_and_delete_serialize_after_private_resolution() {
    use prefrontal_core_store::local_persona::AuthoringRefusal;
    use std::{sync::mpsc, thread};

    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    let dispatch = |method, params| state.manager.dispatch_persona_authoring(method, params);
    let saved = dispatch(SAVE, draft("slot-race", "Will be used in a slot.")).unwrap();
    let name = slot(&saved);
    let digest = saved["digest"].as_str().unwrap();
    let names = [name.as_str(); 3];

    thread::scope(|scope| {
        let (resolved, wait_for_resolution) = mpsc::channel();
        let (finish, wait_to_finish) = mpsc::channel();
        let write = scope.spawn(move || {
            store
                .set_checked_quick_session_personas(names, |index, _, row| {
                    assert_eq!(row.unwrap().bytes.digest, digest);
                    if index == 0 {
                        resolved.send(()).unwrap();
                        wait_to_finish.recv_timeout(Duration::from_secs(5)).unwrap();
                    }
                    Ok::<_, ()>(())
                })
                .unwrap()
                .unwrap()
        });
        wait_for_resolution
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        let (started, wait_for_delete) = mpsc::channel();
        let (deleted, wait_for_result) = mpsc::channel();
        let delete = scope.spawn(move || {
            started.send(()).unwrap();
            let decision = store
                .delete_private_persona::<()>("race-delete", "race", Ok(digest))
                .unwrap();
            deleted.send(decision).unwrap();
        });
        wait_for_delete
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        let result_while_writer_paused = wait_for_result.recv_timeout(Duration::from_millis(100));
        finish.send(()).unwrap();
        assert!(matches!(
            result_while_writer_paused,
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        assert_eq!(write.join().unwrap().len(), 3);
        assert!(
            matches!(wait_for_result.recv_timeout(Duration::from_secs(5)).unwrap(),
            Err(AuthoringRefusal::InUse { agents, slots }) if agents.is_empty() && slots == [0, 1, 2])
        );
        delete.join().unwrap();
    });

    let removed = dispatch(SAVE, draft("deleted-first", "Unused.")).unwrap();
    dispatch(
        DELETE_PERSONA,
        json!({"request_key":"delete-first","digest":removed["digest"]}),
    )
    .unwrap();
    let service = service(&state);
    let wrong_name = format!("local:persona-wrong@{digest}");
    for (selector, digest) in [
        (slot(&removed), removed["digest"].clone()),
        (wrong_name, saved["digest"].clone()),
    ] {
        let error = service
            .set_personas(json!({"personas":[name, selector, name]}), None)
            .unwrap_err();
        assert_eq!(error.code, "private_persona_missing");
        assert_eq!(error.detail, Some(json!({"digest":digest,"slot":1})));
        assert_eq!(
            store.quick_session_personas().unwrap().unwrap(),
            names.map(str::to_owned)
        );
    }

    let missing = slot(&removed);
    store
        .set_quick_session_personas([&name, &missing, &name])
        .unwrap();
    let read = service.personas(json!({}), None).unwrap();
    assert_eq!(read["slots"][1]["persona"], missing);
    assert_eq!(read["slots"][1]["version"], removed["digest"]);
    assert_eq!(read["slots"][1]["state"], "not_installed");
}
