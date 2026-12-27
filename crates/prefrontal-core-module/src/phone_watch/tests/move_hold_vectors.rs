use super::*;

pub(super) fn dnd_deadlines(value: &mut Value, deadlines: &[i64]) {
    match value {
        Value::Object(object) => {
            for (key, value) in object.iter_mut() {
                if matches!(
                    key.as_str(),
                    "until_ms" | "dnd_until_ms" | "replaced_until_ms"
                ) {
                    if let Some(index) = deadlines.iter().position(|at| Some(*at) == value.as_i64())
                    {
                        *value = json!(PLACEHOLDER_TIME + (index as i64 + 1) * 60_000);
                    }
                } else {
                    dnd_deadlines(value, deadlines);
                }
            }
        }
        Value::Array(rows) => rows
            .iter_mut()
            .for_each(|row| dnd_deadlines(row, deadlines)),
        _ => {}
    }
}

fn sleep_vector(file: &str, method: &str, params: Value, result: Value, deadlines: &[i64]) {
    dnd_vector(
        file,
        json!({"request":{"method":method,"params":params},"result":result}),
        deadlines,
        "DND_PHONE_WRITE_SLEEP_VECTORS",
        "DND_PHONE_SLEEP_VECTOR_DIR",
    );
}

fn dnd_vector(file: &str, mut captured: Value, deadlines: &[i64], write_var: &str, dir_var: &str) {
    if captured["request"]["method"] == "fleet.status" {
        captured["result"]["token"] = json!("opaque-view-token");
    }
    placeholders(&mut captured);
    dnd_deadlines(&mut captured, deadlines);
    counters_neutral(&mut captured);
    let mut root =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-dnd-v1");
    let bytes = format!("{}\n", serde_json::to_string(&captured).unwrap()).into_bytes();
    if std::env::var(write_var).as_deref() == Ok("1") {
        if let Some(output) = std::env::var_os(dir_var) {
            root = PathBuf::from(output);
            std::fs::create_dir_all(&root).unwrap();
        }
        std::fs::write(root.join(file), &bytes).unwrap();
    }
    let path = root.join(file);
    assert_eq!(
        std::fs::read(&path).unwrap(),
        bytes,
        "{file} drifted from the handler"
    );
}

#[tokio::test]
async fn sleep_phone_handler_and_fleet_watch_vectors() {
    use prefrontal_core_store::inbox::{DndLayerKey, MoveHoldOwner};
    use subc_client_rs::test_support::OperatorAnswer;

    let (handler, head) = session_state_fixture("opencode", true).await;
    let served = handler.clone();
    let module = ModuleHarness::start(
        |handle| {
            assert!(served.inner.confirm_handle.set(handle).is_ok());
            served
        },
        (0..4).map(|_| OperatorAnswer::Confirmed),
    )
    .await;
    let mut rig = Rig {
        handler,
        root: head.route_origin_path,
        module,
        buffered: Default::default(),
    };
    let placement: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    rig.state()
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    let phone = rig.phone(189).await;
    let mut app_bind = RouteBindRequest::new(
        RouteHandle::detached(190, 1),
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        BindIdentity::new("alfonso-desktop", "desktop-hold"),
    )
    .with_principal(Principal::Direct);
    app_bind.peer.operator_app = Some(subc_protocol::peer::OperatorApp::new("alfonso-desktop", 42));
    let app = rig.module.bind_route(app_bind).await;
    let other_app = rig
        .module
        .bind_route(
            crate::operator_app_authority::desktop_bind_request(
                192,
                "alfonso-desktop",
                "other-app",
            )
            .with_peer(subc_protocol::peer::RouteBindPeer::new().with_operator_app(
                Some(subc_protocol::peer::OperatorApp::new("another-app", 42)),
            )),
        )
        .await;
    let terminal = rig
        .bind(
            191,
            "alfonso",
            "operator-runner-hold",
            Principal::Direct,
            None,
        )
        .await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let first = rig.next(phone, corr).await.notice();
    assert_eq!(first["kind"], "resync");
    let agent = first["agents"][0]["agentId"].as_str().unwrap();
    let scope = json!({"kind":"agent_move","agent_id":agent});
    let deadline = now_ms() + 60_000;
    let timed = json!({"scope":scope,"until_ms":deadline});
    let scope_only = json!({"scope":scope});
    for route in [terminal, other_app] {
        assert_eq!(
            rig.read(route, "dnd.set", scope_only.clone())
                .await
                .unwrap_err(),
            "person_route_required"
        );
        for scope in [
            json!({"kind":"fleet"}),
            json!({"kind":"agent","agent_id":agent}),
        ] {
            assert_eq!(
                rig.read(route, "dnd.set", json!({"scope":scope,"until_ms":deadline}))
                    .await
                    .unwrap_err(),
                "operator_carrier_required"
            );
            assert_eq!(
                rig.read(route, "dnd.clear", json!({"scope":scope}))
                    .await
                    .unwrap_err(),
                "operator_carrier_required"
            );
        }
    }
    assert_eq!(
        rig.read(app, "dnd.set", json!({"scope":scope,"until_ms":1}))
            .await
            .unwrap_err(),
        "until_not_in_future"
    );
    assert_eq!(
        rig.read(
            app,
            "dnd.set",
            json!({"scope":{"kind":"agent_move","agent_id":"missing"}})
        )
        .await
        .unwrap_err(),
        "unknown_head"
    );
    let person = json!([{"claim":"person"}]);
    let both = json!([{"claim":"person"},{"claim":"restart","until_ms":deadline}]);
    for (name, route, method, params, held_by) in [
        (
            "person-hold",
            app,
            "dnd.set",
            scope_only.clone(),
            person.clone(),
        ),
        ("restart-hold", terminal, "dnd.set", timed.clone(), both),
        (
            "restart-clear",
            terminal,
            "dnd.clear",
            scope_only.clone(),
            person,
        ),
        (
            "person-clear",
            app,
            "dnd.clear",
            scope_only.clone(),
            json!([]),
        ),
    ] {
        let held = held_by != json!([]);
        let result = rig.read(route, method, params.clone()).await.unwrap();
        let expected = if method == "dnd.set" {
            json!({"ok":true,"replaced_until_ms":null,"held":held,"held_by":held_by})
        } else {
            json!({"ok":true,"cleared":true,"held":held,"held_by":held_by})
        };
        assert_eq!(result, expected);
        sleep_vector(&format!("{name}.json"), method, params, result, &[deadline]);
        let layers = if held {
            json!([{"layer":"move_hold","held_by":held_by}])
        } else {
            Value::Null
        };
        let patch = rig.next(phone, corr).await.notice();
        assert_eq!(
            patch["agents"],
            json!([{"agentId":agent,"dnd_layers":layers}])
        );
        let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
        assert_eq!(full["agents"][0]["dnd_layers"], layers);
        assert!(full["agents"][0].get("dnd_until_ms").is_none());
        assert_eq!(full["agents"][0].get("dnd_layers").is_some(), held);
        sleep_vector(
            &format!("fleet-{name}.json"),
            "fleet.status",
            json!({}),
            full,
            &[deadline],
        );
    }
    rig.cancel(phone, corr).await;

    rig.read(phone, "dnd.set", scope_only.clone())
        .await
        .unwrap();
    let result = rig
        .read(terminal, "dnd.clear", scope_only.clone())
        .await
        .unwrap();
    assert_eq!(
        result,
        json!({"ok":true,"cleared":false,"held":true,"held_by":[{"claim":"person"}]})
    );
    sleep_vector(
        "restart-clear-no-claim.json",
        "dnd.clear",
        scope_only.clone(),
        result,
        &[],
    );

    rig.state()
        .store
        .inbox_dnd_set_for(
            &DndLayerKey::MoveHold(agent.to_owned()),
            None,
            now_ms(),
            MoveHoldOwner::Move,
        )
        .unwrap()
        .unwrap();
    let all = rig.read(terminal, "dnd.set", timed).await.unwrap();
    assert_eq!(
        all["held_by"],
        json!([{"claim":"person"},{"claim":"restart","until_ms":deadline},{"claim":"move"}])
    );
    let result = rig
        .read(app, "dnd.clear", scope_only.clone())
        .await
        .unwrap();
    assert_eq!(
        result,
        json!({"ok":true,"cleared":true,"held":true,"held_by":[{"claim":"move"}]})
    );
    sleep_vector(
        "person-wake-move-remains.json",
        "dnd.clear",
        scope_only.clone(),
        result,
        &[],
    );
    assert_eq!(rig.module.confirm_requests().count(), 4);
    for (_, request) in rig.module.confirm_requests() {
        assert_eq!(
            (request.route_channel, request.route_epoch),
            (terminal.channel, terminal.epoch)
        );
    }

    let store = rig.state().store.clone();
    store
        .inbox_dnd_clear_for(
            &DndLayerKey::MoveHold(agent.into()),
            now_ms(),
            MoveHoldOwner::Move,
        )
        .unwrap();
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    store
        .observe_computer_replacement(
            prefrontal_core_store::replaced_computer::Replacement {
                id: "10".repeat(16),
                by: Some("Studio".into()),
                at_ms: now_ms(),
                state: prefrontal_core_store::replaced_computer::ReplacementState::Replaced,
            },
            now_ms(),
        )
        .unwrap();
    let patch = rig.next(phone, corr).await.notice();
    rig.cancel(phone, corr).await;
    sleep_vector(
        "watch-replaced.json",
        "fleet.status_watch",
        json!({}),
        json!({"agents":patch["agents"]}),
        &[],
    );
    let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    sleep_vector("fleet-replaced.json", "fleet.status", json!({}), full, &[]);
    let set = rig.read(app, "dnd.set", scope_only.clone()).await.unwrap();
    sleep_vector(
        "replaced-set-person.json",
        "dnd.set",
        scope_only.clone(),
        set,
        &[],
    );
    let clear = rig
        .read(app, "dnd.clear", scope_only.clone())
        .await
        .unwrap();
    sleep_vector(
        "replaced-clear-person.json",
        "dnd.clear",
        scope_only,
        clear,
        &[],
    );
}

#[tokio::test]
async fn dnd_user_layers_can_be_held_until_cleared_on_person_routes() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path).await;
    let placement: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    rig.state()
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    let phone = rig.phone(189).await;
    let desktop = rig.desktop(190).await;
    let terminal = rig
        .bind(
            191,
            "alfonso",
            "operator-runner-dnd",
            Principal::Direct,
            None,
        )
        .await;

    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let first = rig.next(phone, corr).await.notice();
    let agent = first["agents"][0]["agentId"].as_str().unwrap();
    let fleet = json!({"scope":{"kind":"fleet"}});
    let per_agent = json!({"scope":{"kind":"agent","agent_id":agent}});
    let deadline = now_ms() + 60_000;
    rig.read(
        phone,
        "dnd.set",
        json!({"scope":fleet["scope"],"until_ms":deadline}),
    )
    .await
    .unwrap();
    let timed_fleet = rig.next(phone, corr).await.notice();
    assert_eq!(timed_fleet["agents"][0]["dnd_until_ms"], deadline);

    let result = rig.read(desktop, "dnd.set", per_agent.clone()).await;
    assert_eq!(result, Ok(json!({"ok":true,"replaced_until_ms":null})));
    user_dnd_vector(
        "set-agent-indefinite.json",
        "dnd.set",
        per_agent.clone(),
        result.unwrap(),
        &[],
    );
    let patch = rig.next(phone, corr).await.notice();
    assert_eq!(
        patch["agents"],
        json!([{"agentId":agent,"dnd_until_ms":null,"dnd_layers":[
            {"layer":"user_fleet","until_ms":deadline}, {"layer":"user_agent"}
        ]}])
    );

    let result = rig.read(phone, "dnd.set", fleet.clone()).await.unwrap();
    assert_eq!(result, json!({"ok":true,"replaced_until_ms":deadline}));
    user_dnd_vector(
        "set-fleet-indefinite.json",
        "dnd.set",
        fleet.clone(),
        result,
        &[deadline],
    );
    let layers = json!([{"layer":"user_fleet"}, {"layer":"user_agent"}]);
    let patch = rig.next(phone, corr).await.notice();
    assert_eq!(
        patch["agents"],
        json!([{"agentId":agent,"dnd_layers":layers}])
    );
    let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(full["agents"][0]["dnd_layers"], layers);
    assert!(full["agents"][0].get("dnd_until_ms").is_none());
    user_dnd_vector(
        "fleet-user-layers-indefinite.json",
        "fleet.status",
        json!({}),
        full,
        &[],
    );

    assert_eq!(
        rig.read(terminal, "dnd.set", per_agent.clone()).await,
        Err("person_route_required".into())
    );
    let refused = rig.send(terminal, "dnd.set", fleet.clone()).await;
    let frame = rig
        .next_frame_within(terminal, refused, FRAME_WAIT)
        .await
        .unwrap();
    assert_eq!(frame.header.ty, FrameType::Error);
    let reply: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(reply["code"], "person_route_required");
    dnd_vector(
        "refused-user-dnd-person-route-required.json",
        json!({"request":{"method":"dnd.set","params":fleet},"frame":"error","reply":reply}),
        &[],
        "DND_PHONE_WRITE_USER_VECTORS",
        "DND_PHONE_USER_VECTOR_DIR",
    );
    assert_eq!(
        rig.read(
            phone,
            "dnd.set",
            json!({"scope":fleet["scope"],"until_ms":null})
        )
        .await,
        Err("invalid_request".into())
    );

    assert_eq!(
        rig.read(desktop, "dnd.clear", per_agent).await.unwrap(),
        json!({"ok":true,"cleared":true})
    );
    let patch = rig.next(phone, corr).await.notice();
    assert_eq!(
        patch["agents"],
        json!([{"agentId":agent,"dnd_layers":[{"layer":"user_fleet"}]}])
    );
    let result = rig.read(phone, "dnd.clear", fleet.clone()).await.unwrap();
    assert_eq!(result, json!({"ok":true,"cleared":true}));
    user_dnd_vector(
        "clear-fleet-indefinite.json",
        "dnd.clear",
        fleet,
        result,
        &[],
    );
    let patch = rig.next(phone, corr).await.notice();
    assert_eq!(
        patch["agents"],
        json!([{"agentId":agent,"dnd_layers":null}])
    );
    let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert!(full["agents"][0].get("dnd_until_ms").is_none());
    assert!(full["agents"][0].get("dnd_layers").is_none());
    rig.cancel(phone, corr).await;
}

fn user_dnd_vector(file: &str, method: &str, params: Value, result: Value, deadlines: &[i64]) {
    dnd_vector(
        file,
        json!({"request":{"method":method,"params":params},"result":result}),
        deadlines,
        "DND_PHONE_WRITE_USER_VECTORS",
        "DND_PHONE_USER_VECTOR_DIR",
    );
}
