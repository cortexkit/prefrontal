use super::*;

fn change(level: Value) -> Value {
    json!({"kind":"autonomy","level":level})
}

pub(super) async fn capture(
    fixture: &Fixture,
    module: &mut ModuleHarness,
    desktop: RouteHandle,
    phone: RouteHandle,
    direct: RouteHandle,
    samples: &mut Samples,
    agent: &str,
    fresh: &Value,
) {
    assert!(fresh["result"].get("autonomyLevel").is_none());
    let zero = patch(agent, 0, "autonomy-set-zero", json!([change(json!(0.0))]));
    let pending = fixture.store().catalog_plan_is_pending(agent).unwrap();
    let refused = app_reads::capture(
        module,
        direct,
        &mut Samples::new(),
        "autonomy_untrusted",
        CONFIGURE,
        zero.clone(),
    )
    .await;
    assert_eq!(refused["code"], "operator_carrier_required");
    for (name, changes) in [
        ("autonomy_missing", json!([{"kind":"autonomy"}])),
        ("autonomy_string", json!([change(json!("0.4"))])),
        (
            "autonomy_old_shape",
            json!([{"kind":"autonomy","preset":"close_watch"}]),
        ),
        ("autonomy_negative", json!([change(json!(-0.001))])),
        ("autonomy_above_one", json!([change(json!(1.001))])),
        ("autonomy_wrong_type", json!([change(json!(true))])),
        (
            "autonomy_extra",
            json!([{"kind":"autonomy", "level":null,"id":"other-agent"}]),
        ),
        (
            "autonomy_duplicate",
            json!([change(Value::Null), change(json!(0.9))]),
        ),
    ] {
        let invalid = app_reads::capture(
            module,
            desktop,
            &mut Samples::new(),
            name,
            CONFIGURE,
            patch(agent, 0, "autonomy-invalid", changes),
        )
        .await;
        assert_eq!(invalid["code"], "invalid_params", "{name}: {invalid}");
        assert!(fixture
            .store()
            .agent_configuration(agent)
            .unwrap()
            .is_none());
    }
    fixture
        .manager()
        .take_runner_head_recompose_requests_for_test();
    let mut revision = 0;
    for (level, write, read, route) in [
        (Some(0.0), "autonomy_set_zero", "autonomy_zero", desktop),
        (Some(0.4), "autonomy_set_04", "autonomy_04", phone),
        (Some(0.372), "autonomy_set_0372", "autonomy_0372", desktop),
        (Some(0.9), "autonomy_set_09", "autonomy_09", phone),
        (Some(1.0), "autonomy_set_one", "autonomy_one", desktop),
        (None, "autonomy_clear", "autonomy_inherited", desktop),
    ] {
        let configured = app_reads::capture(
            module,
            route,
            samples,
            write,
            CONFIGURE,
            patch(
                agent,
                revision,
                &write.replace('_', "-"),
                json!([change(json!(level))]),
            ),
        )
        .await;
        revision += 1;
        assert_eq!(configured["result"]["revision"], revision, "{configured}");
        let mut read =
            app_reads::capture(module, route, samples, read, READ, json!({"agentId":agent})).await;
        assert_eq!(read["result"]["revision"], revision);
        assert_eq!(
            read["result"]
                .as_object_mut()
                .unwrap()
                .remove("autonomyLevel"),
            level.map(|level| json!(level))
        );
        read["result"]["revision"] = json!(0);
        assert_eq!(
            &read, fresh,
            "a policy-only write must preserve persona and tool choices"
        );
        assert_eq!(
            fixture.store().catalog_plan_is_pending(agent).unwrap(),
            pending
        );
    }
    // This setting isn't part of the plan, so the chat needs no update.
    assert!(!fixture
        .manager()
        .take_runner_head_recompose_requests_for_test()
        .contains(agent));
    let stale = app_reads::capture(
        module,
        phone,
        samples,
        "autonomy_stale",
        CONFIGURE,
        patch(agent, 1, "autonomy-stale", json!([change(json!(0.9))])),
    )
    .await;
    assert_eq!(stale["code"], "configuration_changed");
    assert_eq!(stale["detail"]["currentRevision"], revision);
    let replay =
        app_reads::capture(module, phone, samples, "autonomy_replay", CONFIGURE, zero).await;
    assert_eq!(replay["result"]["revision"], 1);
    let store = fixture.store();
    let saved = store.agent_configuration(agent).unwrap().unwrap();
    assert_eq!(saved.revision, revision);
    assert!(saved.autonomy_only);
    assert!(saved.autonomy_level.is_none());

    // Keep the remaining samples on their original revisions.
    store
        .with_board_write_for_test(|conn| {
            conn.execute("DELETE FROM agent_configuration WHERE agent_id=?1", [agent])
        })
        .unwrap();
}
