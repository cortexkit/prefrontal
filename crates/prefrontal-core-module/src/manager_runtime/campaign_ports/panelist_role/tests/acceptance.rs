use prefrontal_base::structured_output::SEND_FIELD;

use super::*;
use crate::worker_role_acceptance::{
    assert_material, assert_tools,
    catalog::{check_install, PANELIST as PANEL_CONTRACT},
    parity_template, provider, Mode,
};

#[tokio::test]
async fn worker_role_acceptance_panelist_dispatches_in_each_result_mode() {
    let rt = runtime();
    let root = ScratchDir::new("worker-role-panel-dispatch");
    let mut wire = Wire::default();
    let pin = wire.worker(
        "@example/panel-parity",
        PANEL_CONTRACT,
        &parity_template(PANEL_CONTRACT),
    );
    let plain = wire.worker(
        "@example/panel-plain",
        PANEL_CONTRACT,
        "Panel without a contract reference.",
    );
    let wire = Arc::new(wire);
    let consumer = wire.attach(&rt, &root);
    for role in [&pin, &plain] {
        assert_eq!(
            check_install(&consumer, std::slice::from_ref(role))
                .await
                .unwrap()["ok"],
            true
        );
    }
    let wake = Arc::new(Refresh::default());
    let follower = tokio::spawn({
        let consumer = consumer.clone();
        let wake = wake.clone();
        async move { consumer.follow_install_roles(&wake).await }
    });
    publish(&consumer, &wire, &wake, "panel-parity", &[pin]).await;
    let provider = provider::panelist();
    let _provider = recovery::Providers::set(vec![provider.clone()]);
    for (module, harness) in [("broca", "broca"), ("thalamus-harness", "opencode2")] {
        let member = serde_json::from_value(json!({
            "routeKey":"mock/member", "promptParams": {"runner": {
                "module":module, "harness":harness, "provider":"mock", "model":"member",
            }},
        }))
        .unwrap();
        for (structured, mode) in [(true, Mode::Structured), (false, Mode::Text)] {
            let id = format!("ct_acceptance_panel_{harness}_{structured}");
            let snapshot = consult_snapshot(&rt, &id, &member);
            let _drive = rt.campaign.consult.claim_drive(&id).unwrap();
            let attempt = rt
                .campaign
                .prepare_member_attempt(
                    rt.owned_campaign_ports(),
                    &snapshot,
                    0,
                    &member,
                    None,
                    1,
                    structured,
                )
                .await
                .unwrap();
            let send: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
            assert_material(
                send["system"].as_str().unwrap(),
                "athena.panel_member",
                harness,
                mode,
            );
            assert_tools(
                send["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|t| t["name"].as_str().unwrap()),
                "athena.panel_member",
                mode,
            );
            if structured {
                assert_eq!(send[SEND_FIELD]["mode"], "submit_tool");
            } else {
                assert!(send.get(SEND_FIELD).is_none());
            }
        }
    }

    publish(&consumer, &wire, &wake, "panel-plain", &[plain]).await;
    let snapshot = consult_snapshot(&rt, "ct_acceptance_panel_plain", &member());
    let material = resolve(&rt, &snapshot.consult, false, &provider).await;
    let prefix = material.role.fixed_prefix();
    assert!(
        prefix.starts_with("Panel without a contract reference.\n\n\nUse exactly the key names")
    );
    assert_eq!(
        prefix
            .matches("OUTPUT CONTRACT (Athena Panel Member Verdict)")
            .count(),
        1
    );
    follower.abort();
    assert!(follower.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn worker_role_acceptance_refuses_joined_material_over_four_mib() {
    let rt = runtime();
    let root = ScratchDir::new("worker-role-joined-size");
    let mut wire = Wire::default();
    // 4,194,303 bytes of body, one byte below the limit, without a large package archive.
    let loop_head = "{% for n in [0,1,2,3,4,5,6,7] %}";
    let loop_end = "{% endfor %}";
    let large = format!(
        "{}{}{}{}",
        loop_head.repeat(4),
        "x".repeat(1023),
        loop_end.repeat(4),
        "y".repeat(4095)
    );
    let mut body = crate::persona::template::TemplateBundle::new("body");
    body.add_source("body", &large);
    assert_eq!(body.render(&json!({})).unwrap().len(), 4 * 1024 * 1024 - 1);
    let install = wire.worker("@example/panel-too-big", PANEL_CONTRACT, &large);
    let launch = wire.worker(
        "@example/panel-grows-at-launch",
        PANEL_CONTRACT,
        &format!(
            "{{% if tools.acceptance_extra %}}{large}{{% else %}}Small at install.{{% endif %}}"
        ),
    );
    let wire = Arc::new(wire);
    let consumer = wire.attach(&rt, &root);
    let checked = check_install(&consumer, &[install]).await.unwrap();
    assert_eq!(checked["ok"], false, "{checked}");
    let refusals = checked["refusals"].as_array().unwrap();
    assert_eq!(refusals.len(), 1, "{checked}");
    assert_eq!(refusals[0]["code"], "role_template_invalid", "{checked}");
    assert_eq!(
        refusals[0]["detail"]["check"], "role_material_too_large",
        "{checked}"
    );
    assert_eq!(refusals[0]["detail"]["field"], "body.prompt");
    assert_eq!(
        check_install(&consumer, std::slice::from_ref(&launch))
            .await
            .unwrap()["ok"],
        true
    );
    let wake = Arc::new(Refresh::default());
    let follower = tokio::spawn({
        let consumer = consumer.clone();
        let wake = wake.clone();
        async move { consumer.follow_install_roles(&wake).await }
    });
    publish(&consumer, &wire, &wake, "panel-grows", &[launch]).await;
    let member = member();
    let snapshot = consult_snapshot(&rt, "ct_acceptance_panel_too_large", &member);
    let _drive = rt
        .campaign
        .consult
        .claim_drive(&snapshot.consult.consult_id)
        .unwrap();
    let _provider = recovery::Providers::set(vec![provider::panelist()]);
    let material = match rt
        .resolve_panelist_material(&snapshot.consult, "mock", "member", None, true, "broca")
        .await
    {
        Ok(_) => panic!("the panel received oversized joined material"),
        Err(refusal) => refusal,
    };
    assert_eq!(material.code, "role_template_invalid");
    assert_eq!(material.details["check"], "role_material_too_large");
    assert_eq!(
        material.details["role"],
        "@example/panel-grows-at-launch@1.0.0"
    );
    let refusal = rt
        .campaign
        .prepare_member_attempt(
            rt.owned_campaign_ports(),
            &snapshot,
            0,
            &member,
            None,
            1,
            true,
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "role_template_invalid");
    assert!(rt
        .store
        .get_consult_snapshot(&snapshot.consult.consult_id)
        .unwrap()
        .unwrap()
        .attempts
        .is_empty());
    follower.abort();
    assert!(follower.await.unwrap_err().is_cancelled());
}
