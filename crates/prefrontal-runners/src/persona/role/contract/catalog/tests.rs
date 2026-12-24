use super::*;
use crate::persona::role::contract::sections::ROLE_MATERIAL_TOO_LARGE;
use crate::persona::role::contract::workers::worker_contract;
use crate::persona::template::RENDERED_BYTES_LIMIT;

const SWE: &str = "prefrontal/worker.swe@1";
const READER: &str = "prefrontal/reader@1";
const PANELIST: &str = "prefrontal/panelist@1";

#[test]
fn catalog_templates_check_and_render_for_each_role_and_result_channel() {
    let common = concat!(
        "{{ agent.role }} ",
        "{% if contract.submit_tool %}result channel{% else %}text channel{% endif %}",
        "{% if tools.submit %} submit{% endif %}",
        "{% if tools['submit_result'] %} submit_result{% endif %}",
        "{% if tools.grep %} use `grep`{% endif %}",
        "{% if tools.extra %} use `extra`{% endif %}",
    );
    for (contract_id, extra, modes) in [
        (
            SWE,
            "{% if harness.capabilities.remote_runs %} remote{% endif %}",
            2,
        ),
        (READER, " lane={{ lane }}", 6),
        (PANELIST, "", 2),
    ] {
        let contract = worker_contract(contract_id).unwrap();
        let source = format!("{common}{extra}");
        check_catalog_prompt(contract, &source).unwrap();
        let mut count = 0;
        for role in contract.builtin_roles {
            for &channel in role.result_channels {
                count += 1;
                let mut tools: serde_json::Map<_, _> = contract
                    .tools_for(channel)
                    .map(|name| (name.into(), json!(true)))
                    .collect();
                tools.insert("grep".into(), json!(true));
                tools.insert("extra".into(), json!(true));
                let facts =
                    json!({"tools": tools, "harness": {"capabilities": {"remote_runs": true}}});
                let rendered = render_catalog_prompt(role, channel, &source, &facts).unwrap();
                let channel_text = if channel == ResultChannel::Text {
                    "text channel"
                } else {
                    "result channel"
                };
                let result = if let ResultChannel::Tool(name) = channel {
                    format!(" {name}")
                } else {
                    String::new()
                };
                let suffix = match contract_id {
                    SWE => " remote".into(),
                    READER => format!(" lane={}", role.lane.unwrap()),
                    _ => String::new(),
                };
                assert_eq!(
                    rendered.lines().next().unwrap(),
                    format!(
                        "{} {channel_text}{result} use `grep` use `extra`{suffix}",
                        role.id
                    )
                );
                if matches!(role.id, "sidekick.explore" | "sidekick.map") {
                    assert_eq!(rendered.matches("Finish by calling").count(), 1);
                }
            }
        }
        assert_eq!(count, modes);
    }
    check_catalog_prompt(worker_contract(PANELIST).unwrap(), "No contract reference.").unwrap();
}

#[test]
fn catalog_live_grants_do_not_extend_the_install_tool_literal_vocabulary() {
    let contract = worker_contract(SWE).unwrap();
    let source = "Keep a `status` field. {% if tools.status %}Status tool present.{% endif %}";
    check_catalog_prompt(contract, source).unwrap();
    let rendered = render_catalog_prompt(
        &contract.builtin_roles[0],
        ResultChannel::Text,
        source,
        &json!({"tools": {"status": true}}),
    )
    .unwrap();
    assert_eq!(
        rendered.lines().next().unwrap(),
        "Keep a `status` field. Status tool present."
    );
    assert!(rendered.contains("\"hunk_or_symbol\""));
}

#[test]
fn catalog_template_checks_the_product_of_activation_contexts_and_modes() {
    let contract = worker_contract(SWE).unwrap();
    let embedded = embedded_base::find("mason").unwrap().replace(
        "    - model_family: any\n      harness: any",
        "    - model_family: any\n      harness: any\n    - model_family: sonnet\n      harness: broca",
    );
    assert!(embedded.contains("harness: broca"));
    let source = concat!(
        "{% if model.family == 'sonnet' and harness.id == 'broca' and tools.submit_result %}",
        "{{ 'x' | nonexistent_filter }}{% endif %}",
    );
    embedded_base::with_test_embedded_role("mason", Box::leak(embedded.into_boxed_str()), || {
        let error = check_catalog_prompt(contract, source).unwrap_err();
        assert_eq!(error.code, codes::RENDER_FAILURE, "{error:?}");
    });
}

#[test]
fn catalog_context_projects_host_facts_onto_install_keys() {
    let contract = worker_contract(SWE).unwrap();
    let role = &contract.builtin_roles[0];
    let source = concat!(
        "{{ agent.role }} {{ model.family }} {{ user.name is none }} {{ user.effective_expertise.from.id is none }} ",
        "{{ tools.missing }} {{ mcp.missing }} {{ modules.missing }} {{ config.substrates.default }} ",
        "{{ harness.capabilities.remote_runs }} {{ contract['submit_tool'] }}",
    );
    check_catalog_prompt(contract, source).unwrap();
    let channel = ResultChannel::Text;
    let install = catalog_context(role, channel, &Value::Null);
    let launch = catalog_context(
        role,
        channel,
        &json!({
            "agent": {"c_level": "C0"}, "threads": true,
            "harness": {"capabilities": {"remote_runs": true, "enqueue_native": true}},
            "config": {"substrates": {"workloads": {"example": "not allowed"}}},
            "user": {"name": "Ada", "effective_expertise": {"from": {"id": "project-1"}}},
            "contract": {"text": "not allowed", "submit_tool": true}, "lane": "explore",
        }),
    );
    let mut expected = install;
    expected["harness"]["capabilities"]["remote_runs"] = json!(true);
    expected["user"]["name"] = json!("Ada");
    expected["user"]["effective_expertise"]["from"]["id"] = json!("project-1");
    assert_eq!(launch, expected);
    let rendered = render_catalog_prompt(role, channel, source, &Value::Null).unwrap();
    assert_eq!(
        rendered.lines().next().unwrap(),
        "mason unknown true true false false false unknown false false"
    );
}

#[test]
fn catalog_size_check_includes_the_code_owned_section() {
    let contract = worker_contract(READER).unwrap();
    let role = &contract.builtin_roles[0];
    let chunk = "x".repeat(RENDERED_BYTES_LIMIT / 8 - 1);
    let source = format!("{{% for _ in [0,0,0,0,0,0,0,0] %}}{chunk}{{% endfor %}}");
    let channel = ResultChannel::Tool("submit");
    let context = catalog_context(role, channel, &Value::Null);
    assert_eq!(
        bundle(role, &source).render(&context).unwrap().len(),
        RENDERED_BYTES_LIMIT - 8
    );
    for error in [
        check_catalog_prompt(contract, &source).unwrap_err(),
        render_catalog_prompt(role, channel, &source, &Value::Null).unwrap_err(),
    ] {
        assert_eq!(error.details["check"], ROLE_MATERIAL_TOO_LARGE);
    }
}
