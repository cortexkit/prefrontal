use super::*;
use crate::catalog_generation::PackageKind;
use crate::persona::role::contract::workers::{worker_contract, WORKER_CONTRACTS};

fn pin(name: &str, version: &str, digest: &str) -> CatalogPin {
    CatalogPin {
        incarnation: None,
        name: name.into(),
        version: version.into(),
        kind: PackageKind::Role,
        manifest_sha256: digest.into(),
        archive_sha256: String::new(),
        github: None,
        publisher_fingerprint: String::new(),
        publisher: None,
        root: false,
    }
}

#[test]
fn frozen_choice_is_bound_to_its_source_agent_and_manifest() {
    let contract = worker_contract("prefrontal/worker.swe@1").unwrap();
    let a = pin("@cortexkit/role-a", "1.0.0", "manifest-a");
    let b = pin("@cortexkit/role-b", "2.0.0", "manifest-b");
    let computer = select(contract, None, Some(&a), None, None);
    let persona = select(contract, Some(("alfonso", &a)), Some(&b), None, None);
    assert_eq!(
        serde_json::to_value(&computer.choice).unwrap(),
        json!({
            "id": "@cortexkit/role-a@1.0.0", "digest": "manifest-a", "source": "computer", "agent_id": null,
        })
    );
    assert_eq!(
        serde_json::to_value(&persona.choice).unwrap(),
        json!({
            "id": "@cortexkit/role-a@1.0.0", "digest": "manifest-a", "source": "persona", "agent_id": "alfonso",
        })
    );
    let builtin = select(contract, None, None, None, None);
    assert_eq!(builtin.choice.id, "builtin:mason");
    assert!(!builtin.reselected);

    let current =
        |delegate, installed, prior| select(contract, delegate, installed, Some(prior), delegate);
    let retained = current(Some(("alfonso", &b)), Some(&a), &computer.choice);
    assert_eq!(retained.choice, computer.choice);
    assert!(!retained.reselected);
    let retained = current(None, Some(&a), &builtin.choice);
    assert_eq!(retained.choice, builtin.choice);
    assert!(!retained.reselected);

    let moved = current(Some(("alfonso", &a)), Some(&b), &computer.choice);
    assert_eq!(moved.choice, persona.choice);
    assert!(
        moved.reselected,
        "a matching package from another source is not the frozen choice"
    );
    assert!(!current(Some(("alfonso", &a)), Some(&b), &persona.choice).reselected);
    assert_eq!(
        current(None, Some(&a), &persona.choice).choice,
        computer.choice
    );
    assert!(current(Some(("other", &a)), Some(&b), &persona.choice).reselected);
    let new_digest = pin(&a.name, &a.version, "replaced-manifest");
    assert!(current(Some(("alfonso", &new_digest)), Some(&b), &persona.choice).reselected);

    let reader = worker_contract("prefrontal/reader@1").unwrap();
    assert_eq!(
        select(reader, None, None, None, None).choice.id,
        "builtin:sidekick"
    );
}

fn launch(contract: &'static WorkerContract, source: &str) -> CatalogRoleLaunch {
    let pin = pin("@cortexkit/role-test", "1.0.0", "test-manifest");
    CatalogRoleLaunch::new(
        &select(contract, None, Some(&pin), None, None),
        pin,
        vec![
            "code.read/v1".into(),
            "test:first/v1".into(),
            "test:second/v1".into(),
        ],
        source.into(),
    )
}

#[test]
fn launch_delivers_exact_tools_and_joins_one_section_for_every_channel() {
    let source = concat!(
        "CATALOG {{ agent.name }}",
        "{% if tools.extra_tool and tools.status %} live{% endif %}",
        "{% if tools.unlisted %} leaked{% endif %}",
        "{% if contract.submit_tool %} result{% else %} text{% endif %}",
    );
    for contract in WORKER_CONTRACTS {
        let launch = launch(contract, source);
        for role in contract.builtin_roles {
            for &channel in role.result_channels {
                let output = launch
                    .render(
                        role.id,
                        channel,
                        &json!({"agent":{"name":"worker"}, "tools":{"unlisted":true}}),
                        None,
                        |tag| match tag {
                            "code.read/v1" => vec![
                                ("status".into(), "provider"),
                                ("extra_tool".into(), "provider"),
                                ("ask".into(), "provider"),
                            ],
                            "test:first/v1" => vec![
                                ("extra_tool".into(), "duplicate"),
                                ("submit".into(), "provider"),
                            ],
                            "test:second/v1" => vec![("submit_result".into(), "provider")],
                            _ => panic!("a launch queried an unlisted tag {tag}"),
                        },
                        |_| "contract",
                    )
                    .unwrap();
                let prompt = output.material.fixed_prefix();
                let (separator, section_start) = match role.id {
                    "mason" => ("\n\n", "## Final result contract"),
                    "sidekick.explore" => ("\n\n", "## Answer"),
                    "sidekick.map" => ("\n\n", "## Mapping"),
                    "sidekick.reader" => ("\n\n", "Reply in the form"),
                    "sidekick.reviewer" => ("\n\n", "## Reply"),
                    "athena.panel_member" => ("\n\n\n", "Use exactly the key names"),
                    _ => unreachable!(),
                };
                let mode = if channel == ResultChannel::Text {
                    "text"
                } else {
                    "result"
                };
                assert!(
                    prompt.starts_with(&format!(
                        "CATALOG worker live {mode}{separator}{section_start}"
                    )),
                    "{prompt}"
                );
                assert_eq!(prompt.matches(section_start).count(), 1);
                let mut expected = BTreeMap::from([
                    ("ask".to_string(), "contract"),
                    ("notify".into(), "contract"),
                    ("knowhow".into(), "contract"),
                    ("status".into(), "provider"),
                    ("extra_tool".into(), "provider"),
                ]);
                if role.id == "mason" {
                    expected.insert("sidekick".into(), "contract");
                }
                if let ResultChannel::Tool(name) = channel {
                    expected.insert(name.into(), "contract");
                    assert_eq!(prompt.matches("Finish by calling").count(), 1);
                    assert!(prompt.contains(&format!("Finish by calling `{name}`")));
                }
                if role.id == "athena.panel_member" {
                    assert_eq!(
                        prompt
                            .matches("Finish with exactly one submit_result call")
                            .count(),
                        usize::from(channel == ResultChannel::StructuredOutput)
                    );
                }
                assert_eq!(output.tools, expected);
                assert!(!output.capture.is_embedded_only());
            }
        }
    }
}

#[test]
fn launch_refuses_the_first_unserved_tag_without_composing_a_partial_prompt() {
    let contract = worker_contract("prefrontal/worker.swe@1").unwrap();
    let launch = launch(contract, "CATALOG");
    let mut requested = Vec::new();
    let error = launch
        .render(
            "mason",
            ResultChannel::Text,
            &Value::Null,
            None,
            |tag| {
                requested.push(tag.to_owned());
                if tag == "code.read/v1" {
                    vec![("status".into(), ())]
                } else {
                    vec![]
                }
            },
            |_| panic!("a refused launch must not compose declarations"),
        )
        .unwrap_err();
    assert_eq!(requested, ["code.read/v1", "test:first/v1"]);
    assert_eq!(error.code, "capability_unavailable");
    assert_eq!(
        error.details,
        json!({"tag":"test:first/v1", "role":"@cortexkit/role-test@1.0.0"})
    );
}

#[test]
fn retained_catalog_source_renders_with_current_facts_and_declarations() {
    let contract = worker_contract("prefrontal/panelist@1").unwrap();
    let launch = launch(
        contract,
        "CATALOG {{ agent.name }}{% if tools.new_tool %} new-tool{% endif %}",
    );
    let render = |name, tool: &str, capture: Option<&ComposedSourceSnapshot>| {
        launch.render(
            "athena.panel_member",
            ResultChannel::Text,
            &json!({"agent": {"name": name}}),
            capture,
            |_| vec![(tool.into(), ())],
            |_| (),
        )
    };
    let first = render("first", "old_tool", None).unwrap();
    let mut snapshot = ComposedSourceSnapshot::from_json(&first.capture.to_json()).unwrap();
    snapshot.section_source_hash = Some("old-section".into());
    let second = render("second", "new_tool", Some(&snapshot)).unwrap();
    assert!(first
        .material
        .fixed_prefix()
        .starts_with("CATALOG first\n\n\n"));
    assert!(second
        .material
        .fixed_prefix()
        .starts_with("CATALOG second new-tool\n\n\n"));
    assert_ne!(
        first.material.material_hash(),
        second.material.material_hash()
    );
    assert!(second.tools.contains_key("new_tool"));
    assert!(!second.tools.contains_key("old_tool"));
    assert_eq!(second.capture, first.capture);
    snapshot.layers[0].persona_md_bytes = b"not the pinned package".to_vec();
    let refusal = render("third", "new_tool", Some(&snapshot)).unwrap_err();
    assert_eq!(refusal.code, "role_template_invalid");
    assert_eq!(refusal.details["role"], "@cortexkit/role-test@1.0.0");
}

#[test]
fn launch_refuses_material_that_only_exceeds_the_limit_after_joining() {
    use crate::persona::role::contract::catalog::check_catalog_prompt;
    use crate::persona::template::RENDERED_BYTES_LIMIT;

    let contract = worker_contract("prefrontal/worker.swe@1").unwrap();
    let source = "{% if agent.name %}{{ agent.name }}{% endif %}";
    check_catalog_prompt(contract, source).unwrap();
    let launch = launch(contract, source);
    let error = launch
        .render(
            "mason",
            ResultChannel::Text,
            &json!({"agent":{"name":"x".repeat(RENDERED_BYTES_LIMIT - 8)}}),
            None,
            |_| vec![("status".into(), ())],
            |_| (),
        )
        .unwrap_err();
    assert_eq!(error.code, "role_template_invalid");
    assert_eq!(
        error.details,
        json!({"role":"@cortexkit/role-test@1.0.0", "check":"role_material_too_large"})
    );
}
