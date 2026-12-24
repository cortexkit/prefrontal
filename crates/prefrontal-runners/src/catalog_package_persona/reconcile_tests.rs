use super::*;
use crate::persona::ledger::tests::FlowFixture;
fn material(env: &FlowFixture, agent: &str, consumer: &CatalogConsumer) -> Value {
    crate::persona::ops::scoped_agent_material(agent, &json!({
        "context_version":"persona-context/v1",
        "target":{"kind":"agent","role":"swe-head","agent_id":agent},
        "context":{
            "agent":{"name":agent,"agent_id":agent,"project":null,"workspace":null,"role":"swe-head"},
            "model":{"provider":"openai","id":"gpt-5","family":"gpt-5","variant":"default"},
            "harness":{"id":"opencode","capabilities":{"steer_native":false,"enqueue_native":false}},
            "tools":{},"mcp":{},"demand":{"iq":100,"eq":90},
            "config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":true},
                "status_line":{"gh":true},
                "substrates":{"default":"opencode","workloads":{}}},
            "env":{"os":"linux","timezone":"UTC","locale":"en-US"}
        },
        "correlation":{"session_id":"catalog-session","turn_id":"catalog-turn"}
    }), &env.store, None, None, &env.reconciler, Some(consumer), |hash| format!("running-session:{hash}")).unwrap()
}

fn apply_catalog_material(
    env: &FlowFixture,
    agent: &str,
    material: &crate::catalog_package_persona::install::InstalledPersona,
) {
    use prefrontal_core_store::{
        PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite,
    };
    let revision = material.revision();
    let target = format!("agent:{agent}");
    env.store
        .commit_persona_activation(&PersonaActivationInput {
            actor_subject: "agent_self".into(),
            actor_id: agent.into(),
            selector: target.clone(),
            reason: "Test applied catalog plan".into(),
            created_at: 1,
            changes: vec![PersonaPointerWrite {
                target,
                role: revision.payload.role.clone(),
                source_revision_hash: revision.source_revision_hash.clone(),
            }],
            expected_active: None,
            revisions: vec![PersonaRevisionWrite {
                source_revision_hash: revision.source_revision_hash.clone(),
                role: revision.payload.role.clone(),
                payload_json: revision.payload.canonical_json(),
                template_bundle_json: revision.template_bundle_json(),
                created_at: 1,
            }],
            renders: vec![],
            fail_after_pointer_writes: None,
        })
        .unwrap();
    let signature = prefrontal_core_store::catalog_plan::Signature {
        persona: revision
            .payload
            .catalog_pin
            .as_ref()
            .unwrap()
            .head
            .name
            .clone(),
        material_key: Some(material.material_key().into()),
        pins: Default::default(),
        plugin_pins: Default::default(),
    };
    env.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT OR REPLACE INTO catalog_plan_applied VALUES (?1,?2)",
                [agent, &serde_json::to_string(&signature).unwrap()],
            )
        })
        .unwrap();
}

#[tokio::test]
async fn applied_catalog_material_needs_no_blob_reads_even_after_restart() {
    use crate::catalog_blob::CACHE_READ_ATTEMPTS;
    let env = FlowFixture::new(&[]);
    let agent = env.agent("warm");
    let root = root();
    let head = root_persona("@example/fork");
    let wire = wire(&[&head]);
    let consumer = reader(root.path(), wire.clone());
    answer_install(
        &wire,
        1,
        install_generation("gen:one", "active", &[&head], &[&head.pin.name]),
        vec![],
    );
    consumer.read_install_target().await.unwrap();
    let projection = consumer.installed_packages();
    let installed = projection.persona(&head.pin.name).unwrap();
    apply_catalog_material(&env, &agent, installed);
    let active = installed.revision().source_revision_hash.clone();
    wire.offline.store(true, Ordering::SeqCst);
    let restarted = reader(root.path(), wire.clone());
    let calls = wire.calls.load(Ordering::SeqCst);
    for reader in [&consumer, &restarted] {
        CACHE_READ_ATTEMPTS.set(0);
        assert_eq!(
            material(&env, &agent, reader)["source_revision_hash"],
            active
        );
        assert_eq!(CACHE_READ_ATTEMPTS.get(), 0);
    }
    assert_eq!(wire.calls.load(Ordering::SeqCst), calls);
}

#[tokio::test]
async fn install_publication_does_not_change_material_until_the_plan_applies() {
    let env = FlowFixture::new(&[]);
    let agent = env.agent("running");
    let root = root();
    let old = persona_with("@example/old", json!({}), b"Applied system text.");
    let head = persona_with("@example/fork", json!({}), b"Catalog system text.");
    let wire = wire(&[&old, &head]);
    let consumer = reader(root.path(), wire.clone());
    answer_install(
        &wire,
        1,
        install_generation("gen:old", "active", &[&old], &[&old.pin.name]),
        vec![],
    );
    consumer.read_install_target().await.unwrap();
    apply_catalog_material(
        &env,
        &agent,
        consumer
            .installed_packages()
            .persona(&old.pin.name)
            .unwrap(),
    );
    let before = material(&env, &agent, &consumer);
    assert_eq!(before["bytes_utf8"], "Applied system text.");

    prefetch(&consumer, &[&head], &[&head.pin.name])
        .await
        .unwrap();
    assert_eq!(
        material(&env, &agent, &consumer)["source_revision_hash"],
        before["source_revision_hash"]
    );
    answer_install(
        &wire,
        2,
        Value::Null,
        vec![install_generation(
            "gen:ready",
            "ready",
            &[&head],
            &[&head.pin.name],
        )],
    );
    consumer.read_install_target().await.unwrap();
    assert_eq!(wire.acks.load(Ordering::SeqCst), 1);
    assert_eq!(
        material(&env, &agent, &consumer)["source_revision_hash"],
        before["source_revision_hash"]
    );

    apply_catalog_material(
        &env,
        &agent,
        consumer
            .installed_packages()
            .persona(&head.pin.name)
            .unwrap(),
    );
    assert!(material(&env, &agent, &consumer)["bytes_utf8"]
        .as_str()
        .unwrap()
        .starts_with("Catalog system text."));
    env.idle().await;
}
