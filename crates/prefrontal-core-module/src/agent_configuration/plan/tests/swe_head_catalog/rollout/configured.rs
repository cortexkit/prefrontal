use super::*;
use crate::agent_configuration::swe_head_rollout::RolloutAttempts;
use prefrontal_base::log_capture::LogCapture;
use prefrontal_core_store::agent_configuration::ConfigurationActor;

const KEEPER: &str = "@cortexkit/flow-memory-keeper-list";

#[tokio::test]
async fn swe_head_rollout_keeps_saved_options_and_translates_saved_picks_once() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    runtime.store.with_board_write_for_test(|c| {
        c.execute(
            "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,options_json)
             VALUES (?1,'swe-head',3,1,'system','{\"reply_style\":\"end_of_turn\"}')",
            [&agent],
        )?;
        c.execute(
            "INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked,delivery,served_by,unticked_tools_json)
             VALUES (?1,'capability','colliculus:image.generate/v1',1,'search','colliculus','[\"image_edit\"]'),
                    (?1,'capability','code.read/v1',0,'direct','aft',NULL),
                    (?1,'flow','docs-proposals',1,NULL,NULL,NULL),
                    (?1,'skill','github:cortexkit/skills#work-tool',0,'search',NULL,NULL)",
            [&agent],
        )
    }).unwrap();
    let (before, options) = runtime
        .store
        .agent_configuration_with_options(&agent)
        .unwrap();
    let mut expected_items = before.unwrap().items;
    for item in &mut expected_items {
        match item.item_id.as_str() {
            "colliculus:image.generate/v1" => item.item_id = "colliculus:media/v1".into(),
            "docs-proposals" => item.item_id = DOCS.into(),
            _ => {}
        }
    }

    let (client, basal) = basal(&runtime, &agent, false);
    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    let (saved, moved_options) = runtime
        .store
        .agent_configuration_with_options(&agent)
        .unwrap();
    let saved = saved.unwrap();
    assert_eq!(saved.persona_id, HEAD);
    assert_eq!(
        saved.persona_incarnation,
        consumer
            .installed_packages()
            .persona_pin(HEAD)
            .unwrap()
            .incarnation
    );
    assert_eq!(saved.revision, 4);
    assert_eq!(saved.updated_by, ConfigurationActor::System);
    assert_eq!(saved.items, expected_items);
    assert_eq!(moved_options, options);
    assert_eq!(moved_options["reply_style"], "end_of_turn");
    assert!(!basal.calls.lock().unwrap().is_empty());

    basal.calls.lock().unwrap().clear();
    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    assert!(basal.calls.lock().unwrap().is_empty());
    assert_eq!(
        runtime
            .store
            .agent_configuration_with_options(&agent)
            .unwrap(),
        (Some(saved), options)
    );
}

#[tokio::test]
async fn swe_head_rollout_leaves_another_saved_persona_untouched() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    runtime
        .store
        .with_board_write_for_test(|c| {
            c.execute(
        "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
         VALUES (?1,'@cortexkit/persona-base',1,1,'person')",
        [&agent],
    )
        })
        .unwrap();
    let before = runtime.store.agent_configuration(&agent).unwrap();

    let (client, basal) = basal(&runtime, &agent, false);
    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    assert_eq!(runtime.store.agent_configuration(&agent).unwrap(), before);
    assert!(basal.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn swe_head_rollout_leaves_a_settled_extra_flow_alone_but_waits_for_pending_intents() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    runtime.store.with_board_write_for_test(|c| {
        c.execute(
            "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
             VALUES (?1,'swe-head',1,1,'person')",
            [&agent],
        )?;
        c.execute(
            "INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked) VALUES (?1,'flow',?2,1)",
            [&agent, KEEPER],
        )?;
        c.execute(
            "INSERT INTO agent_catalog_flow_desired(agent_id,package,desired,generation,answered,attempt,last_state,
                                                  pending_request_key,pending_expected_revision)
             VALUES (?1,?2,'on',7,1,1,'ensured',NULL,NULL),
                    (?1,'@cortexkit/flow-new-pick','on',1,0,0,NULL,'add-flow',1)",
            [&agent, KEEPER],
        )
    }).unwrap();
    let keeper_state = || {
        runtime.store.with_board_write_for_test(|c| c.query_row(
            "SELECT desired,generation,answered,attempt,last_state FROM agent_catalog_flow_desired
             WHERE agent_id=?1 AND package=?2",
            [&agent, KEEPER],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, bool>(2)?, r.get::<_, i64>(3)?, r.get::<_, String>(4)?)),
        )).unwrap()
    };
    let keeper_before = keeper_state();
    let before = runtime.store.agent_configuration(&agent).unwrap().unwrap();
    let (client, basal) = basal(&runtime, &agent, false);
    let keeper_id = mapped_id(KEEPER).unwrap();
    basal.live.lock().unwrap().insert(keeper_id.clone());

    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    assert_eq!(
        runtime.store.agent_configuration(&agent).unwrap().unwrap(),
        before
    );
    assert!(basal.calls.lock().unwrap().is_empty());

    runtime.store.with_board_write_for_test(|c| c.execute(
        "DELETE FROM agent_catalog_flow_desired WHERE agent_id=?1 AND pending_request_key='add-flow'",
        [&agent],
    )).unwrap();
    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    let saved = runtime.store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(saved.persona_id, HEAD);
    assert_eq!(saved.updated_by, ConfigurationActor::System);
    assert_eq!(saved.revision, 2);
    assert_eq!(saved.items, before.items);
    assert_eq!(keeper_state(), keeper_before);
    assert!(basal.live.lock().unwrap().contains(&keeper_id));
    assert!(basal
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|call| call["params"]["package"] != keeper_id));
}

#[tokio::test]
async fn swe_head_rollout_warns_once_and_leaves_an_untranslatable_pick_untouched() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    runtime
        .store
        .with_board_write_for_test(|c| {
            c.execute(
            "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
             VALUES (?1,'swe-head',1,1,'person')",
            [&agent],
        )?;
            c.execute(
                "INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked)
             VALUES (?1,'flow','unknown-fixture-flow',1)",
                [&agent],
            )
        })
        .unwrap();
    let before = runtime.store.agent_configuration(&agent).unwrap();
    let (client, basal) = basal(&runtime, &agent, false);
    let mut attempts = RolloutAttempts::default();
    let logs = LogCapture::default();
    let _capture = tracing::subscriber::set_default(logs.clone());
    for _ in 0..2 {
        runtime
            .rollout_swe_head_catalog_with(&consumer, &client, &mut attempts)
            .await;
    }
    assert!(basal.calls.lock().unwrap().is_empty());
    assert_eq!(runtime.store.agent_configuration(&agent).unwrap(), before);
    let warnings: Vec<_> = logs
        .entries()
        .into_iter()
        .filter(|(level, fields)| {
            *level == tracing::Level::WARN && fields.contains("unknown-fixture-flow")
        })
        .collect();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].1.contains(&format!("agent_id={agent}")),
        "{warnings:?}"
    );
}
