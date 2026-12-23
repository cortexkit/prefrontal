use super::*;

fn reply_style(value: &str) -> PersonaOptionValues {
    [("reply_style".into(), value.into())].into()
}

#[test]
fn option_and_item_writes_share_revision_recheck_and_request_replay() {
    let dir = ScratchDir::new("head-persona-options-write");
    let db = store(&dir);
    let item = capability();
    let changes = [ConfigurationItemChange::Set(item.clone())];
    let mixed = ApplyAgentConfiguration {
        persona_id: "swe-head",
        ..request(&changes)
    };
    let mut initial = reply_style("end_of_turn");
    initial.insert("fixture_option".into(), "selected".into());

    let outcome = db
        .apply_agent_configuration_with_options(mixed, &initial, &|| Ok(()))
        .unwrap();
    assert_eq!(outcome.revision, 1);
    let first = db.agent_configuration_with_options(mixed.agent_id).unwrap();
    let saved = first.0.as_ref().unwrap();
    assert_eq!(saved.revision, outcome.revision);
    assert_eq!(saved.items, [item.clone()]);
    assert_eq!(first.1, initial);

    let removal = [ConfigurationItemChange::Remove {
        kind: item.kind,
        item_id: item.item_id.clone(),
    }];
    let retry = ApplyAgentConfiguration {
        changes: &removal,
        ..mixed
    };
    let options = reply_style("while_working");
    assert_eq!(
        db.apply_agent_configuration_with_options(retry, &options, &|| panic!(
            "replay called recheck"
        ))
        .unwrap(),
        outcome,
    );
    assert!(matches!(
        db.apply_agent_configuration_with_options(
            ApplyAgentConfiguration {
                request_key: "stale",
                ..retry
            },
            &options,
            &|| panic!("stale Save called recheck"),
        ),
        Err(AgentConfigurationError::StaleRevision {
            current_revision: 1
        }),
    ));
    assert!(matches!(
        db.apply_agent_configuration_with_options(
            ApplyAgentConfiguration {
                request_key: "refused",
                expected_revision: 1,
                ..retry
            },
            &options,
            &|| Err("invalid"),
        ),
        Err(AgentConfigurationError::Refused("invalid")),
    ));
    assert_eq!(
        db.agent_configuration_with_options(mixed.agent_id).unwrap(),
        first
    );

    let projection = *db.read_catalog_projection();
    let level = Some(Some(0.372));
    assert!(matches!(
        db.apply_agent_configuration_with_flows_and_options(
            ApplyAgentConfiguration {
                request_key: "refused-flow-path",
                expected_revision: 1,
                ..retry
            },
            &options,
            &|| Err("invalid"),
            &[],
            projection,
            &[],
            level,
        ),
        Err(AgentConfigurationError::Refused("invalid"))
    ));
    assert_eq!(
        db.agent_configuration_with_options(mixed.agent_id).unwrap(),
        first
    );
    let saved = db
        .apply_agent_configuration_with_flows_and_options(
            ApplyAgentConfiguration {
                request_key: "flow-path",
                expected_revision: 1,
                changes: &[],
                ..mixed
            },
            &options,
            &|| Ok(()),
            &[],
            projection,
            &[],
            level,
        )
        .unwrap();
    assert_eq!(saved.revision, 2);

    let item_only = db
        .apply_agent_configuration_rechecked(
            ApplyAgentConfiguration {
                request_key: "item-only",
                expected_revision: 2,
                ..retry
            },
            &|| Ok(()),
        )
        .unwrap();
    let (row, saved_options) = db.agent_configuration_with_options(mixed.agent_id).unwrap();
    let row = row.unwrap();
    assert_eq!(item_only.revision, 3);
    assert_eq!(row.revision, 3);
    assert_eq!(row.autonomy_level, Some(0.372));
    assert!(row.items.is_empty());
    assert_eq!(
        saved_options,
        [
            ("reply_style".into(), "while_working".into()),
            ("fixture_option".into(), "selected".into())
        ]
        .into()
    );
}
