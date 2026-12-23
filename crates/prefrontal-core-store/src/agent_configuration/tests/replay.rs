use super::*;
use crate::agent_configuration::replay::StoredConfigurationReceipt;
use crate::catalog_flow::{FlowSelection, TurnOn, TurnOnOutcome};
use ConfigurationSkillReplay::{Canonical, Legacy};

const KEY: &str = "skill-edit";
const PACKAGE: &str = "@example/flow";

fn fingerprint(revision: i64, changes: &[Value]) -> ConfigurationFingerprint {
    ConfigurationFingerprint::new("head", revision, Some("inventory-1"), changes).unwrap()
}

fn apply_bound(
    store: &AlfonsoCoreStore,
    change: ApplyAgentConfiguration<'_>,
    binding: ConfigurationSkillReplay<'_>,
) -> Result<ConfigurationOutcome, AgentConfigurationError> {
    store.apply_agent_configuration_with_flows_and_options_bound(
        change,
        &PersonaOptionValues::new(),
        &|| Ok(()),
        &[],
        store.catalog_projection_version().1,
        &[],
        None,
        binding,
    )
}

fn begin(
    store: &AlfonsoCoreStore,
    key: &str,
    expected_revision: i64,
) -> Result<TurnOnOutcome, AgentConfigurationError> {
    store.begin_catalog_flow_turn_on(TurnOn {
        selection: FlowSelection {
            agent: "head",
            inputs: &store.catalog_plan_inputs("head").unwrap(),
            projection: store.catalog_projection_version().1,
            listed: Some(&[]),
            fallback_persona: "test-persona",
        },
        package: PACKAGE,
        request_key: key,
        expected_revision,
    })
}

fn assert_reused<T: std::fmt::Debug>(result: Result<T, AgentConfigurationError>) {
    assert_eq!(
        result.unwrap_err().configuration_code(),
        "request_key_reused"
    );
}

fn raw_receipt(db: &AlfonsoCoreStore, key: &str) -> String {
    db.with_read(|conn| {
        conn.query_row(
            "SELECT outcome_json FROM agent_configuration_request
             WHERE agent_id='head' AND request_key=?1",
            [key],
            |row| row.get(0),
        )
    })
    .unwrap()
}

#[test]
fn stored_receipt_decoder_validates_both_formats() {
    let dir = ScratchDir::new("configuration-replay-stored-receipts");
    let db = store(&dir);
    let legacy = request(&[]);
    db.apply_agent_configuration(legacy).unwrap();
    let legacy_raw = raw_receipt(&db, legacy.request_key);
    assert_eq!(
        StoredConfigurationReceipt::decode(&legacy_raw)
            .unwrap()
            .revision(),
        1
    );
    let mut legacy_json: Value = serde_json::from_str(&legacy_raw).unwrap();
    legacy_json["applies"] = json!(true);
    assert_eq!(
        StoredConfigurationReceipt::decode(&legacy_json.to_string())
            .unwrap()
            .revision(),
        1
    );
    legacy_json["revision"] = json!(0);
    assert!(StoredConfigurationReceipt::decode(&legacy_json.to_string()).is_err());

    let binding = fingerprint(
        1,
        &[json!({"kind": "skill", "id": "skill/1", "override": "off"})],
    );
    let change = ApplyAgentConfiguration {
        request_key: KEY,
        expected_revision: 1,
        ..legacy
    };
    apply_bound(&db, change, Canonical(&binding)).unwrap();
    let bound_raw = raw_receipt(&db, KEY);
    assert_eq!(
        StoredConfigurationReceipt::decode(&bound_raw)
            .unwrap()
            .revision(),
        2
    );
    assert!(serde_json::from_str::<ConfigurationOutcome>(&bound_raw).is_err());

    let bound_json: Value = serde_json::from_str(&bound_raw).unwrap();
    for (field, invalid) in [
        ("version", json!("2")),
        ("version", Value::Null),
        ("format", json!("invalid")),
        ("outcome", json!({"revision": 0})),
        ("fingerprint", Value::Null),
        ("fingerprint", json!("0".repeat(63))),
        ("fingerprint", json!("A".repeat(64))),
        ("fingerprint", json!("g".repeat(64))),
    ] {
        let mut malformed = bound_json.clone();
        malformed[field] = invalid;
        assert!(
            StoredConfigurationReceipt::decode(&malformed.to_string()).is_err(),
            "accepted a malformed {field}"
        );
    }
    let mut unknown = bound_json.clone();
    unknown["version"] = json!("2");
    unknown["revision"] = json!(2);
    assert!(
        StoredConfigurationReceipt::decode(&unknown.to_string()).is_err(),
        "an unknown version must not fall back to the top-level revision"
    );
    let mut missing = bound_json;
    missing.as_object_mut().unwrap().remove("fingerprint");
    assert!(StoredConfigurationReceipt::decode(&missing.to_string()).is_err());

    db.with_conn(|conn| conn.execute(
        "UPDATE agent_configuration_request SET outcome_json=?2 WHERE agent_id='head' AND request_key=?1",
        params![KEY, unknown.to_string()],
    )).unwrap();
    assert!(matches!(
        db.agent_configuration_replay("head", KEY, Some(Canonical(&binding))),
        Err(AgentConfigurationError::Store(_))
    ));
}

#[test]
fn fingerprint_binds_target_revisions_and_entire_ordered_payload() {
    let changes = [
        json!({"kind": "skill", "id": "skill/1", "override": "off"}),
        json!({"kind": "option", "id": "detail", "value": "brief"}),
    ];
    let original = fingerprint(4, &changes);
    let equivalent = [
        json!({"override": "off", "id": "skill/1", "kind": "skill"}),
        json!({"value": "brief", "id": "detail", "kind": "option"}),
    ];
    assert!(original == fingerprint(4, &equivalent));
    for (target, revision, inventory) in [
        ("other-agent", 4, Some("inventory-1")),
        ("head", 5, Some("inventory-1")),
        ("head", 4, Some("inventory-2")),
        ("head", 4, None),
    ] {
        assert!(
            original
                != ConfigurationFingerprint::new(target, revision, inventory, &changes).unwrap()
        );
    }
    let mut changed = changes.clone();
    changed[1]["value"] = json!("detailed");
    assert!(original != fingerprint(4, &changed));
    let mut reordered = changes.clone();
    reordered.reverse();
    assert!(original != fingerprint(4, &reordered));
}

#[test]
fn noop_requires_saved_configuration_and_leaves_the_first_real_edit_available() {
    let dir = ScratchDir::new("configuration-replay-first-edit");
    let db = store(&dir);
    let change = ApplyAgentConfiguration {
        request_key: KEY,
        ..request(&[])
    };
    let reset = fingerprint(
        0,
        &[json!({"kind": "skill", "id": "skill/1", "override": "default"})],
    );
    let error = db
        .record_agent_configuration_noop(
            change,
            &|| Ok(()),
            db.catalog_projection_version().1,
            Canonical(&reset),
        )
        .unwrap_err();
    assert_eq!(error.configuration_code(), "invalid_params");
    assert_eq!(
        db.agent_configuration_replay("head", KEY, Some(Canonical(&reset)))
            .unwrap(),
        None
    );
    assert!(db.agent_configuration("head").unwrap().is_none());

    let item = AgentConfigurationItem {
        kind: ConfigurationItemKind::Skill,
        item_id: "skill/1".into(),
        checked: true,
        delivery: Some(ConfigurationDelivery::Search),
        incarnation: None,
        served_by: None,
        unticked_tools: None,
        settings: None,
    };
    let items = [ConfigurationItemChange::Set(item.clone())];
    let search = fingerprint(
        0,
        &[json!({"kind": "skill", "id": "skill/1", "override": "search"})],
    );
    assert_eq!(
        apply_bound(
            &db,
            ApplyAgentConfiguration {
                changes: &items,
                ..change
            },
            Canonical(&search)
        )
        .unwrap()
        .revision,
        1
    );
    assert_eq!(
        db.agent_configuration("head").unwrap().unwrap().items,
        vec![item]
    );
    assert!(matches!(
        db.record_agent_configuration_noop(
            ApplyAgentConfiguration {
                request_key: "different-key",
                ..change
            },
            &|| Ok(()),
            db.catalog_projection_version().1,
            Canonical(&reset)
        ),
        Err(AgentConfigurationError::StaleRevision {
            current_revision: 1
        })
    ));
}

#[test]
fn bound_noop_replays_revision_only_after_later_edit_and_reopen() {
    let dir = ScratchDir::new("configuration-replay-noop");
    let db = store(&dir);
    for (revision, key) in ["1", "2", "3", "4"].into_iter().enumerate() {
        db.apply_agent_configuration(ApplyAgentConfiguration {
            expected_revision: revision as i64,
            request_key: key,
            ..request(&[])
        })
        .unwrap();
    }
    let no_op = ApplyAgentConfiguration {
        expected_revision: 4,
        request_key: KEY,
        updated_at_ms: 900,
        ..request(&[])
    };
    let reset = [json!({"kind": "skill", "id": "skill/1", "override": "default"})];
    let fingerprint_at_4 = fingerprint(4, &reset);
    let binding = Canonical(&fingerprint_at_4);
    let before = db.agent_configuration("head").unwrap().unwrap();
    let projection = db.catalog_projection_version().1;
    assert_eq!(
        db.record_agent_configuration_noop(no_op, &|| Err("source_changed"), projection, binding)
            .unwrap_err()
            .configuration_code(),
        "source_changed"
    );
    assert_eq!(
        db.agent_configuration_replay("head", KEY, Some(binding))
            .unwrap(),
        None
    );
    let outcome = db
        .record_agent_configuration_noop(no_op, &|| Ok(()), projection, binding)
        .unwrap();
    assert_eq!(outcome.revision, 4);
    assert_eq!(db.agent_configuration("head").unwrap().unwrap(), before);
    let raw = raw_receipt(&db, KEY);
    let stored: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(stored["version"], json!("1"));
    assert_eq!(stored["outcome"], json!({"revision": 4}));
    assert_eq!(stored["fingerprint"].as_str().unwrap().len(), 64);
    assert_eq!(
        serde_json::to_value(&outcome).unwrap(),
        json!({"revision": 4})
    );

    let later_items = [ConfigurationItemChange::Set(capability())];
    let later = db
        .apply_agent_configuration(ApplyAgentConfiguration {
            request_key: "later",
            changes: &later_items,
            ..no_op
        })
        .unwrap();
    assert_eq!(later.revision, 5);
    drop(db);

    let db = store(&dir);
    assert_eq!(
        db.agent_configuration_replay("head", KEY, Some(binding))
            .unwrap(),
        Some(ConfigurationReplayOutcome::Configuration(outcome.clone()))
    );
    assert_eq!(
        db.record_agent_configuration_noop(
            no_op,
            &|| panic!("a replay must skip recheck"),
            projection + 2,
            binding
        )
        .unwrap(),
        outcome
    );
    let changed = fingerprint(5, &reset);
    assert_reused(db.agent_configuration_replay("head", KEY, Some(Canonical(&changed))));
    assert_reused(db.record_agent_configuration_noop(
        ApplyAgentConfiguration {
            expected_revision: 5,
            ..no_op
        },
        &|| Ok(()),
        projection,
        Canonical(&changed),
    ));
    assert_reused(db.agent_configuration_replay("head", KEY, None));
    assert_reused(db.agent_configuration_outcome("head", KEY));
    assert_reused(db.apply_agent_configuration_with_options(
        no_op,
        &PersonaOptionValues::from([("detail".into(), "brief".into())]),
        &|| panic!("must compare the binding first"),
    ));
    assert_reused(db.apply_agent_autonomy(no_op, Some(0.5), &|| {
        panic!("must compare the binding first")
    }));
    assert_reused(begin(&db, KEY, 4));
    assert!(!db.catalog_flow_change_pending("head", PACKAGE).unwrap());
    let saved = db.agent_configuration("head").unwrap().unwrap();
    assert_eq!((saved.revision, saved.items), (5, vec![capability()]));
}

#[test]
fn historical_configuration_and_flow_receipts_replay_only_on_old_paths() {
    let dir = ScratchDir::new("configuration-replay-historical");
    let db = store(&dir);
    let legacy = request(&[]);
    let historical = db.apply_agent_configuration(legacy).unwrap();
    let bound = fingerprint(
        0,
        &[json!({"kind": "skill", "id": "skill/1", "override": "off"})],
    );
    assert_eq!(
        db.agent_configuration_replay("head", legacy.request_key, None)
            .unwrap(),
        Some(ConfigurationReplayOutcome::Configuration(
            historical.clone()
        ))
    );
    assert_eq!(
        db.apply_agent_configuration(ApplyAgentConfiguration {
            expected_revision: 90,
            ..legacy
        })
        .unwrap(),
        historical
    );
    assert_eq!(
        apply_bound(&db, legacy, Legacy(&bound)).unwrap(),
        historical
    );
    assert_eq!(
        db.agent_configuration_replay("head", legacy.request_key, Some(Legacy(&bound)))
            .unwrap(),
        Some(ConfigurationReplayOutcome::Configuration(historical))
    );
    assert_reused(db.agent_configuration_replay(
        "head",
        legacy.request_key,
        Some(Canonical(&bound)),
    ));
    assert_reused(apply_bound(&db, legacy, Canonical(&bound)));

    assert_eq!(begin(&db, KEY, 1).unwrap(), TurnOnOutcome::Pending);
    let stale = ApplyAgentConfiguration {
        request_key: KEY,
        ..legacy
    };
    assert_reused(apply_bound(&db, stale, Canonical(&bound)));
    assert_reused(db.agent_configuration_replay("head", KEY, Some(Canonical(&bound))));
    assert_eq!(
        db.agent_configuration_replay("head", KEY, Some(Legacy(&bound)))
            .unwrap(),
        Some(ConfigurationReplayOutcome::CatalogFlow(
            TurnOnOutcome::Pending
        ))
    );
    assert_eq!(begin(&db, KEY, 90).unwrap(), TurnOnOutcome::Pending);

    // Load a historical settlement in its original stored format.
    db.with_conn_mut(|conn| {
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM agent_catalog_flow_desired WHERE agent_id='head' AND package=?1", [PACKAGE])?;
        tx.execute("INSERT INTO agent_catalog_flow_outcome VALUES ('head',?1,'{\"outcome\":\"not_installed\"}')", [KEY])?;
        tx.commit()
    }).unwrap();
    assert_eq!(
        db.agent_configuration_replay("head", KEY, None).unwrap(),
        Some(ConfigurationReplayOutcome::CatalogFlow(
            TurnOnOutcome::NotInstalled
        ))
    );
    assert_eq!(begin(&db, KEY, 90).unwrap(), TurnOnOutcome::NotInstalled);
    assert_reused(db.agent_configuration_replay("head", KEY, Some(Canonical(&bound))));
    assert_reused(apply_bound(&db, stale, Canonical(&bound)));
    assert!(db
        .agent_configuration_outcome("head", KEY)
        .unwrap()
        .is_none());
    assert_eq!(db.agent_configuration("head").unwrap().unwrap().revision, 1);
}

#[test]
fn new_legacy_skill_save_binds_payload_and_cannot_replay_in_another_format() {
    let dir = ScratchDir::new("configuration-replay-bound-legacy");
    let db = store(&dir);
    let input = [
        json!({"kind": "skill", "id": "@example/skill", "checked": false}),
        json!({"kind": "option", "id": "detail", "value": "brief"}),
    ];
    let original = fingerprint(0, &input);
    let skill = AgentConfigurationItem {
        kind: ConfigurationItemKind::Skill,
        item_id: "@example/skill".into(),
        checked: false,
        delivery: None,
        incarnation: None,
        served_by: None,
        unticked_tools: None,
        settings: None,
    };
    let items = [ConfigurationItemChange::Set(skill.clone())];
    let change = ApplyAgentConfiguration {
        request_key: KEY,
        ..request(&items)
    };
    let options = PersonaOptionValues::from([("detail".into(), "brief".into())]);
    let outcome = db
        .apply_agent_configuration_with_flows_and_options_bound(
            change,
            &options,
            &|| Ok(()),
            &[],
            db.catalog_projection_version().1,
            &[],
            None,
            Legacy(&original),
        )
        .unwrap();
    assert_eq!(outcome.revision, 1);
    assert_eq!(
        apply_bound(&db, change, Legacy(&fingerprint(0, &input))).unwrap(),
        outcome
    );

    let mut reordered = input.clone();
    reordered.reverse();
    let mut changed = input.clone();
    changed[1]["value"] = json!("detailed");
    for different in [reordered, changed] {
        let different = fingerprint(0, &different);
        let binding = Legacy(&different);
        assert_reused(db.agent_configuration_replay("head", KEY, Some(binding)));
        assert_reused(apply_bound(&db, change, binding));
    }
    assert_reused(db.agent_configuration_replay("head", KEY, Some(Canonical(&original))));
    assert_reused(apply_bound(&db, change, Canonical(&original)));
    assert_reused(db.apply_agent_configuration(change));
    assert_eq!(
        db.agent_configuration("head").unwrap().unwrap().items,
        vec![skill]
    );
    assert_eq!(db.agent_persona_options("head").unwrap(), options);
}

#[test]
fn competing_writers_recheck_the_key_after_both_preflight_reads_miss() {
    let dir = ScratchDir::new("configuration-replay-competing-writers");
    let db = store(&dir);
    let gate = std::sync::Barrier::new(2);
    let results = std::thread::scope(|scope| {
        let workers = ["skill/one", "skill/two"].map(|id| {
            let db = &db;
            let gate = &gate;
            scope.spawn(move || {
                let item = AgentConfigurationItem {
                    kind: ConfigurationItemKind::Skill,
                    item_id: id.into(),
                    checked: false,
                    delivery: None,
                    incarnation: None,
                    served_by: None,
                    unticked_tools: None,
                    settings: None,
                };
                let items = [ConfigurationItemChange::Set(item)];
                let binding =
                    fingerprint(0, &[json!({"kind": "skill", "id": id, "override": "off"})]);
                let before = db.agent_configuration_replay("head", KEY, Some(Canonical(&binding)));
                gate.wait();
                assert_eq!(before.unwrap(), None);
                (
                    id,
                    apply_bound(
                        db,
                        ApplyAgentConfiguration {
                            request_key: KEY,
                            ..request(&items)
                        },
                        Canonical(&binding),
                    ),
                )
            })
        });
        workers.map(|worker| worker.join().unwrap())
    });
    let [(first_id, first), (second_id, second)] = results;
    let (winner, outcome) = match (first, second) {
        (Ok(outcome), loser) => {
            assert_reused(loser);
            (first_id, outcome)
        }
        (loser, Ok(outcome)) => {
            assert_reused(loser);
            (second_id, outcome)
        }
        (first, second) => panic!("expected one successful write, got {first:?} and {second:?}"),
    };
    assert_eq!(outcome.revision, 1);
    let saved = db.agent_configuration("head").unwrap().unwrap();
    assert_eq!(saved.revision, 1);
    assert_eq!(saved.items.len(), 1);
    assert_eq!(saved.items[0].item_id, winner);
}
