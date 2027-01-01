use super::*;
use crate::{dev_descriptor, ScratchDir};
use serde_json::json;

mod head_persona_options;
mod replay;

fn store(dir: &ScratchDir) -> AlfonsoCoreStore {
    crate::open_cut_migrated_for_tests(&dev_descriptor(
        "agent-configuration",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
}

fn request(changes: &[ConfigurationItemChange]) -> ApplyAgentConfiguration<'_> {
    ApplyAgentConfiguration {
        agent_id: "head",
        persona_id: "test-persona",
        persona_incarnation: None,
        expected_revision: 0,
        updated_at_ms: 100,
        updated_by: ConfigurationActor::Person,
        request_key: "request-1",
        changes,
    }
}

fn capability() -> AgentConfigurationItem {
    AgentConfigurationItem {
        kind: ConfigurationItemKind::Capability,
        item_id: "code.read/v1".into(),
        incarnation: None,
        checked: true,
        delivery: Some(ConfigurationDelivery::Direct),
        served_by: Some("code-provider".into()),
        unticked_tools: Some(vec!["outline".into()]),
        settings: None,
    }
}

#[test]
fn accepts_a_batch_and_round_trips_updates_and_removals() {
    let dir = ScratchDir::new("agent-configuration-round-trip");
    let db = store(&dir);
    let flow = AgentConfigurationItem {
        kind: ConfigurationItemKind::Flow,
        item_id: "daily".into(),
        incarnation: None,
        checked: true,
        delivery: None,
        served_by: None,
        unticked_tools: None,
        settings: json!({"interval": 24, "days": ["Tue", "Thu"]})
            .as_object()
            .cloned(),
    };
    let initial = [
        ConfigurationItemChange::Set(flow.clone()),
        ConfigurationItemChange::Set(capability()),
    ];
    let first = request(&initial);
    assert_eq!(db.apply_agent_configuration(first).unwrap().revision, 1);
    let saved = db.agent_configuration("head").unwrap().unwrap();
    assert_eq!(saved.items, vec![capability(), flow]);

    let item = AgentConfigurationItem {
        checked: false,
        delivery: Some(ConfigurationDelivery::Search),
        ..capability()
    };
    let changes = [
        ConfigurationItemChange::Set(item.clone()),
        ConfigurationItemChange::Remove {
            kind: ConfigurationItemKind::Flow,
            item_id: "daily".into(),
        },
    ];
    let second = ApplyAgentConfiguration {
        persona_id: "other-persona",
        expected_revision: 1,
        updated_at_ms: 200,
        updated_by: ConfigurationActor::System,
        request_key: "request-2",
        changes: &changes,
        ..first
    };
    assert_eq!(db.apply_agent_configuration(second).unwrap().revision, 2);
    drop(db);
    let db = store(&dir);
    assert_eq!(
        db.agent_configuration("head").unwrap(),
        Some(AgentConfiguration {
            persona_id: "other-persona".into(),
            persona_incarnation: None,
            autonomy_level: None,
            autonomy_only: false,
            revision: 2,
            updated_at_ms: 200,
            updated_by: ConfigurationActor::System,
            tools_chosen: None,
            items: vec![item],
        })
    );
}

#[test]
fn stale_revisions_do_not_apply_changes_or_consume_the_request_key() {
    let dir = ScratchDir::new("agent-configuration-stale");
    let db = store(&dir);
    let wrong = ApplyAgentConfiguration {
        expected_revision: 10,
        ..request(&[])
    };
    assert!(matches!(
        db.apply_agent_configuration(wrong),
        Err(AgentConfigurationError::StaleRevision {
            current_revision: 0
        })
    ));
    assert_eq!(
        db.apply_agent_configuration(request(&[])).unwrap().revision,
        1
    );
    let stale = ApplyAgentConfiguration {
        request_key: "request-2",
        ..request(&[])
    };
    assert!(matches!(
        db.apply_agent_configuration(stale),
        Err(AgentConfigurationError::StaleRevision {
            current_revision: 1
        })
    ));
    assert_eq!(db.agent_configuration("head").unwrap().unwrap().revision, 1);
    assert_eq!(
        db.apply_agent_configuration(ApplyAgentConfiguration {
            expected_revision: 1,
            ..stale
        })
        .unwrap()
        .revision,
        2
    );
}

#[test]
fn a_replayed_request_returns_its_original_outcome_after_a_later_commit() {
    let dir = ScratchDir::new("agent-configuration-replay");
    let db = store(&dir);
    let first = request(&[]);
    let outcome = db.apply_agent_configuration(first).unwrap();
    assert_eq!(outcome.revision, 1);
    assert_eq!(
        db.apply_agent_configuration(ApplyAgentConfiguration {
            expected_revision: 1,
            request_key: "request-2",
            persona_id: "later-persona",
            ..first
        })
        .unwrap()
        .revision,
        2
    );
    drop(db);
    let db = store(&dir);
    let altered_replay = ApplyAgentConfiguration {
        persona_id: "not-applied",
        ..first
    };
    assert_eq!(
        db.apply_agent_configuration(altered_replay).unwrap(),
        outcome
    );
    let saved = db.agent_configuration("head").unwrap().unwrap();
    assert_eq!(
        (saved.persona_id.as_str(), saved.revision),
        ("later-persona", 2)
    );

    // The same key belongs to a different request for a different agent.
    assert_eq!(
        db.apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: "other",
            ..first
        })
        .unwrap()
        .revision,
        1
    );
    assert!(db.agent_configuration("other").unwrap().is_some());
}

#[test]
fn rejects_a_blank_tool_without_committing_the_batch() {
    let dir = ScratchDir::new("agent-configuration-invalid-item");
    let db = store(&dir);
    let changes = [
        ConfigurationItemChange::Set(capability()),
        ConfigurationItemChange::Set(AgentConfigurationItem {
            item_id: "invalid".into(),
            unticked_tools: Some(vec![" ".into()]),
            ..capability()
        }),
    ];
    assert!(matches!(
        db.apply_agent_configuration(request(&changes)),
        Err(AgentConfigurationError::BlankToolName)
    ));
    assert!(db.agent_configuration("head").unwrap().is_none());
    assert_eq!(
        db.apply_agent_configuration(request(&[])).unwrap().revision,
        1
    );
}

#[test]
fn a_refused_recheck_writes_nothing_and_replays_skip_it() {
    let dir = ScratchDir::new("agent-configuration-recheck");
    let db = store(&dir);
    let changes = [ConfigurationItemChange::Set(capability())];
    let calls = std::cell::Cell::new(0);
    let refused = db.apply_agent_configuration_rechecked(request(&changes), &|| {
        calls.set(calls.get() + 1);
        Err("item_not_installed")
    });
    assert!(matches!(
        refused,
        Err(AgentConfigurationError::Refused("item_not_installed"))
    ));
    assert_eq!(calls.get(), 1);
    assert!(db.agent_configuration("head").unwrap().is_none());
    assert!(db
        .agent_configuration_outcome("head", "request-1")
        .unwrap()
        .is_none());

    let applied = db
        .apply_agent_configuration_rechecked(request(&changes), &|| Ok(()))
        .unwrap();
    assert_eq!(applied.revision, 1);
    let replay = db
        .apply_agent_configuration_rechecked(request(&changes), &|| {
            panic!("a replayed request key returns its recorded outcome first")
        })
        .unwrap();
    assert_eq!(replay, applied);
}
