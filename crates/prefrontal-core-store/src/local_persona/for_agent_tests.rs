//! A saved persona and the Fonso that gets it are written together or not at all.

use std::cell::Cell;

use rusqlite::types::Value as Sql;
use serde_json::json;

use super::{
    AuthoringRefusal, LocalPersona, LocalPersonaBytes, Offer, Renewal, SaveForAgent, SavePersona,
    SavedLayer,
};
use crate::agent_configuration::AgentConfigurationError;
use crate::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use crate::catalog_plan::Inputs;
use crate::AlfonsoCoreStore;

fn store(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

fn agent(store: &AlfonsoCoreStore, name: &str, role: AgentRole) -> String {
    let machine = store.ensure_local_machine_binding().unwrap();
    store
        .create_agent_row(&CreateAgentRow {
            name: name.into(),
            tag: "fixture".into(),
            role,
            project_id: (role == AgentRole::Head).then(|| name.into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode2,
                address_json: json!({"session": format!("ses_{name}")}).to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id
}

fn package(slug: &str, prompt: &str) -> LocalPersonaBytes {
    LocalPersonaBytes::from_package(&LocalPersona {
        name: format!("local:persona-{slug}"),
        title: slug.into(),
        summary: "Fixture persona".into(),
        prompt: prompt.into(),
        body: json!({"extends":"swe-head"}),
        closure: json!({}),
    })
    .unwrap()
}

fn layer(bytes: &LocalPersonaBytes) -> SavedLayer {
    SavedLayer {
        bytes: bytes.clone(),
        forked_from: None,
        message_tool_snapshot: None,
        slot_eligible: false,
    }
}

fn new(name: &str) -> SavePersona<'_> {
    SavePersona::New {
        name,
        from_digest: None,
    }
}

/// One request, with the request key as its params digest.
struct Give<'a> {
    agent: &'a str,
    expected: Inputs,
    projection: u64,
    copies_current_catalog: bool,
    refused_offer: Option<&'static str>,
}

impl<'a> Give<'a> {
    fn to(store: &AlfonsoCoreStore, agent: &'a str) -> Self {
        Self {
            agent,
            expected: store.catalog_plan_inputs(agent).unwrap(),
            projection: store.catalog_projection_version().1,
            copies_current_catalog: false,
            refused_offer: None,
        }
    }

    /// Returns whether the persona was compiled, and the code of a refusal.
    fn save(
        &self,
        store: &AlfonsoCoreStore,
        key: &str,
        intent: SavePersona<'_>,
        bytes: &LocalPersonaBytes,
    ) -> (bool, Result<serde_json::Value, &'static str>) {
        let compiled = Cell::new(false);
        let saved = store.save_private_persona_for_agent(
            key,
            key,
            Ok(intent),
            |_| {
                compiled.set(true);
                Ok(Some(layer(bytes)))
            },
            &SaveForAgent {
                agent_id: self.agent,
                expected: &self.expected,
                fallback_persona: "@example/persona",
                outgoing_flows: &[],
                projection_version: self.projection,
                copies_current_catalog: self.copies_current_catalog,
            },
            |_, _| match self.refused_offer {
                Some(code) => Err(code),
                None => Ok(Offer {
                    flows: Vec::new(),
                    uses_ability: Box::new(|ability| ability != "gone/v1"),
                }),
            },
        );
        let result = match saved {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(refusal)) => Err(match refusal {
                AuthoringRefusal::Agent(error) => error.configuration_code(),
                AuthoringRefusal::Input(code) => code,
                AuthoringRefusal::VersionExists { .. } => "persona_version_exists",
                AuthoringRefusal::InMove(_) => "persona_in_move",
                AuthoringRefusal::SlotIneligible(_) => "persona_slot_ineligible",
                _ => "refused before the compile",
            }),
            Err(error) => Err(AgentConfigurationError::Store(error).configuration_code()),
        };
        (compiled.get(), result)
    }
}

/// Everything that the operation can write.
fn written(store: &AlfonsoCoreStore) -> Vec<(&'static str, Vec<Vec<Sql>>)> {
    store
        .with_read(|conn| {
            [
                "private_persona",
                "private_persona_lineage",
                "private_persona_pin",
                "private_persona_request",
                "quick_session_personas",
                "agent_configuration",
                "agent_configuration_item",
                "agent_legacy_flow_rewrite",
                "agent_catalog_flow_desired",
                "catalog_plan_pending",
            ]
            .into_iter()
            .map(|table| {
                let mut query = conn.prepare(&format!("SELECT * FROM {table}"))?;
                let columns = query.column_count();
                let rows = query
                    .query_map([], |row| {
                        (0..columns).map(|column| row.get(column)).collect()
                    })?
                    .collect::<rusqlite::Result<_>>()?;
                Ok((table, rows))
            })
            .collect()
        })
        .unwrap()
}

#[test]
fn a_refusal_after_the_compile_leaves_no_copy_and_no_change() {
    let (_scratch, store) = store("persona-for-agent-refused");
    let ann = agent(&store, "ann", AgentRole::Head);
    let worker = agent(&store, "worker", AgentRole::Assistant);
    let hired = agent(&store, "hired", AgentRole::Head);
    let moving = agent(&store, "moving", AgentRole::Head);
    let old = package("used", "Old.\n");
    let used = package("used", "Used.\n");
    let slotted = package("slotted", "Slotted.\n");
    for (key, intent, bytes) in [
        ("old", new("local:persona-used"), &old),
        (
            "used",
            SavePersona::Edit {
                digest: &old.digest,
            },
            &used,
        ),
        ("slotted", new("local:persona-slotted"), &slotted),
    ] {
        assert!(Give::to(&store, &moving)
            .save(&store, key, intent, bytes)
            .1
            .is_ok());
    }
    assert!(Give::to(&store, &moving)
        .save(
            &store,
            "back",
            SavePersona::New {
                name: "local:persona-moving",
                from_digest: Some(&used.digest),
            },
            &package("moving", "Moving.\n"),
        )
        .1
        .is_ok());
    let slot = format!("local:persona-slotted@{}", slotted.digest);
    store
        .set_quick_session_personas([&slot, &slot, &slot])
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO agent_catalog_hire_fence VALUES (?1,'hire','@example/persona','1',9)",
                [&hired],
            )
        })
        .unwrap();
    store
        .hold_private_persona_edit_for_test(&moving, true)
        .unwrap();

    let fresh = package("fresh", "Fresh.\n");
    let to = |agent| Give::to(&store, agent);
    let create = || new("local:persona-fresh");
    let moving_persona = store.agent_local_persona(&moving).unwrap().unwrap();
    let cases = [
        ("agent_not_head", to(&worker), create(), fresh.clone()),
        ("hire_in_progress", to(&hired), create(), fresh.clone()),
        ("agent_moving", to(&moving), create(), fresh.clone()),
        (
            "configuration_changed",
            Give {
                expected: Inputs {
                    revision: Some(7),
                    ..to(&ann).expected
                },
                ..to(&ann)
            },
            create(),
            fresh.clone(),
        ),
        (
            "configuration_changed",
            Give {
                projection: to(&ann).projection + 2,
                ..to(&ann)
            },
            create(),
            fresh.clone(),
        ),
        (
            "persona_dependency_missing",
            Give {
                refused_offer: Some("persona_dependency_missing"),
                ..to(&ann)
            },
            create(),
            fresh.clone(),
        ),
        (
            "persona_version_exists",
            to(&ann),
            SavePersona::Edit {
                digest: &used.digest,
            },
            old.clone(),
        ),
        (
            "persona_in_move",
            to(&ann),
            SavePersona::Edit {
                digest: &moving_persona.digest,
            },
            package("moving", "Changed.\n"),
        ),
        (
            "persona_slot_ineligible",
            to(&ann),
            SavePersona::Edit {
                digest: &slotted.digest,
            },
            package("slotted", "Changed.\n"),
        ),
    ];
    let before = written(&store);
    for (code, give, intent, bytes) in cases {
        let (compiled, result) = give.save(&store, "refused", intent, &bytes);
        assert!(compiled, "{code}: refused before the compile");
        assert_eq!(result, Err(code));
        assert_eq!(written(&store), before, "{code}");
    }
    assert!(to(&ann).save(&store, "refused", create(), &fresh).1.is_ok());
}

#[test]
fn own_abilities_stay_only_with_a_persona_that_descends_from_the_current_one() {
    let (_scratch, store) = store("persona-for-agent-choices");
    let ann = agent(&store, "ann", AgentRole::Head);
    let other = agent(&store, "other", AgentRole::Head);
    let choose = || {
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT OR IGNORE INTO agent_configuration
                     (agent_id,persona_id,revision,updated_at_ms,updated_by)
                     VALUES (?1,'@example/persona',1,1,'person')",
                    [&ann],
                )?;
                conn.execute(
                    "INSERT OR REPLACE INTO agent_configuration_item
                     (agent_id,kind,item_id,checked,served_by,unticked_tools_json) VALUES
                     (?1,'capability','kept/v1',1,'fixture','[\"outline\"]'),
                     (?1,'capability','gone/v1',1,NULL,NULL),
                     (?1,'skill','notes',0,NULL,NULL),
                     (?1,'flow','@example/flow-own',1,NULL,NULL)",
                    [&ann],
                )
            })
            .unwrap();
        store.agent_configuration(&ann).unwrap().unwrap()
    };
    // The saved choices, without those of the abilities that `dropped` names.
    let expect = |before: &crate::agent_configuration::AgentConfiguration, dropped: &[&str]| {
        let after = store.agent_configuration(&ann).unwrap().unwrap();
        let kept: Vec<_> = before
            .items
            .iter()
            .filter(|item| !dropped.contains(&item.item_id.as_str()))
            .cloned()
            .collect();
        assert_eq!(after.items, kept);
        assert_eq!(after.revision, before.revision + 1);
    };
    let digest = |agent: &str| store.agent_local_persona(agent).unwrap().unwrap().digest;

    // A copy of the Catalog persona that the Fonso has.
    let before = choose();
    let copy = package("copy", "Copy.\n");
    let reply = Give {
        copies_current_catalog: true,
        ..Give::to(&store, &ann)
    }
    .save(&store, "copy", new("local:persona-copy"), &copy)
    .1
    .unwrap();
    assert_eq!(
        reply,
        json!({"digest":copy.digest, "name":"local:persona-copy", "version":1, "agent":{
            "agent_id":ann, "persona":{"package":"local:persona-copy","version":copy.digest},
            "plan_sent":false}})
    );
    expect(&before, &["gone/v1"]);

    // An edit of the persona it has. Another user moves along, as after any edit.
    store
        .import_local_persona_pin_for_test(&other, &copy)
        .unwrap();
    let before = choose();
    let edited = package("copy", "Edited.\n");
    let edit = |digest| SavePersona::Edit { digest };
    Give::to(&store, &ann)
        .save(&store, "edit", edit(&copy.digest), &edited)
        .1
        .unwrap();
    expect(&before, &["gone/v1"]);
    assert_eq!(digest(&ann), edited.digest);
    assert_eq!(digest(&other), edited.digest);
    assert!(store.agent_configuration(&other).unwrap().is_none());

    // A copy of the version that was open before an update of its base.
    let renewed = package("copy", "Renewed.\n");
    assert_eq!(
        store
            .renew_private_persona(&edited.digest, layer(&renewed))
            .unwrap(),
        Renewal::Saved
    );
    assert_eq!(digest(&ann), renewed.digest);
    let before = choose();
    Give::to(&store, &ann)
        .save(
            &store,
            "second",
            SavePersona::New {
                name: "local:persona-second",
                from_digest: Some(&edited.digest),
            },
            &package("second", "Second.\n"),
        )
        .1
        .unwrap();
    expect(&before, &["gone/v1"]);

    // A persona that has nothing to do with the current one.
    for (key, intent, bytes) in [
        (
            "unrelated",
            new("local:persona-unrelated"),
            package("unrelated", "Unrelated.\n"),
        ),
        (
            "foreign",
            SavePersona::New {
                name: "local:persona-foreign",
                from_digest: Some(&copy.digest),
            },
            package("foreign", "Foreign.\n"),
        ),
    ] {
        let before = choose();
        Give::to(&store, &ann)
            .save(&store, key, intent, &bytes)
            .1
            .unwrap();
        expect(&before, &["kept/v1", "gone/v1"]);
    }
}
