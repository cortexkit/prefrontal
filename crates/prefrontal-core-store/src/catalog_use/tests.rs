use super::*;

use crate::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use crate::entorhinal_residence::EntorhinalResidence;
use serde_json::json;

fn open(scratch: &crate::ScratchDir) -> AlfonsoCoreStore {
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "catalog-use",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap()
}

fn held(store: &AlfonsoCoreStore, user: &str, observed_at_ms: i64) {
    store
        .record_entorhinal_residence_with_move_state(
            &EntorhinalResidence {
                agent_id: user.into(),
                status: "held_here".into(),
                holder: Some("fixture".into()),
                holder_box: None,
                holder_name: None,
                epoch: 1,
                observed_at_ms,
            },
            Some(false),
        )
        .unwrap();
}

fn head(store: &AlfonsoCoreStore, name: &str) -> String {
    let machine = store.ensure_local_machine_binding().unwrap();
    let agent = store
        .create_agent_row(&CreateAgentRow {
            name: name.into(),
            tag: "fixture".into(),
            role: AgentRole::Head,
            project_id: Some(name.into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode2,
                address_json: json!({"session":format!("ses_{name}")}).to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id;
    held(store, &agent, 1);
    agent
}

fn pkg(name: &str, incarnation: &str) -> PackageUse {
    PackageUse {
        package: name.into(),
        incarnation: incarnation.into(),
    }
}

fn apply_read(store: &AlfonsoCoreStore, packages: &[PackageUse]) {
    let _applying = store.applying_catalog_read();
    store
        .reconcile_catalog_selections(
            catalog_reconcile::Selections {
                locked: packages
                    .iter()
                    .map(|p| (p.package.clone(), p.incarnation.clone()))
                    .collect(),
                ..Default::default()
            },
            2,
        )
        .unwrap();
    store.publish_catalog_projection(|| {});
}

fn plan(store: &AlfonsoCoreStore, agents: &[(&str, Uses)]) {
    store
        .plan_catalog_uses(
            &store.catalog_projection_version(),
            agents
                .iter()
                .map(|(agent, uses)| Candidate {
                    agent_id: (*agent).into(),
                    inputs: store.catalog_plan_inputs(agent).unwrap(),
                    uses: uses.clone(),
                })
                .collect(),
        )
        .unwrap();
}

fn take(store: &AlfonsoCoreStore, now: i64) -> Request {
    store.next_catalog_use(now).unwrap().unwrap()
}

fn accept(store: &AlfonsoCoreStore, request: &Request) {
    store
        .settle_catalog_use(&request.key, Outcome::Confirmed, 1)
        .unwrap();
}

fn save_persona(store: &AlfonsoCoreStore, user: &str, package: &PackageUse) {
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation) VALUES (?1,?2,1,1,'person',?3)",
                params![user, package.package, package.incarnation],
            )
        })
        .unwrap();
}

fn drain(store: &AlfonsoCoreStore, user: &str) -> bool {
    store
        .with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let ready = drain_for_freeze(&tx, user, "cut", 1, 200)?;
            tx.commit()?;
            Ok(ready)
        })
        .unwrap()
}

#[test]
fn late_timed_out_use_set_replays_before_startup_sync() {
    let scratch = crate::ScratchDir::new("catalog-use-late-set");
    let store = open(&scratch);
    let user = head(&store, "late-set");
    let skill = pkg("@example/skill", "initial");
    apply_read(&store, std::slice::from_ref(&skill));
    let empty = Uses::default();
    plan(&store, &[(&user, empty.clone())]);
    accept(&store, &take(&store, 10));

    plan(
        &store,
        &[(
            &user,
            Uses {
                skills: BTreeSet::from([skill.clone()]),
                ..Uses::default()
            },
        )],
    );
    let unanswered = take(&store, 11);
    assert_eq!(
        unanswered.operation,
        Operation::Set {
            user: user.clone(),
            package: skill.clone()
        }
    );
    store
        .settle_catalog_use(&unanswered.key, Outcome::Retry, 11)
        .unwrap();
    drop(store);

    let store = open(&scratch);
    apply_read(&store, std::slice::from_ref(&skill));
    plan(&store, &[(&user, empty.clone())]);
    assert!(store.next_catalog_use(260).unwrap().is_none());
    let retry = take(&store, 261);
    assert_eq!(
        retry, unanswered,
        "the late set cannot be overtaken by startup sync"
    );
    accept(&store, &retry);
    plan(&store, &[(&user, empty.clone())]);
    let sync = take(&store, 262);
    assert_ne!(sync.key, unanswered.key);
    assert_eq!(
        sync.operation,
        Operation::Sync {
            users: BTreeMap::from([(user, empty)]),
            seen: vec![skill]
        }
    );
}

#[test]
fn retired_heads_settle_detaches_once_without_promoting_them() {
    let scratch = crate::ScratchDir::new("catalog-use-retired-detach");
    let store = open(&scratch);
    let queued = head(&store, "queued-before-retirement");
    let unpromoted = head(&store, "retired-before-promotion");
    let persona = pkg("@example/persona", "old");

    save_persona(&store, &queued, &persona);
    apply_read(&store, &[]);
    plan(&store, &[]);
    assert_eq!(store.next_catalog_use_retry().unwrap(), Some(0));

    save_persona(&store, &unpromoted, &persona);
    apply_read(&store, &[]);
    assert_eq!(store.catalog_detach_clears().unwrap().len(), 2);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=3 WHERE agent_id IN (?1,?2)",
                [&queued, &unpromoted],
            )
        })
        .unwrap();
    assert!(store.catalog_use_agents().unwrap().is_empty());

    drop(store);
    let store = open(&scratch);
    apply_read(&store, &[]);
    let feed = store.change_feed().subscribe(Some(INPUT_TABLES));
    plan(&store, &[]);
    assert!(feed.take().is_none(), "retirement prevents promotion");
    assert!(store.next_catalog_use(10).unwrap().is_none());
    assert!(feed.take().is_some(), "settling the detaches commits once");
    assert!(store.catalog_detach_clears().unwrap().is_empty());
    for now in 11..31 {
        plan(&store, &[]);
        assert!(store.next_catalog_use(now).unwrap().is_none());
        assert!(store.next_catalog_use_retry().unwrap().is_none());
        assert!(feed.take().is_none(), "idle passes do not wake the feed");
    }
}

#[test]
fn live_head_dispatches_and_settles_a_detach() {
    let scratch = crate::ScratchDir::new("catalog-use-live-detach");
    let store = open(&scratch);
    let user = head(&store, "live-detach");
    let persona = pkg("@example/persona", "old");
    save_persona(&store, &user, &persona);
    apply_read(&store, &[]);
    plan(&store, &[]);
    let request = take(&store, 10);
    assert_eq!(
        request.operation,
        Operation::Clear {
            user,
            package: persona
        }
    );
    accept(&store, &request);
    assert!(store.catalog_detach_clears().unwrap().is_empty());
    assert!(store.next_catalog_use_retry().unwrap().is_none());
}

#[test]
fn detach_use_clear_refused_then_resynced_with_a_new_key() {
    let scratch = crate::ScratchDir::new("catalog-use-detach-refused");
    let store = open(&scratch);
    let user = head(&store, "detach-refused");
    let persona = pkg("@example/persona", "removed");
    save_persona(&store, &user, &persona);
    apply_read(&store, &[]);
    drop(store);

    let store = open(&scratch);
    apply_read(&store, &[]);
    let input = [(&*user, Uses::default())];
    plan(&store, &input);
    let clear = take(&store, 10);
    assert_eq!(
        clear.operation,
        Operation::Clear {
            user: user.clone(),
            package: persona
        }
    );
    store
        .settle_catalog_use(&clear.key, Outcome::ReadAgain, 11)
        .unwrap();
    assert!(store.catalog_detach_clears().unwrap().is_empty());
    plan(&store, &input);
    assert!(
        store.next_catalog_use(12).unwrap().is_none(),
        "wait for an applied reread"
    );

    apply_read(&store, &[]);
    plan(&store, &input);
    let sync = take(&store, 13);
    assert_ne!(sync.key, clear.key);
    assert_eq!(
        sync.operation,
        Operation::Sync {
            users: BTreeMap::from([(user, Uses::default())]),
            seen: vec![]
        }
    );
}

#[test]
fn detach_before_freeze_drains_and_detach_after_freeze_waits_for_reconcile() {
    let scratch = crate::ScratchDir::new("catalog-use-freeze");
    let store = open(&scratch);
    let user = head(&store, "detach-before-freeze");
    let persona = pkg("@example/persona", "old");
    save_persona(&store, &user, &persona);
    apply_read(&store, &[]);
    assert!(!drain(&store, &user));
    plan(&store, &[]);
    let clear = take(&store, 201);
    assert!(matches!(clear.operation, Operation::Clear { .. }));
    accept(&store, &clear);
    assert!(drain(&store, &user));

    let persona = pkg("@example/other-persona", "old");
    let incoming = head(&store, "detach-after-freeze");
    save_persona(&store, &incoming, &persona);
    apply_read(&store, std::slice::from_ref(&persona));
    plan(
        &store,
        &[(
            &incoming,
            Uses {
                persona: Some(persona.clone()),
                ..Uses::default()
            },
        )],
    );
    let open = take(&store, 202);
    assert!(!drain(&store, &incoming));
    apply_read(&store, &[]);
    assert_eq!(
        store
            .agent_configuration(&incoming)
            .unwrap()
            .unwrap()
            .persona_id,
        persona.package
    );
    assert!(store.catalog_detach_clears().unwrap().is_empty());
    accept(&store, &open);

    assert!(store
        .abort_agent_move(
            &incoming,
            "cut",
            &json!({}),
            &json!({}),
            &json!({}),
            203,
            None
        )
        .unwrap());
    let row = store.agent_configuration(&incoming).unwrap().unwrap();
    assert_eq!(
        (row.persona_id, row.persona_incarnation),
        (persona.package.clone(), None)
    );
    assert!(
        store.catalog_detach_clears().unwrap().is_empty(),
        "the full sync repairs the detached selection"
    );
    let input = [(&*incoming, Uses::default())];
    plan(&store, &input);
    assert!(
        store.next_catalog_use(203).unwrap().is_none(),
        "abort waits for a new non-moving residence observation"
    );
    held(&store, &incoming, 204);
    plan(&store, &input);
    let sync = take(&store, 204);
    assert_eq!(
        sync.operation,
        Operation::Sync {
            users: BTreeMap::from([(incoming.clone(), Uses::default())]),
            seen: vec![]
        }
    );
    accept(&store, &sync);
    plan(&store, &input);
    assert!(store.next_catalog_use(205).unwrap().is_none());
}

#[test]
fn another_user_on_a_refused_page_resumes_while_the_moving_user_is_held() {
    let scratch = crate::ScratchDir::new("catalog-use-move-page");
    let store = open(&scratch);
    let moving = head(&store, "moving");
    let staying = head(&store, "staying");
    let missing = head(&store, "missing");
    apply_read(&store, &[]);
    let candidates = [
        (&*moving, Uses::default()),
        (&*staying, Uses::default()),
        (&*missing, Uses::default()),
    ];
    plan(&store, &candidates);
    let page = take(&store, 10);
    assert!(!drain(&store, &moving));
    store
        .settle_catalog_use(
            &page.key,
            Outcome::NotResident(BTreeSet::from([moving.clone()])),
            11,
        )
        .unwrap();
    assert!(
        drain(&store, &moving),
        "a held report no longer blocks the move"
    );
    plan(&store, &candidates);
    let rest = take(&store, 12);
    assert_ne!(rest.key, page.key);
    assert_eq!(
        rest.operation,
        Operation::Sync {
            users: BTreeMap::from([
                (staying.clone(), Uses::default()),
                (missing.clone(), Uses::default()),
            ]),
            seen: vec![]
        }
    );
    store
        .settle_catalog_use(
            &rest.key,
            Outcome::Missing(BTreeSet::from([missing.clone()])),
            13,
        )
        .unwrap();
    plan(&store, &candidates);
    let alone = take(&store, 14);
    assert_eq!(
        alone.operation,
        Operation::Sync {
            users: BTreeMap::from([(staying.clone(), Uses::default())]),
            seen: vec![]
        }
    );
    accept(&store, &alone);
    plan(&store, &candidates);
    assert!(store.next_catalog_use(15).unwrap().is_none());

    held(&store, &moving, 16);
    plan(&store, &candidates);
    let resumed = take(&store, 17);
    assert_eq!(
        resumed.operation,
        Operation::Sync {
            users: BTreeMap::from([(moving.clone(), Uses::default())]),
            seen: vec![]
        }
    );
    accept(&store, &resumed);
    store.with_conn(|c| release_agent(c, &moving)).unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE entorhinal_residence SET status='held_elsewhere' WHERE agent_id=?1",
                [&moving],
            )
        })
        .unwrap();
    plan(&store, &candidates);
    assert!(store.next_catalog_use(18).unwrap().is_none());
}

#[test]
fn pages_split_only_between_users_at_256_uses() {
    let scratch = crate::ScratchDir::new("catalog-use-pages");
    let store = open(&scratch);
    let users = [
        head(&store, "pins-200"),
        head(&store, "pins-56"),
        head(&store, "pins-1"),
    ];
    let skills: Vec<_> = (0..200)
        .map(|i| pkg(&format!("@example/pin-{i}"), "initial"))
        .collect();
    let role = pkg("@example/unserved-role", "also-locked");
    let mut locked = skills.clone();
    locked.push(role.clone());
    apply_read(&store, &locked);
    let candidates = [&users[0], &users[1], &users[2]]
        .into_iter()
        .zip([200, 56, 1])
        .map(|(user, n)| {
            (
                user.as_str(),
                Uses {
                    skills: skills.iter().take(n).cloned().collect(),
                    ..Uses::default()
                },
            )
        })
        .collect::<Vec<_>>();
    plan(&store, &candidates);
    for (count, expected) in [(256, &users[..2]), (1, &users[2..])] {
        let request = take(&store, 10);
        let Operation::Sync { users, seen } = &request.operation else {
            panic!("expected sync")
        };
        assert_eq!(
            users.keys().collect::<BTreeSet<_>>(),
            expected.iter().collect()
        );
        assert_eq!(
            users
                .values()
                .map(|uses| uses.packages().count())
                .sum::<usize>(),
            count
        );
        assert!(seen.contains(&role));
        assert_eq!(seen.len(), locked.len());
        accept(&store, &request);
    }
    assert!(store.next_catalog_use(10).unwrap().is_none());
}

#[test]
fn move_in_before_first_read_sends_one_reconciled_full_sync() {
    let scratch = crate::ScratchDir::new("catalog-use-move-in");
    let store = open(&scratch);
    let user = head(&store, "moved-in");
    let recorded = pkg("@example/persona", "source-incarnation");
    let installed = pkg("@example/persona", "destination-incarnation");
    save_persona(&store, &user, &recorded);
    store
        .with_conn(|c| store.reconcile_catalog_move(c, &user, 5))
        .unwrap();
    plan(
        &store,
        &[(
            &user,
            Uses {
                persona: Some(recorded),
                ..Uses::default()
            },
        )],
    );
    assert!(store.next_catalog_use(6).unwrap().is_none());

    apply_read(&store, std::slice::from_ref(&installed));
    let row = store.agent_configuration(&user).unwrap().unwrap();
    assert_eq!(
        (row.persona_id, row.persona_incarnation),
        (
            installed.package.clone(),
            Some(installed.incarnation.clone())
        )
    );
    assert!(store.catalog_detach_clears().unwrap().is_empty());
    let uses = Uses {
        persona: Some(installed.clone()),
        ..Uses::default()
    };
    let input = [(&*user, uses.clone())];
    plan(&store, &input);
    let sync = take(&store, 7);
    assert_eq!(
        sync.operation,
        Operation::Sync {
            users: BTreeMap::from([(user.clone(), uses)]),
            seen: vec![installed]
        }
    );
    accept(&store, &sync);
    plan(&store, &input);
    assert!(store.next_catalog_use(8).unwrap().is_none());
}
