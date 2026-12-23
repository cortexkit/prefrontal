use std::ffi::{c_void, CStr};
use std::sync::atomic::Ordering;
use std::time::Instant;

use rusqlite::{ffi, params, Connection};
use serde_json::json;

use super::{import_pin, records, AuthoringRefusal, LocalPersona, LocalPersonaBytes};
use super::{PrivatePersonaAgentUse, PrivatePersonaSlotUse, PrivatePersonaUsers};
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

fn slot(bytes: &LocalPersonaBytes) -> String {
    let name = bytes.checked_package().unwrap().name;
    format!("{name}@{}", bytes.digest)
}

/// Stores each version in order (later versions of a name join its lineage),
/// then pins agents and names them in the identity replica.
fn seed(
    store: &AlfonsoCoreStore,
    versions: &[&LocalPersonaBytes],
    pins: &[(&str, &str, &LocalPersonaBytes)],
) {
    store
        .with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            for bytes in versions {
                records::import_package(&tx, bytes, 1)?;
            }
            for (agent, _, bytes) in pins {
                import_pin(&tx, agent, bytes, 1)?;
            }
            tx.commit()
        })
        .unwrap();
    // Agent rows go through the board write path, whose triggers record agent changes.
    let cut = store.is_agent_identity_cut();
    store
        .with_board_write_for_test(|conn| {
            for (agent, name, _) in pins {
                name_agent(conn, cut, agent, name)?;
            }
            Ok(())
        })
        .unwrap();
}

/// Registers an agent under `name` in whichever table backs the `agent` view.
fn name_agent(conn: &Connection, cut: bool, agent: &str, name: &str) -> rusqlite::Result<usize> {
    let sql = if cut {
        "INSERT INTO agent_identity_replica_agent (agent_id,name,name_version,name_normalization_version,tag,labels_json,role,created_at_ms,updated_at_ms,generation,row_json)
         VALUES (?1,?2,1,1,'test','[]','assistant',1,1,1,'{}')"
    } else {
        "INSERT INTO agent (agent_id,name,tag,role,created_at_ms,updated_at_ms)
         VALUES (?1,?2,'test','assistant',1,1)"
    };
    conn.execute(sql, params![agent, name])
}

fn users(store: &AlfonsoCoreStore, bytes: &LocalPersonaBytes) -> PrivatePersonaUsers {
    store
        .private_persona_with_users(&bytes.digest)
        .unwrap()
        .unwrap()
        .1
}

fn agent(agent_id: &str, name: &str, version: i64) -> PrivatePersonaAgentUse {
    PrivatePersonaAgentUse {
        agent_id: agent_id.into(),
        name: Some(name.into()),
        version,
    }
}

#[test]
fn delete_refusal_and_users_read_the_same_uses() {
    let (_scratch, store) = store("private-persona-users-shared");
    let used = package("used", "Used.\n");
    let other = package("other", "Other.\n");
    seed(
        &store,
        &[&used, &other],
        &[
            ("agent-b", "Zed", &used),
            ("agent-a", "Ann", &used),
            ("agent-c", "Cy", &other),
        ],
    );
    store
        .set_quick_session_personas([&slot(&used), &slot(&other), &slot(&used)])
        .unwrap();

    let refused = store
        .delete_private_persona::<()>("delete", "params", Ok(&used.digest))
        .unwrap();
    let Err(AuthoringRefusal::InUse { agents, slots }) = refused else {
        panic!("a used persona must be refused delete");
    };
    assert_eq!(agents, ["agent-a", "agent-b"]);
    assert_eq!(slots, [0, 2]);

    let listed = users(&store, &used);
    assert_eq!(
        listed,
        PrivatePersonaUsers {
            agents: vec![agent("agent-a", "Ann", 1), agent("agent-b", "Zed", 1)],
            slots: vec![
                PrivatePersonaSlotUse {
                    slot: 0,
                    version: 1
                },
                PrivatePersonaSlotUse {
                    slot: 2,
                    version: 1
                },
            ],
        }
    );
    let mut listed_ids: Vec<_> = listed.agents.iter().map(|a| a.agent_id.clone()).collect();
    listed_ids.sort();
    assert_eq!(listed_ids, agents);
    assert_eq!(
        listed.slots.iter().map(|s| s.slot).collect::<Vec<_>>(),
        slots
    );
}

#[test]
fn users_of_an_older_version_appear_on_every_version_and_unused_rows_are_empty() {
    let (_scratch, store) = store("private-persona-users-older");
    let v1 = package("notes", "First.\n");
    let v2 = package("notes", "Second.\n");
    let unused = package("unused", "Nobody.\n");
    seed(&store, &[&v1, &v2, &unused], &[("agent-a", "Ann", &v1)]);
    store
        .set_quick_session_personas([&slot(&v1), "@cortexkit/persona-base@1.0.0", &slot(&v2)])
        .unwrap();

    let expected = PrivatePersonaUsers {
        agents: vec![agent("agent-a", "Ann", 1)],
        slots: vec![
            PrivatePersonaSlotUse {
                slot: 0,
                version: 1,
            },
            PrivatePersonaSlotUse {
                slot: 2,
                version: 2,
            },
        ],
    };
    let listed = store.private_personas_with_users().unwrap();
    assert_eq!(listed.len(), 3);
    for (row, users) in &listed {
        if row.bytes.digest == unused.digest {
            assert_eq!(users, &PrivatePersonaUsers::default());
        } else {
            assert_eq!(users, &expected, "version {}", row.version);
        }
    }
    let (latest, _) = listed
        .iter()
        .find(|(row, _)| row.bytes.digest == v2.digest)
        .unwrap();
    assert!(latest.latest);
    assert_eq!(users(&store, &v2), expected);
    assert_eq!(users(&store, &unused), PrivatePersonaUsers::default());
}

unsafe extern "C" fn record_statement(
    _: u32,
    statements: *mut c_void,
    statement: *mut c_void,
    _: *mut c_void,
) -> i32 {
    let sql = ffi::sqlite3_sql(statement.cast());
    if !sql.is_null() {
        (*statements.cast::<Vec<String>>())
            .push(CStr::from_ptr(sql).to_string_lossy().into_owned());
    }
    0
}

#[test]
fn listing_users_for_many_personas_runs_one_uses_statement() {
    const LINEAGES: usize = 300;
    const VERSIONS: usize = 3;
    const AGENTS: usize = 200;
    let (_scratch, store) = store("private-persona-users-measure");
    let versions: Vec<_> = (0..LINEAGES)
        .flat_map(|lineage| {
            (0..VERSIONS)
                .map(move |version| package(&format!("p{lineage}"), &format!("v{version}\n")))
        })
        .collect();
    let names: Vec<_> = (0..AGENTS)
        .map(|i| (format!("agent-{i}"), format!("Fonso {i}")))
        .collect();
    // Pin agents across lineages and versions, including older ones.
    let pins: Vec<_> = names
        .iter()
        .enumerate()
        .map(|(i, (id, name))| {
            (
                id.as_str(),
                name.as_str(),
                &versions[(i * 7) % versions.len()],
            )
        })
        .collect();
    seed(&store, &versions.iter().collect::<Vec<_>>(), &pins);
    store
        .set_quick_session_personas([
            &slot(&versions[0]),
            &slot(&versions[4]),
            &slot(&versions[8]),
        ])
        .unwrap();

    // Route the read through the writer handle so one trace sees every statement.
    store
        .legacy_reads_for_measurement
        .store(true, Ordering::Relaxed);
    let mut statements = Vec::<String>::new();
    let trace = |enable: bool, statements: *mut Vec<String>| {
        store
            .with_conn(|conn| {
                conn.flush_prepared_statement_cache();
                let callback =
                    enable.then_some(record_statement as unsafe extern "C" fn(_, _, _, _) -> _);
                let mask = if enable { ffi::SQLITE_TRACE_PROFILE } else { 0 };
                let rc = unsafe {
                    ffi::sqlite3_trace_v2(conn.handle(), mask as u32, callback, statements.cast())
                };
                assert_eq!(rc, ffi::SQLITE_OK);
                Ok(())
            })
            .unwrap();
    };
    trace(true, &mut statements as *mut _);
    let started = Instant::now();
    let listed = store.private_personas_with_users().unwrap();
    let elapsed = started.elapsed();
    trace(false, std::ptr::null_mut());
    store
        .legacy_reads_for_measurement
        .store(false, Ordering::Relaxed);

    assert_eq!(listed.len(), LINEAGES * VERSIONS);
    let agents: usize = listed.iter().map(|(_, users)| users.agents.len()).sum();
    // Each pinned agent appears once on every version of its lineage.
    assert_eq!(agents, AGENTS * VERSIONS);
    let persona_statements: Vec<_> = statements
        .iter()
        .filter(|sql| sql.contains("private_persona"))
        .collect();
    assert_eq!(persona_statements.len(), 2, "{persona_statements:#?}");
    assert_eq!(
        persona_statements
            .iter()
            .filter(|sql| sql.contains("private_persona_pin"))
            .count(),
        1
    );
    println!(
        "listed {} versions with {} pinned agents in {elapsed:?}",
        listed.len(),
        AGENTS
    );
    assert!(elapsed.as_secs() < 5, "listing took {elapsed:?}");
}

/// Marks an agent as Entorhinal does when it was retired or merged away.
fn end_agent(store: &AlfonsoCoreStore, agent: &str, reason: &str, into: Option<&str>) {
    let table = if store.is_agent_identity_cut() {
        "agent_identity_replica_agent"
    } else {
        "agent"
    };
    let changed = store
        .with_board_write_for_test(|conn| {
            conn.execute(
                &format!(
                    "UPDATE {table} SET terminal_reason=?2,terminal_at_ms=2,merged_into_agent_id=?3
                     WHERE agent_id=?1"
                ),
                params![agent, reason, into],
            )
        })
        .unwrap();
    assert_eq!(changed, 1);
}

fn pinned(store: &AlfonsoCoreStore) -> Vec<String> {
    store
        .with_read(|conn| {
            conn.prepare("SELECT agent_id FROM private_persona_pin ORDER BY agent_id")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .unwrap()
}

#[test]
fn a_retired_or_merged_fonso_no_longer_holds_its_private_persona() {
    let (_scratch, store) = store("private-persona-users-retired");
    let persona = package("trial", "Trial.\n");
    let other = package("other", "Other.\n");
    seed(
        &store,
        &[&persona, &other],
        &[
            ("agent-live", "Ann", &persona),
            ("agent-merged", "Cy", &persona),
            ("agent-retired", "Zed", &persona),
            ("agent-retired-too", "Bo", &other),
        ],
    );
    end_agent(&store, "agent-retired", "deleted", None);
    end_agent(&store, "agent-retired-too", "deleted", None);
    end_agent(&store, "agent-merged", "merged", Some("agent-live"));

    let delete = |key: &str| {
        store
            .delete_private_persona::<()>(key, "params", Ok(&persona.digest))
            .unwrap()
    };
    assert_eq!(
        users(&store, &persona).agents,
        [agent("agent-live", "Ann", 1)]
    );
    let Err(AuthoringRefusal::InUse { agents, slots }) = delete("live") else {
        panic!("a live Fonso still uses the persona");
    };
    assert_eq!((agents, slots), (vec!["agent-live".to_owned()], vec![]));
    assert_eq!(pinned(&store).len(), 4, "a refused delete changes nothing");

    end_agent(&store, "agent-live", "deleted", None);
    assert!(delete("ended").is_ok());
    assert!(store.private_persona(&persona.digest).unwrap().is_none());
    assert_eq!(pinned(&store), ["agent-retired-too"]);
}

#[test]
fn a_fonso_that_can_come_back_holds_its_private_persona() {
    let (_scratch, store) = store("private-persona-users-return");
    let persona = package("kept", "Kept.\n");
    let agents = ["agent-archived", "agent-elsewhere", "agent-moving"];
    seed(
        &store,
        &[&persona],
        &agents.map(|agent| (agent, agent, &persona)),
    );
    store
        .with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            // As after a hire that is still being set up, or a registry that lost
            // the row for now: there is a pin, and no agent.
            import_pin(&tx, "agent-missing", &persona, 1)?;
            for (agent, status) in [
                ("agent-archived", "archived"),
                ("agent-elsewhere", "held_elsewhere"),
            ] {
                tx.execute(
                    "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
                     VALUES (?1,?2,1,1)",
                    [agent, status],
                )?;
            }
            tx.commit()
        })
        .unwrap();
    #[cfg(feature = "fault-seams")]
    store
        .hold_private_persona_edit_for_test("agent-moving", true)
        .unwrap();

    let refused = store
        .delete_private_persona::<()>("delete", "params", Ok(&persona.digest))
        .unwrap();
    let Err(AuthoringRefusal::InUse { agents: held, .. }) = refused else {
        panic!("a Fonso that can come back needs its persona");
    };
    assert_eq!(
        held,
        [
            "agent-archived",
            "agent-elsewhere",
            "agent-missing",
            "agent-moving"
        ]
    );
    assert_eq!(pinned(&store).len(), 4);
}
