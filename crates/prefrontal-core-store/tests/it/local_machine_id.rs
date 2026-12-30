//! The local machine row takes the daemon's machine id: re-keyed with every
//! reference in one transaction, refused rather than invented when the daemon
//! predates the id, and store-minted ids carry 64 random bits.

use prefrontal_core_store::agent_registry::{
    AgentRegistryError, AgentResidence, AgentRole, CreateAgentRow, LocalMachineAdoption,
    LocalMachineIdSource, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::{params, Connection};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// A fixed machine id keeps the HELLO_ACK identity assertions deterministic.
const DAEMON_MACHINE_ID: &str = "00000000000000000000000000000101";

static N: AtomicU64 = AtomicU64::new(0);

fn fresh_store(label: &str) -> (PathBuf, AlfonsoCoreStore) {
    let n = N.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let dir = prefrontal_core_store::scratch_root().join(format!(
        "local-machine-id-{label}-{}-{nanos}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("store.db");
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        "prefrontal-core-local-machine-id-test",
        db.to_string_lossy().to_string(),
    ))
    .expect("open prefrontal-core store");
    (db, store)
}

fn create_resident_agent(store: &AlfonsoCoreStore, machine_id: &str, session: &str) -> String {
    store
        .create_agent_row(&CreateAgentRow {
            name: format!("Resident {session}"),
            tag: format!("resident-{session}"),
            role: AgentRole::Head,
            project_id: Some("pj-local-machine".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine_id.to_owned(),
                harness: ResidenceHarness::OpenCode,
                address_json: format!(
                    r#"{{"server":"local-server","session":"{session}","version":1}}"#
                ),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id
}

fn insert_completed_flip(db: &PathBuf, agent_id: &str, destination: &str) {
    Connection::open(db)
        .unwrap()
        .execute(
            "INSERT INTO residence_flip(
                agent_id, flip_id, canonical_input_hash, starting_epoch,
                destination_machine_id, destination_harness, destination_address_json,
                mode, phase, started_at_ms, updated_at_ms)
             VALUES (?1, 'flip-1', ?2, 0, ?3, 'opencode',
                '{\"server\":\"local-server\",\"session\":\"s\",\"version\":1}',
                'graceful', 'prepared', 1, 1)",
            params![agent_id, "0".repeat(64), destination],
        )
        .unwrap();
}

fn count(db: &PathBuf, sql: &str, value: &str) -> i64 {
    Connection::open(db)
        .unwrap()
        .query_row(sql, params![value], |row| row.get(0))
        .unwrap()
}

fn foreign_key_violations(db: &PathBuf) -> i64 {
    Connection::open(db)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |row| {
            row.get(0)
        })
        .unwrap()
}

#[test]
fn daemon_machine_id_rekeys_the_local_row_and_every_reference() {
    let (db, store) = fresh_store("rekey");
    // A store from before the daemon owned the id: its local row was self-minted.
    let old_id = store.ensure_local_machine_binding().unwrap().machine_id;
    assert_ne!(old_id, DAEMON_MACHINE_ID);
    let agent_id = create_resident_agent(&store, &old_id, "rekeyed");
    insert_completed_flip(&db, &agent_id, &old_id);
    let c = Connection::open(&db).unwrap();
    c.execute("INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms) VALUES('cut',?1,'[]','none',1)", [&agent_id]).unwrap();
    c.execute("INSERT INTO agent_move_incoming(cut_id,agent_id,phase,plan_json,plan_identity,project_root,staged_name) VALUES('cut',?1,'adopting','{}','plan','/fixture','stage')", [&agent_id]).unwrap();
    c.execute(
        "INSERT INTO agent_move_incoming_fence VALUES(?1,'cut',?2,0)",
        params![agent_id, old_id],
    )
    .unwrap();
    drop(c);

    let adoption = store
        .adopt_daemon_machine_id(DAEMON_MACHINE_ID, 42)
        .unwrap();

    assert_eq!(
        adoption,
        LocalMachineAdoption::Rekeyed {
            from: old_id.clone(),
            agents: 1,
            residence_flips: 1,
            harness_instances: 0,
        }
    );
    assert_eq!(
        store.ensure_local_machine_binding().unwrap().machine_id,
        DAEMON_MACHINE_ID,
        "the local machine is named by the daemon's id"
    );
    assert_eq!(
        store.local_machine_id_source(),
        LocalMachineIdSource::Daemon(DAEMON_MACHINE_ID.to_owned())
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM agent WHERE residence_machine_id=?1",
            DAEMON_MACHINE_ID
        ),
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM agent_move_incoming_fence WHERE machine_id=?1",
            DAEMON_MACHINE_ID
        ),
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM residence_flip WHERE destination_machine_id=?1",
            DAEMON_MACHINE_ID
        ),
        1
    );
    for sql in [
        "SELECT COUNT(*) FROM machine_binding WHERE machine_id=?1",
        "SELECT COUNT(*) FROM agent WHERE residence_machine_id=?1",
        "SELECT COUNT(*) FROM residence_flip WHERE destination_machine_id=?1",
        "SELECT COUNT(*) FROM agent_move_incoming_fence WHERE machine_id=?1",
    ] {
        assert_eq!(
            count(&db, sql, &old_id),
            0,
            "{sql} still names the retired id"
        );
    }
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM local_machine_id_history WHERE retired_machine_id=?1 AND adopted_machine_id='00000000000000000000000000000101' AND adopted_at_ms=42",
            &old_id
        ),
        1,
        "the retired id is remembered for historical copies"
    );
    assert_eq!(foreign_key_violations(&db), 0);

    // Registering again with the same id changes nothing.
    assert_eq!(
        store
            .adopt_daemon_machine_id(DAEMON_MACHINE_ID, 43)
            .unwrap(),
        LocalMachineAdoption::Unchanged
    );
}

#[test]
fn unchanged_daemon_machine_id_skips_the_foreign_key_check() {
    static DENIED_COUNTS: AtomicUsize = AtomicUsize::new(0);
    let (db, store) = fresh_store("unchanged-no-fk-check");
    store.adopt_daemon_machine_id(DAEMON_MACHINE_ID, 1).unwrap();

    // The adoption path's only COUNT is the store-wide foreign key check.
    // Denying it proves unchanged adoption never attempts that query.
    store.deny_sql_function("count", &DENIED_COUNTS);
    assert_eq!(
        store.adopt_daemon_machine_id(DAEMON_MACHINE_ID, 2).unwrap(),
        LocalMachineAdoption::Unchanged
    );
    assert_eq!(DENIED_COUNTS.load(Ordering::SeqCst), 0);

    // A real rekey is the positive control: it must reach the same check.
    let adopted = "0123456789abcdef0123456789abcdef";
    assert!(store.adopt_daemon_machine_id(adopted, 3).is_err());
    assert_eq!(DENIED_COUNTS.load(Ordering::SeqCst), 1);
    store.clear_sql_fault();
    assert_eq!(
        store.ensure_local_machine_binding().unwrap().machine_id,
        DAEMON_MACHINE_ID
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM local_machine_id_history WHERE retired_machine_id=?1",
            DAEMON_MACHINE_ID
        ),
        0,
        "the refused rekey rolls back its history entry"
    );
}

#[test]
fn daemon_machine_id_rekey_refuses_foreign_key_violations() {
    let (db, store) = fresh_store("rekey-fk-violation");
    let old_id = store.ensure_local_machine_binding().unwrap().machine_id;
    let agent_id = create_resident_agent(&store, &old_id, "fk-violation");
    insert_completed_flip(&db, &agent_id, &old_id);
    // Seed an unrelated dangling reference without disabling the store's own
    // foreign key enforcement. The global rekey check must still find it.
    Connection::open(&db)
        .unwrap()
        .execute_batch(
            "PRAGMA foreign_keys=OFF;
             UPDATE residence_flip SET destination_machine_id='missing-machine'
             WHERE flip_id='flip-1'",
        )
        .unwrap();
    assert_eq!(foreign_key_violations(&db), 1);

    let error = store
        .adopt_daemon_machine_id(DAEMON_MACHINE_ID, 42)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("adopting the daemon machine id would leave 1 foreign key violation(s)"),
        "{error}"
    );
    assert_eq!(
        store.ensure_local_machine_binding().unwrap().machine_id,
        old_id
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM agent WHERE residence_machine_id=?1",
            &old_id
        ),
        1,
        "the refused rekey rolls back residence references"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM local_machine_id_history WHERE retired_machine_id=?1",
            &old_id
        ),
        0,
        "the refused rekey rolls back its history entry"
    );
    assert_eq!(foreign_key_violations(&db), 1);
}

#[test]
fn daemon_machine_id_names_a_store_without_a_local_row() {
    let (db, store) = fresh_store("fresh");
    assert_eq!(
        store.adopt_daemon_machine_id(DAEMON_MACHINE_ID, 1).unwrap(),
        LocalMachineAdoption::Created
    );
    assert_eq!(
        store.ensure_local_machine_binding().unwrap().machine_id,
        DAEMON_MACHINE_ID
    );
    assert_eq!(foreign_key_violations(&db), 0);
}

#[test]
fn an_operator_adopt_moves_the_local_row_again() {
    let (db, store) = fresh_store("readopt");
    store.adopt_daemon_machine_id(DAEMON_MACHINE_ID, 1).unwrap();
    let agent_id = create_resident_agent(&store, DAEMON_MACHINE_ID, "readopt");
    let adopted = "0123456789abcdef0123456789abcdef";
    assert!(matches!(
        store.adopt_daemon_machine_id(adopted, 2).unwrap(),
        LocalMachineAdoption::Rekeyed { agents: 1, .. }
    ));
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM agent WHERE agent_id=?1 AND residence_machine_id='0123456789abcdef0123456789abcdef'", &agent_id),
        1
    );
    // Going back to the first id makes it live again rather than retired.
    store.adopt_daemon_machine_id(DAEMON_MACHINE_ID, 3).unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM local_machine_id_history WHERE retired_machine_id=?1",
            DAEMON_MACHINE_ID
        ),
        0
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM local_machine_id_history WHERE retired_machine_id=?1",
            adopted
        ),
        1
    );
    assert_eq!(foreign_key_violations(&db), 0);
}

#[test]
fn an_older_daemon_keeps_the_stored_id() {
    let (_db, store) = fresh_store("older-keeps");
    let stored = store.ensure_local_machine_binding().unwrap().machine_id;
    store.record_daemon_predates_machine_id();
    assert_eq!(
        store.ensure_local_machine_binding().unwrap().machine_id,
        stored
    );
}

#[test]
fn an_older_daemon_never_gets_an_invented_id() {
    let (db, store) = fresh_store("older-refuses");
    store.record_daemon_predates_machine_id();
    assert_eq!(
        store.ensure_local_machine_binding(),
        Err(AgentRegistryError::LocalMachineIdUnavailable)
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM machine_binding WHERE binding_kind=?1",
            "local"
        ),
        0
    );
}

#[test]
fn a_malformed_daemon_machine_id_is_refused() {
    let (_db, store) = fresh_store("malformed");
    for malformed in [
        "0A1B2C3D4E5F60718293A4B5C6D7E8F9",
        "0a1b2c3d",
        "machine_9fa3bad8",
    ] {
        assert!(matches!(
            store.adopt_daemon_machine_id(malformed, 1),
            Err(AgentRegistryError::InvalidLocalMachineId { .. })
        ));
    }
    assert_eq!(
        store.local_machine_id_source(),
        LocalMachineIdSource::Unregistered
    );
}

#[test]
fn store_minted_ids_carry_64_random_bits() {
    let (_db, store) = fresh_store("mint-width");
    let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
    let agent_id = create_resident_agent(&store, &machine_id, "mint-width");
    for (prefix, id) in [("machine_", &machine_id), ("agent_", &agent_id)] {
        let hex = id.strip_prefix(prefix).unwrap_or_else(|| panic!("{id}"));
        assert_eq!(hex.len(), 16, "{id} carries 8 random bytes");
        assert!(hex.bytes().all(|byte| byte.is_ascii_hexdigit()), "{id}");
    }
}
