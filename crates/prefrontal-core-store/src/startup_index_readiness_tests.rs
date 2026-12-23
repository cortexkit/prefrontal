use std::collections::BTreeSet;
use std::ffi::{c_int, c_uint, c_void, CStr};

use proc_macro2::{Delimiter, TokenStream, TokenTree};

use super::*;
use crate::peer_messages::{directory_for_external_session, has_harness_instance_table};
use crate::runner_head_typed::fleet_plan_candidates;

#[test]
fn deferred_builder_registers_every_startup_index_constant() {
    let tokens: Vec<_> = include_str!("startup_indexes.rs")
        .parse::<TokenStream>()
        .unwrap()
        .into_iter()
        .collect();
    // Discover the declarations independently of the builder's list so an
    // omitted constant cannot escape the compile-time slot checks.
    let declared: BTreeSet<_> = tokens.windows(4).filter_map(|tokens| match tokens {
        [TokenTree::Ident(keyword), TokenTree::Ident(name), TokenTree::Punct(colon), TokenTree::Ident(ty)]
            if keyword == "const" && colon.as_char() == ':' && ty == "StartupIndex" => Some(name.to_string()),
        _ => None,
    }).collect();

    let registry = tokens.windows(2).position(|tokens| {
        matches!(tokens, [TokenTree::Ident(keyword), TokenTree::Ident(name)] if keyword == "const" && name == "INDEXES")
    }).expect("builder's INDEXES declaration");
    let registered: BTreeSet<_> = tokens[registry..]
        .iter()
        .skip_while(|token| !matches!(token, TokenTree::Punct(p) if p.as_char() == '='))
        .find_map(|token| match token {
            TokenTree::Group(group) if group.delimiter() == Delimiter::Bracket => {
                Some(group.stream())
            }
            _ => None,
        })
        .expect("builder's INDEXES initializer")
        .into_iter()
        .filter_map(|token| match token {
            TokenTree::Ident(name) => Some(name.to_string()),
            TokenTree::Punct(comma) if comma.as_char() == ',' => None,
            token => panic!("expected a constant name in INDEXES, found {token}"),
        })
        .collect();
    assert_eq!(declared, registered);

    // The scope-retention indexes are declared inline and must also be built.
    let expected = INDEXES
        .iter()
        .chain(SCOPE_RETENTION_INDEXES)
        .map(|index| index.name);
    assert!(deferred_indexes().map(|index| index.name).eq(expected));
}

#[derive(Debug, Default, PartialEq, Eq)]
struct ReadTrace {
    schema_scans: usize,
    index_probes: usize,
    fleet_queries: usize,
    indexed_fleet_queries: usize,
}

unsafe extern "C" fn trace_statement(
    _event: c_uint,
    data: *mut c_void,
    stmt: *mut c_void,
    text: *mut c_void,
) -> c_int {
    // SAFETY: sqlite3_trace_v2 borrows the statement and query text for the
    // callback. The caller keeps its exclusive trace state alive until removal.
    let (sql, trace) = unsafe {
        let text = CStr::from_ptr(text.cast()).to_bytes();
        if text.starts_with(b"--") {
            return 0; // SQLite's internal statements are not store probes.
        }
        let sql = CStr::from_ptr(ffi::sqlite3_sql(stmt.cast())).to_bytes();
        (sql, &mut *data.cast::<ReadTrace>())
    };
    let Ok(sql) = std::str::from_utf8(sql) else {
        return 0;
    };
    trace.schema_scans +=
        usize::from(sql.contains("sqlite_schema") || sql.contains("sqlite_master"));
    trace.index_probes += usize::from(sql.contains("pragma_index_info"));
    trace.fleet_queries += usize::from(sql.starts_with("SELECT s.agent_id FROM runner_head_state"));
    trace.indexed_fleet_queries +=
        usize::from(sql.contains("INDEXED BY runner_head_journal_pending"));
    0
}

fn traced<T>(conn: &Connection, run: impl FnOnce() -> T) -> (T, ReadTrace) {
    struct Clear<'a>(&'a Connection);
    impl Drop for Clear<'_> {
        fn drop(&mut self) {
            // SAFETY: this is the same live connection that owns the callback.
            unsafe { ffi::sqlite3_trace_v2(self.0.handle(), 0, None, std::ptr::null_mut()) };
        }
    }
    let mut trace = ReadTrace::default();
    // SAFETY: the trace runs synchronously on this live connection and is
    // unregistered before the stack value it points to is read or dropped.
    assert_eq!(
        unsafe {
            ffi::sqlite3_trace_v2(
                conn.handle(),
                ffi::SQLITE_TRACE_STMT as c_uint,
                Some(trace_statement),
                (&mut trace as *mut ReadTrace).cast(),
            )
        },
        ffi::SQLITE_OK
    );
    let clear = Clear(conn);
    let result = run();
    drop(clear);
    (result, trace)
}

fn assert_fleet_read(conn: &Connection, indexed: bool, probes: usize) -> rusqlite::Result<()> {
    let (candidates, trace) = traced(conn, || fleet_plan_candidates(conn));
    assert_eq!(candidates?.into_iter().collect::<Vec<_>>(), ["head"]);
    assert_eq!(
        trace,
        ReadTrace {
            index_probes: probes,
            fleet_queries: 1,
            indexed_fleet_queries: usize::from(indexed),
            ..ReadTrace::default()
        }
    );
    Ok(())
}

#[test]
fn deferred_index_readiness_survives_commits_and_is_rediscovered_after_restart() {
    let scratch = crate::ScratchDir::new("deferred-index-readiness");
    let desc = crate::dev_descriptor(
        "deferred-index-readiness",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&desc).unwrap();
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
             project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
         VALUES('head','broca','broca','session','/project','{}','{}','identity',1,1,1);
         INSERT INTO runner_head_state(agent_id,baseline_applied,state_json) VALUES('head',1,'{}');
         INSERT INTO runner_head_journal(agent_id,generation,request_json,effects_json,immediate,
             archived,archived_outcome,archived_requested_at_ms,archived_immediate)
         VALUES('head',2,'{}','{}',0,1,'accepted',1,0);",
    )).unwrap();

    store
        .with_read(|conn| {
            // The query pins this snapshot before another connection commits the index build.
            assert_fleet_read(conn, false, 1)?;
            std::thread::scope(|s| {
                s.spawn(|| store.prepare_deferred_migration_indexes().unwrap())
                    .join()
                    .unwrap();
            });
            assert_fleet_read(conn, false, 1)
        })
        .unwrap();

    fn after_commits(store: &AlfonsoCoreStore) {
        for generation in 3..6 {
            // Readers in write-ahead log mode can lose their page cache after unrelated commits.
            store
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE runner_head_binding SET updated_at_ms=?1 WHERE agent_id='head'",
                        [generation],
                    )
                })
                .unwrap();
            store
                .with_read(|conn| assert_fleet_read(conn, true, 0))
                .unwrap();
        }
    }
    after_commits(&store);
    drop(store);

    let reopened = crate::open_migrated_for_tests(&desc).unwrap();
    assert_eq!(reopened.deferred_index_readiness.load(), 0);
    reopened
        .with_read(|conn| assert_fleet_read(conn, true, 1))
        .unwrap();
    after_commits(&reopened);
}

#[test]
fn permanent_registry_schema_is_probed_once_per_reader() {
    let scratch = crate::ScratchDir::new("registry-schema-readiness");
    let db = scratch.join("store.db");
    let desc = crate::dev_descriptor("registry-schema-readiness", db.to_string_lossy());
    let store = crate::open_migrated_for_tests(&desc).unwrap();
    let conn = Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let read = || {
        traced(&conn, || {
            assert_eq!(
                directory_for_external_session(&conn, "unknown").unwrap(),
                None
            );
            assert!(has_harness_instance_table(&conn).unwrap());
        })
        .1
        .schema_scans
    };
    assert_eq!(read(), 2, "peer and Entorhinal share the host-table probe");
    for generation in 1..4 {
        store
            .with_conn(|writer| {
                writer.execute_batch(
                    "CREATE TABLE IF NOT EXISTS registry_probe_commits (generation INTEGER)",
                )?;
                writer.execute(
                    "INSERT INTO registry_probe_commits VALUES (?1)",
                    [generation],
                )
            })
            .unwrap();
        assert_eq!(read(), 0);
    }
}

#[test]
fn permanent_registry_schema_keeps_absent_and_view_fallbacks() {
    for (schema, expected) in [
        ("", "/evidence"),
        (
            "CREATE VIEW harness_instance AS SELECT 'native' AS session_id,
          '/host' AS session_directory_ref, '' AS work_directory;",
            "/host",
        ),
    ] {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE primary_session_evidence (session_id TEXT, directory TEXT);
            INSERT INTO primary_session_evidence VALUES ('native', '/evidence');",
        )
        .unwrap();
        conn.execute_batch(schema).unwrap();
        for probes in [2, 0] {
            let (_, trace) = traced(&conn, || {
                assert!(!has_harness_instance_table(&conn).unwrap());
                assert_eq!(
                    directory_for_external_session(&conn, "native")
                        .unwrap()
                        .as_deref(),
                    Some(expected)
                );
            });
            assert_eq!(trace.schema_scans, probes);
        }
    }
}
