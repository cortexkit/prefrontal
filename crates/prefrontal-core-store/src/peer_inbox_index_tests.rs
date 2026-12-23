use std::path::Path;

use rusqlite::{params, Connection, OpenFlags, Params};

use super::*;

const SESSION: &str = "ses_0";
const AGENT: &str = "agent_0";
const NAME: &str = "Agent0";
const PROJECT: &str = "pj_a";

fn seed(db: &Path) {
    let c = Connection::open(db).unwrap();
    c.execute_batch(
        "WITH RECURSIVE seq(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM seq WHERE n<30999)
         INSERT INTO peer_messages(
           id, from_name, from_session_id, from_harness, to_name, to_session_id,
           to_harness, to_directory, body, created_at, urgency, delivered_at, read_at,
           recipient_origin_dir, recipient_project_id, recipient_project_id_provisional,
           send_id, sender_agent_id, recipient_agent_id)
         SELECT printf('pm_%08d',n), 'Sender', 'ses_sender', 'pi', 'Agent'||(n%8), 'ses_'||(n%8),
                'pi', '/work/a', printf('%0750d',n)||n, 1700000000000+n*1000, 'medium',
                CASE WHEN n<30992 THEN 1700000000500+n*1000 END,
                CASE WHEN n<30992 THEN 1700000000500+n*1000 END,
                '/work/a', 'pj_a', 0, 'send_'||n, 'agent_sender', 'agent_'||(n%8) FROM seq;
         PRAGMA wal_checkpoint(TRUNCATE);",
    )
    .unwrap();
}

fn cold_probe<T>(
    db: &Path,
    sql: &str,
    args: impl Params,
    mapper: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> (Vec<T>, i32) {
    let c = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    c.pragma_update(None, "mmap_size", 0).unwrap();
    let misses = || {
        let (mut value, mut high) = (0, 0);
        // The connection stays alive and both counters point to writable stack slots.
        assert_eq!(
            unsafe {
                rusqlite::ffi::sqlite3_db_status(
                    c.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                    &mut value,
                    &mut high,
                    0,
                )
            },
            rusqlite::ffi::SQLITE_OK,
        );
        value
    };
    let mut stmt = c.prepare(sql).unwrap();
    let before = misses();
    let rows = stmt
        .query_map(args, mapper)
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    (rows, misses() - before)
}

#[test]
fn default_recipient_inbox_stays_below_200_cold_pages_and_off_the_writer() {
    let scratch = crate::ScratchDir::new("recipient-inbox-pages");
    let db = scratch.join("core.db");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "recipient-inbox-pages",
        db.to_string_lossy(),
    ))
    .unwrap();
    seed(&db);

    let (before, all_before) = probe_list(&db, false);
    store.prepare_deferred_migration_indexes().unwrap();
    let (after, all_after) = probe_list(&db, true);
    eprintln!("default peer inbox cold pages (scopes, page, unread count, read count): {before:?} -> {after:?}; total {} -> {}", before.iter().sum::<i32>(), after.iter().sum::<i32>());
    eprintln!("peer inbox all-state page cold pages: {all_before} -> {all_after}");
    assert!(
        after.iter().sum::<i32>() < 200,
        "indexed query costs: {after:?}"
    );

    let recipient = PeerInboxRecipient {
        agent_id: AGENT.into(),
        name: NAME.into(),
    };
    let input = ListInboxInput {
        to_session_id: SESSION.into(),
        to_directory: String::new(),
        limit: None,
        offset: None,
    };
    let writer_before = store.writer_access_call_count();
    let page = store
        .list_inbox_for_recipient_state(&input, PROJECT, &recipient, "unread")
        .unwrap();
    assert_eq!(page.messages[0].id, "pm_00030992");
    assert_eq!(page.messages.len(), 1);
    assert_eq!(page.other_scope_count, 0);
    for (state, expected) in [("unread", 1), ("read", 3874), ("all", 3875), ("unknown", 0)] {
        assert_eq!(
            store
                .count_inbox_for_recipient_state(SESSION, PROJECT, &recipient, state)
                .unwrap(),
            expected,
        );
    }
    assert_eq!(store.writer_access_call_count(), writer_before);
}

fn probe_list(db: &Path, indexed: bool) -> ([i32; 4], i32) {
    let scope_args = params![SESSION, AGENT, NAME, PROJECT];
    let address = params![SESSION, AGENT, NAME];
    let (scopes, scope_pages) = cold_probe(
        db,
        if indexed {
            RECIPIENT_SCOPES_SQL
        } else {
            RECIPIENT_SCOPES_BEFORE_INDEX_SQL
        },
        scope_args,
        read_scope_diagnostic,
    );
    let page = |state: &str| {
        let body = |row: &rusqlite::Row<'_>| row_to_inbox_message(row, PROJECT);
        if indexed {
            cold_probe(
                db,
                recipient_inbox_sql(state).unwrap().page,
                params![SESSION, AGENT, NAME, 20, 0],
                body,
            )
        } else {
            cold_probe(
                db,
                LIST_INBOX_FOR_RECIPIENT_SQL,
                params![SESSION, AGENT, NAME, state, 20, 0],
                body,
            )
        }
    };
    let count = |state: &str, expected: i64| {
        let (rows, pages) = if indexed {
            cold_probe(
                db,
                recipient_inbox_sql(state).unwrap().count,
                address,
                |row| row.get::<_, i64>(0),
            )
        } else {
            cold_probe(
                db,
                COUNT_INBOX_FOR_RECIPIENT_SQL,
                params![SESSION, AGENT, NAME, state],
                |row| row.get::<_, i64>(0),
            )
        };
        assert_eq!(rows, [expected]);
        pages
    };
    assert!(scopes.is_empty());
    let (unread, unread_pages) = page("unread");
    assert_eq!(
        unread
            .iter()
            .map(|message| message.id.as_str())
            .collect::<Vec<_>>(),
        ["pm_00030992"]
    );
    let (all, all_pages) = page("all");
    assert_eq!(
        all.into_iter()
            .map(|message| message.id)
            .collect::<Vec<_>>(),
        (0..20)
            .map(|offset| format!("pm_{:08}", 30_992 - 8 * offset))
            .collect::<Vec<_>>(),
    );
    (
        [
            scope_pages,
            unread_pages,
            count("unread", 1),
            count("read", 3874),
        ],
        all_pages,
    )
}

#[test]
fn recipient_inbox_queries_seek_both_indexes_before_fetching_rows() {
    let scratch = crate::ScratchDir::new("recipient-inbox-plans");
    let db = scratch.join("core.db");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "recipient-inbox-plans",
        db.to_string_lossy(),
    ))
    .unwrap();
    let c = Connection::open(db).unwrap();
    for index in [
        "peer_inbox_stamped_state_idx",
        "peer_inbox_legacy_state_idx",
    ] {
        assert!(!crate::startup_indexes::index_present(&c, index).unwrap());
    }
    store.prepare_deferred_migration_indexes().unwrap();

    let pin = |sql: &str, body_lookups: usize, state_seek: Option<&str>| {
        let mut stmt = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let binds = vec![rusqlite::types::Null; stmt.parameter_count()];
        let details = stmt
            .query_map(rusqlite::params_from_iter(binds), |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        for (index, address) in [
            ("peer_inbox_stamped_state_idx", "recipient_agent_id=?"),
            (
                "peer_inbox_legacy_state_idx",
                "to_session_id=? AND to_name=?",
            ),
        ] {
            assert!(
                details.iter().any(|d| d.starts_with("SEARCH ")
                    && d.contains(index)
                    && d.contains(address)
                    && state_seek.is_none_or(|seek| d.contains(seek))),
                "{details:?}"
            );
        }
        assert!(
            !details.iter().any(|d| d.starts_with("SCAN peer_messages")),
            "{details:?}"
        );
        assert_eq!(
            details
                .iter()
                .filter(|d| d.contains("USING INTEGER PRIMARY KEY"))
                .count(),
            body_lookups,
            "{details:?}"
        );
    };
    pin(RECIPIENT_SCOPES_SQL, 1, None);
    for (state, seek) in [
        ("unread", Some("read_at=?")),
        ("read", Some("read_at>?")),
        ("all", None),
    ] {
        let sql = recipient_inbox_sql(state).unwrap();
        pin(sql.page, 1, seek);
        pin(sql.count, 0, seek);
    }
}

#[test]
fn deferred_recipient_indexes_preserve_wire_pages_and_diagnostics() {
    let scratch = crate::ScratchDir::new("recipient-inbox-parity");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "recipient-inbox-parity",
        scratch.join("core.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_board_write_for_test(|c| c.execute_batch(
        "INSERT INTO peer_messages(id, from_name, from_session_id, from_harness, to_name,
              to_session_id, to_harness, to_directory, body, created_at, urgency, read_at,
              discarded_at, recipient_origin_dir, recipient_project_id,
              recipient_project_id_provisional, recipient_agent_id)
         VALUES
          ('stamp-first','Sender','sender','pi','OldName','old_session','pi','/a','first',30,'medium',NULL,NULL,'/b','pj_b',0,'agent_0'),
          ('legacy-tied','Sender','sender','pi','Agent0','ses_0','pi','/b','tied',30,'medium',NULL,NULL,'/b','pj_b',0,NULL),
          ('stamp-last','Sender','sender','pi','Agent0','ses_0','pi','/fallback','last',30,'medium',NULL,NULL,NULL,NULL,NULL,'agent_0'),
          ('already-read','Sender','sender','pi','Agent0','ses_0','pi','/a','read',10,'medium',15,NULL,'/a','pj_a',0,NULL),
          ('wrong-name','Sender','sender','pi','WrongName','ses_0','pi','/a','not ours',80,'medium',NULL,NULL,'/a','pj_a',0,NULL),
          ('wrong-stamp','Sender','sender','pi','Agent0','ses_0','pi','/a','not ours',90,'medium',NULL,NULL,'/a','pj_a',0,'agent_1'),
          ('discarded','Sender','sender','pi','Agent0','ses_0','pi','/a','discarded',90,'medium',NULL,100,'/a','pj_a',0,'agent_0');"
    )).unwrap();
    let recipient = PeerInboxRecipient {
        agent_id: AGENT.into(),
        name: NAME.into(),
    };
    let read = || {
        let all: &[(&str, &[&str])] = &[
            ("unread", &["stamp-first", "legacy-tied", "stamp-last"]),
            ("read", &["already-read"]),
            (
                "all",
                &["stamp-first", "legacy-tied", "stamp-last", "already-read"],
            ),
            ("invalid", &[]),
        ];
        let mut replies = Vec::new();
        for &(state, expected) in all {
            let count = store
                .count_inbox_for_recipient_state(SESSION, PROJECT, &recipient, state)
                .unwrap();
            assert_eq!(count as usize, expected.len());
            for offset in 0..=expected.len() {
                let page = store
                    .list_inbox_for_recipient_state(
                        &ListInboxInput {
                            to_session_id: SESSION.into(),
                            to_directory: String::new(),
                            limit: Some(2),
                            offset: Some(offset as i64),
                        },
                        PROJECT,
                        &recipient,
                        state,
                    )
                    .unwrap();
                assert_eq!(
                    page.messages
                        .iter()
                        .map(|message| message.id.as_str())
                        .collect::<Vec<_>>(),
                    expected
                        .iter()
                        .copied()
                        .skip(offset)
                        .take(2)
                        .collect::<Vec<_>>(),
                    "state={state} offset={offset}"
                );
                assert_eq!(page.other_scope_count, 3);
                assert_eq!(
                    page.other_scopes,
                    [
                        InboxScopeDiagnostic {
                            project_id: Some("pj_b".into()),
                            directory: "/b".into(),
                            count: 2
                        },
                        InboxScopeDiagnostic {
                            project_id: None,
                            directory: "/fallback".into(),
                            count: 1
                        },
                    ]
                );
                replies.push(serde_json::to_vec(&page).unwrap());
            }
        }
        replies
    };
    let before = read();
    store.prepare_deferred_migration_indexes().unwrap();
    assert_eq!(read(), before);
}
