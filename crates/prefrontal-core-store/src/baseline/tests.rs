use super::snapshot::{self, Snapshot};
use super::*;
use crate::foreign_keys::MigratingStore;
use crate::{production_descriptor, AlfonsoCoreStore, ScratchDir};
use std::{collections::BTreeSet, path::Path};

mod finished_conversions;
mod retired_conversion;

const SNAPSHOT: &str = include_str!("../../migrations/fixtures/baseline_schema_snapshot.txt");

fn descriptor(path: &Path) -> cortexkit_store::StorageDescriptor {
    production_descriptor(path.to_string_lossy().into_owned())
}

fn snapshot_of(path: &Path) -> Snapshot {
    snapshot::snapshot(&Connection::open(path).unwrap()).unwrap()
}

/// A standalone copy of a closed store, as an operator's `VACUUM INTO` makes.
fn copy_store(from: &Path, to: &Path) {
    Connection::open(from)
        .unwrap()
        .execute("VACUUM INTO ?1", [to.to_string_lossy().as_ref()])
        .unwrap();
}

/// A new production store, closed.
fn production_open(path: &Path) {
    drop(AlfonsoCoreStore::open_cut_release(&descriptor(path)).unwrap());
}

#[test]
fn entorhinal_registration_revision_migrates_an_existing_receipt() {
    let scratch = ScratchDir::new("head-registration-before-revisions");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    execute(
        &path,
        "INSERT INTO entorhinal_head_registration
             (agent_id,harness,native_session,project_root,runner,residence_epoch,
              registered_at_ms,last_attempt_at_ms,may_have_registered)
         VALUES ('head','broca','chat','/project','broca',2,14,14,1)",
        [],
    );
    production_open(&path);
    let row = Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT native_session,registered_at_ms,may_have_registered,registration_revision,changed_revision
             FROM entorhinal_head_registration WHERE agent_id='head'",
            [],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, bool>(2)?,
                r.get::<_, Option<i64>>(3)?, r.get::<_, Option<i64>>(4)?)),
        )
        .unwrap();
    assert_eq!(row, ("chat".into(), 14, true, None, None));
}

#[test]
fn quick_sessions_own_folder_migration_keeps_rows_and_schema_objects() {
    use rusqlite::types::Value;

    let scratch = ScratchDir::new("quick-sessions-own-folder-migration");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    for (id, opened, live, send, provider, delete_key, step) in [
        ("opened", true, true, None, Some("context"), None, 0),
        (
            "pending",
            false,
            true,
            Some(r#"{"send_id":"frozen"}"#),
            None,
            None,
            0,
        ),
        (
            "deleting",
            true,
            false,
            None,
            Some("context"),
            Some("delete-key"),
            2,
        ),
    ] {
        conn.execute(
            "INSERT INTO quick_session_names VALUES ('chat-'||?1,?1)",
            [id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO quick_sessions (
                id,session,project_id,folder,persona,persona_version,persona_incarnation,
                persona_revision_json,persona_templates_json,title,model_provider,model_id,model_variant,
                model_service_tier,runner,harness,scope,created_at_ms,open_request_key,opened,scope_live,
                first_send_json,context_provider,delete_request_key,delete_step
            ) VALUES (
                ?1,'chat-'||?1,'proj','/folder','persona','1','inc','{}','{}','title',
                'example','model','variant','tier','runner','harness','scope-'||?1,7,'open-'||?1,
                ?2,?3,?4,?5,?6,?7
            )", params![id, opened, live, send, provider, delete_key, step],
        ).unwrap();
    }
    let rows = |conn: &Connection| -> Vec<Vec<Value>> {
        conn.prepare("SELECT rowid, * FROM quick_sessions ORDER BY rowid")
            .unwrap()
            .query_map([], |row| {
                (0..row.as_ref().column_count())
                    .map(|col| row.get(col))
                    .collect()
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let objects = |conn: &Connection| -> Vec<(String, Option<String>)> {
        conn.prepare("SELECT name,sql FROM sqlite_schema WHERE tbl_name='quick_sessions' AND type<>'table' ORDER BY name")
            .unwrap().query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap().collect::<rusqlite::Result<Vec<(String, _)>>>().unwrap()
            .into_iter()
            // Later migrations add their own indexes and triggers.
            .filter(|(name, _)| {
                name != "quick_sessions_runner_ref"
                    && name != "chat_command_quick_session"
                    && name != "quick_session_scope_relocated"
                    && !name.starts_with("session_description_")
            })
            .collect()
    };
    let revision = |conn: &Connection| -> i64 {
        conn.query_row("SELECT revision FROM scope_input_revision", [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    let mut before = rows(&conn);
    for row in &mut before {
        row.push(Value::Integer(0));
        // The run columns a later migration adds start empty.
        row.extend([Value::Null, Value::Null, Value::Null, Value::Null]);
        row.push(Value::Null);
        row.extend([Value::Integer(1), Value::Null]);
        // Existing sessions have no reserved restore epoch.
        row.push(Value::Null);
        // Existing sessions still display their automatic title.
        row.push(Value::Null);
    }
    let before_objects = objects(&conn);
    let before_revision = revision(&conn);
    drop(conn);

    production_open(&path);
    production_open(&path);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(
        recorded_versions(&conn).unwrap().get("quick_sessions"),
        Some(&10)
    );
    assert_eq!(rows(&conn), before);
    assert_eq!(objects(&conn), before_objects);
    assert_eq!(revision(&conn), before_revision);
    conn.execute(
        "UPDATE quick_sessions SET project_id=NULL, own_folder=1 WHERE id='opened'",
        [],
    )
    .unwrap();
    assert!(conn
        .execute(
            "UPDATE quick_sessions SET own_folder=2 WHERE id='opened'",
            []
        )
        .is_err());
    assert!(conn
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .query([])
        .unwrap()
        .next()
        .unwrap()
        .is_none());
}

#[test]
fn quick_session_migration_leaves_only_the_id_in_the_receipt_of_an_open() {
    let scratch = ScratchDir::new("quick-session-receipts-migration");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    let refused = r#"{"Err":{"code":"model_unavailable","message":"Not offered."}}"#;
    let deleted = r#"{"Ok":{"deleted":true}}"#;
    let conn = Connection::open(&path).unwrap();
    for (key, method, reply) in [
        (
            "opened",
            "session.open",
            Some(
                r#"{"Ok":{"session":{"id":"qs_one","title":"What a person wrote","folder":"/folder"}}}"#,
            ),
        ),
        ("pending", "session.open", None),
        ("refused", "session.open", Some(refused)),
        ("deleted", "session.delete", Some(deleted)),
    ] {
        conn.execute(
            "INSERT INTO quick_session_requests VALUES (?1,?2,'fingerprint',?3)",
            params![key, method, reply],
        )
        .unwrap();
    }
    drop(conn);

    production_open(&path);
    let conn = Connection::open(&path).unwrap();
    let reply = |key: &str| -> Option<String> {
        conn.query_row(
            "SELECT reply_json FROM quick_session_requests WHERE request_key=?1",
            [key],
            |row| row.get(0),
        )
        .unwrap()
    };
    assert_eq!(
        reply("opened").as_deref(),
        Some(r#"{"Ok":{"id":"qs_one"}}"#)
    );
    assert_eq!(reply("pending"), None);
    assert_eq!(reply("refused").as_deref(), Some(refused));
    assert_eq!(reply("deleted").as_deref(), Some(deleted));
}

#[test]
fn head_catalog_migration_preserves_existing_inbox_request_and_members() {
    let scratch = ScratchDir::new("head-catalog-migration");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    let c = Connection::open(&path).unwrap();
    c.execute_batch("PRAGMA foreign_keys=ON;
        INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
            residence_epoch,delivery_mode,phase,created_at_ms,wire_request_json)
        VALUES('inbox-before','send-before','head','agent-before','wake','runner','{}',1,'runner_queue',
            'sending',7,'{\"text\":\"existing request\"}');
        INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,idempotency_key,
            notice_json,attention,deliver_after_ms,state,created_at_ms,attempt_id)
        VALUES('item-before','core','fixture','head','agent-before','fixture','before','{}','wake',7,'in_flight',7,'inbox-before');
        INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept,classification)
        VALUES('inbox-before','item-before',0,1,'body');").unwrap();
    assert_eq!(
        recorded_versions(&c).unwrap().get("head_catalog_hold"),
        None
    );
    drop(c);

    production_open(&path);
    production_open(&path);
    let c = Connection::open(&path).unwrap();
    assert_eq!(
        recorded_versions(&c).unwrap().get("head_catalog_hold"),
        Some(&1)
    );
    assert_eq!(
        c.query_row("SELECT count(*) FROM head_catalog_hold", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    let request = c
        .query_row(
            "SELECT a.wire_request_json FROM inbox_attempt a
        JOIN inbox_attempt_member m USING(attempt_id) JOIN inbox_item i USING(item_id)
        WHERE a.attempt_id='inbox-before' AND a.send_id='send-before' AND a.phase='sending'
          AND a.catalog_hold_id IS NULL AND a.catalog_refusal_json IS NULL
          AND a.runner_submission_id IS NULL
          AND i.item_id='item-before' AND i.state='in_flight' AND m.ordinal=0 AND m.kept=1",
            [],
            |r| r.get::<_, String>(0),
        )
        .unwrap();
    assert_eq!(request, r#"{"text":"existing request"}"#);
}

/// A store from a build whose harness switch left a head's consults under the
/// session it moved away from.
#[test]
fn switched_heads_get_their_consults_back_at_their_current_session() {
    let scratch = ScratchDir::new("switched-head-consults");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    let c = Connection::open(&path).unwrap();
    let switch = |id: &str, agent: &str, from: &str, to: &str, phase: &str, state: &str| {
        c.execute(
            "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
                target_harness,target_model_json,destination_binding_json,phase,state)
             VALUES(?1,?2,json_object('native_session',?3),1,'claude-code','{}',
                json_object('native_session',?4),?5,?6)",
            params![id, agent, from, to, phase, state],
        )
        .unwrap();
    };
    for (agent, harness, session) in [
        ("once", "claude-code", "once-2"),
        ("twice", "broca", "twice-3"),
        ("never", "opencode2", "never-1"),
        ("back", "opencode2", "back-1"),
    ] {
        c.execute(
            "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
                model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
             VALUES(?1,'thalamus-harness',?2,?3,'/fixture','{}','{}','plan',1,1)",
            params![agent, harness, session],
        )
        .unwrap();
    }
    switch("s1", "once", "once-1", "once-2", "committed", "done");
    switch("s2", "twice", "twice-1", "twice-2", "committed", "done");
    switch("s3", "twice", "twice-2", "twice-3", "committed", "done");
    switch("s4", "never", "never-1", "never-2", "aborted", "aborted");
    switch("s5", "back", "back-1", "back-2", "committed", "done");
    switch("s6", "back", "back-2", "back-1", "committed", "done");
    // Consult, owner, session it names, harness it records, and what the
    // migration must leave there.
    let rows = [
        (
            "c-open",
            "once",
            "once-1",
            "opencode2",
            "once-2",
            "claude-code",
        ),
        ("c-bare", "once", "once-1", "", "once-2", ""),
        (
            "c-since",
            "once",
            "once-2",
            "claude-code",
            "once-2",
            "claude-code",
        ),
        (
            "c-first",
            "twice",
            "twice-1",
            "opencode2",
            "twice-3",
            "broca",
        ),
        (
            "c-between",
            "twice",
            "twice-2",
            "claude-code",
            "twice-3",
            "broca",
        ),
        (
            "c-never",
            "never",
            "never-1",
            "opencode2",
            "never-1",
            "opencode2",
        ),
        (
            "c-home",
            "back",
            "back-1",
            "opencode2",
            "back-1",
            "opencode2",
        ),
        (
            "c-away",
            "back",
            "back-2",
            "claude-code",
            "back-1",
            "opencode2",
        ),
        (
            "c-lent",
            "never",
            "once-1",
            "opencode2",
            "once-1",
            "opencode2",
        ),
    ];
    for (id, owner, session, harness, ..) in rows {
        c.execute(
            "INSERT INTO consult(consult_id,caller_kind,caller_session,caller_harness,caller_directory,
                prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,
                caller_project_id,caller_project_id_provisional)
             VALUES(?1,'primary',?2,nullif(?3,''),'/fixture','{}','{}',?4,1,1,'/fixture','p',0)",
            params![id, session, harness, if id == "c-open" { "gather" } else { "done" }],
        )
        .unwrap();
        c.execute(
            "INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('consult',?1,?2,1)",
            [id, owner],
        )
        .unwrap();
    }
    assert_eq!(recorded_versions(&c).unwrap().get("consult"), Some(&106));
    drop(c);

    production_open(&path);
    production_open(&path);
    let c = Connection::open(&path).unwrap();
    assert_eq!(recorded_versions(&c).unwrap().get("consult"), Some(&107));
    for (id, .., session, harness) in rows {
        let found: (String, String, i64) = c
            .query_row(
                "SELECT caller_session,IFNULL(caller_harness,''),updated_at FROM consult WHERE consult_id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(found, (session.to_owned(), harness.to_owned(), 1), "{id}");
    }
}

fn switch_objects(c: &Connection) -> Vec<(String, String)> {
    c.prepare(
        "SELECT name, sql FROM sqlite_schema WHERE tbl_name='runner_head_harness_switch'
         AND sql IS NOT NULL ORDER BY name",
    )
    .unwrap()
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

fn squeezed(sql: &str) -> String {
    sql.split_whitespace().collect()
}

/// The switch table is rebuilt to change one CHECK, which drops whatever isn't
/// written again: rows, columns, defaults, indexes and triggers.
#[test]
fn the_switch_table_rebuild_keeps_every_row_index_and_rule() {
    const COLUMNS: &str = "SELECT * FROM runner_head_harness_switch ORDER BY rowid";
    let rows = |c: &Connection, columns: usize| -> Vec<Vec<rusqlite::types::Value>> {
        c.prepare(COLUMNS)
            .unwrap()
            .query_map([], |r| (0..columns).map(|i| r.get(i)).collect())
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let rowids = |c: &Connection| -> Vec<(i64, String)> {
        c.prepare("SELECT rowid, switch_id FROM runner_head_harness_switch ORDER BY rowid")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    for with_startup_index in [false, true] {
        let scratch = ScratchDir::new("switch-table-rebuild");
        let path = scratch.path().join("store.db");
        reconcile_only(&path);
        let c = Connection::open(&path).unwrap();
        if with_startup_index {
            c.execute_batch(include_str!(
                "../startup_indexes/795_retired_switch_release_index.sql"
            ))
            .unwrap();
        }
        let names: Vec<String> = c
            .prepare(
                "SELECT name FROM pragma_table_info('runner_head_harness_switch') ORDER BY cid",
            )
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        // A distinct value in every column, so that two swapped ones show up.
        let distinct: Vec<String> = names
            .iter()
            .enumerate()
            .map(|(i, name)| match name.as_str() {
                "target_harness" => "'broca'".into(),
                "phase" => "'committed'".into(),
                "origin" => "'app'".into(),
                "state" => "'done'".into(),
                name if name.ends_with("_json") => format!("'{{\"column\":{i}}}'"),
                _ => format!("'value {i}'"),
            })
            .collect();
        c.execute(
            &format!(
                "INSERT INTO runner_head_harness_switch(rowid,{}) VALUES(41,{})",
                names.join(","),
                distinct.join(",")
            ),
            [],
        )
        .unwrap();
        c.execute(
            "INSERT INTO runner_head_harness_switch(rowid,switch_id,agent_id,source_binding_json,
                source_epoch,target_harness,target_model_json)
             VALUES(7,'open','agent','{}',1,'claude-code','{}')",
            [],
        )
        .unwrap();
        let (objects, before, ids) = (switch_objects(&c), rows(&c, names.len()), rowids(&c));
        drop(c);

        // What a start does: open the store, then build the deferred indexes.
        AlfonsoCoreStore::open_cut_release(&descriptor(&path))
            .unwrap()
            .prepare_deferred_migration_indexes()
            .unwrap();
        let c = Connection::open(&path).unwrap();
        assert_eq!(rows(&c, names.len()), before);
        assert_eq!(rowids(&c), ids);
        let kinds: Vec<(String, Option<String>)> = c
            .prepare("SELECT history, sealed_json FROM runner_head_harness_switch")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(kinds, vec![("copy".to_owned(), None); 2]);

        // The schema differs from the old one by exactly the intended edits.
        let mut expected: Vec<(String, String)> = objects
            .into_iter()
            .map(|(name, sql)| (name, squeezed(&sql)))
            .collect();
        let release = "runner_head_harness_switch_retired_release_idx";
        if !with_startup_index {
            expected.push((
                release.to_owned(),
                squeezed(include_str!(
                    "../startup_indexes/795_retired_switch_release_index.sql"
                ))
                .replace("IFNOTEXISTS", "")
                .trim_end_matches(';')
                .to_owned(),
            ));
        }
        let hold = "runner_head_session_hold_forget_aborted_switch";
        let trigger = include_str!("../../migrations/937_runner_head_session_hold.sql")
            .split_inclusive("END;\n")
            .find(|sql| sql.contains(hold))
            .unwrap();
        expected.push((
            hold.to_owned(),
            squeezed(trigger).trim_end_matches(';').to_owned(),
        ));
        expected.sort();
        let table = &mut expected
            .iter_mut()
            .find(|(name, _)| name == "runner_head_harness_switch")
            .unwrap()
            .1;
        for (old, new) in [
            ("'broca','antigravity')", "'broca','antigravity','pi')"),
            (
                "destination_route_projection_jsonTEXT,",
                "destination_route_projection_jsonTEXT,\
                 historyTEXTNOTNULLDEFAULT'copy'CHECK(historyIN('copy','sealed')),sealed_jsonTEXT,\
                 first_send_attemptINTEGERNOTNULLDEFAULT0,",
            ),
            (
                "OR(phase='aborted'ANDstate='aborted')))",
                "OR(phase='aborted'ANDstate='aborted')),\
                 CHECK(target_harness<>'pi'ORhistory='sealed'))",
            ),
        ] {
            assert_eq!(table.matches(old).count(), 1, "{old}");
            *table = table.replace(old, new);
        }
        let actual: Vec<(String, String)> = switch_objects(&c)
            .into_iter()
            .map(|(name, sql)| (name, squeezed(&sql)))
            .collect();
        assert_eq!(actual, expected);
        let leftover: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE sql LIKE '%harness_switch_next%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(leftover, 0);
    }
}

/// Receipts saved before flow posts could go to the hub name no event, and
/// must keep the reply they recorded.
#[test]
fn flow_receipts_keep_their_replies_and_gain_an_empty_hub_event() {
    let scratch = ScratchDir::new("flow-receipt-hub-event");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    let digest = "a".repeat(64);
    let reply = r#"{"replayed":false,"room_id":"rm_fixture","seq":3}"#;
    execute(
        &path,
        "INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at)
         VALUES('before',?1,?2,5)",
        params![digest, reply],
    );

    production_open(&path);
    production_open(&path);
    let c = Connection::open(&path).unwrap();
    assert_eq!(recorded_versions(&c).unwrap().get("flows"), Some(&20));
    let found: (String, String, i64, Option<String>) = c
        .query_row(
            "SELECT payload_digest,reply_json,created_at,hub_event_id FROM flow_sink_receipt",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(found, (digest, reply.to_owned(), 5, None));
    // Every computer looks a returned flow post up here inside the write that
    // applies it, so the lookup may not read all receipts.
    let plan: String = c
        .query_row(
            "EXPLAIN QUERY PLAN UPDATE flow_sink_receipt SET reply_json='{}' WHERE hub_event_id='ev'",
            [],
            |r| r.get(3),
        )
        .unwrap();
    assert!(plan.contains("flow_sink_receipt_hub_event"), "{plan}");
}

/// No version saved before updates renewed personas was made by one.
#[test]
fn private_personas_from_before_the_mark_are_not_renewed() {
    let scratch = ScratchDir::new("private-persona-renewed");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    execute(
        &path,
        "INSERT INTO private_persona_lineage(id,name,high_water)
         VALUES('notes','local:persona-notes',1)",
        [],
    );
    execute(
        &path,
        "INSERT INTO private_persona(digest,name,package_json,lineage,version,
            message_tool_snapshot_json,created_at_ms,updated_at_ms)
         VALUES('before','local:persona-notes','{}','notes',1,'{}',5,5)",
        [],
    );

    production_open(&path);
    production_open(&path);
    let c = Connection::open(&path).unwrap();
    assert_eq!(
        recorded_versions(&c).unwrap().get("private_persona"),
        Some(&1)
    );
    let found: (String, i64, bool) = c
        .query_row(
            "SELECT digest,version,renewed FROM private_persona",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(found, ("before".to_owned(), 1, false));
}

/// A phone that acknowledged before it could name its own sealing key keeps its
/// acknowledgement and has no key and no secret noted.
#[test]
fn earlier_phone_acknowledgements_stay_and_name_no_sealing_key() {
    let scratch = ScratchDir::new("push-phone-note");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    execute(
        &path,
        "INSERT INTO push_sender_key_ack(phone_fingerprint,key_id,acknowledged_at)
         VALUES('fp-before','aaaaaaaaaaaaaaaa',5)",
        [],
    );

    production_open(&path);
    production_open(&path);
    let c = Connection::open(&path).unwrap();
    assert_eq!(
        recorded_versions(&c).unwrap().get("push_phone_note"),
        Some(&2)
    );
    let acknowledged: (String, String, i64, Option<String>) = c
        .query_row("SELECT * FROM push_sender_key_ack", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .unwrap();
    assert_eq!(
        acknowledged,
        (
            "fp-before".to_owned(),
            "aaaaaaaaaaaaaaaa".to_owned(),
            5,
            None
        )
    );
    let name_secret = "UPDATE push_sender_key_ack SET secret_id=?1";
    for malformed in ["ab".repeat(7), "AB".repeat(8), "zz".repeat(8)] {
        assert!(c.execute(name_secret, [&malformed]).is_err(), "{malformed}");
    }
    c.execute(name_secret, ["ab".repeat(8)]).unwrap();
    for table in ["push_phone_seal_key", "push_phone_absence"] {
        let noted: i64 = c
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(noted, 0, "{table}");
    }
    let insert = "INSERT INTO push_phone_seal_key VALUES('fp-before',?1,6)";
    for malformed in ["ab".repeat(31), "AB".repeat(32), "zz".repeat(32)] {
        assert!(c.execute(insert, [&malformed]).is_err(), "{malformed}");
    }
    c.execute(insert, ["ab".repeat(32)]).unwrap();
}

/// `converting_json` is added in place so running rows and their checkpoints
/// survive the upgrade, and every pre-existing row starts without it.
#[test]
fn import_converting_migration_adds_a_nullable_column_without_rebuilding() {
    let scratch = ScratchDir::new("import-converting-migration");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    execute(
        &path,
        "INSERT INTO import_run (import_id, request_key, body_digest, frozen_projects_json, state, started_at_ms)
         VALUES ('imp', 'req', 'digest', '[]', 'running', 5)",
        [],
    );
    execute(
        &path,
        "INSERT INTO import_run_row (import_id, ordinal, row_id, project_id, step, state, calls_json, revision)
         VALUES ('imp', 0, 'row-1', 'pj', 'prepare', 'pending', '{\"check\":{}}', 7)",
        [],
    );
    type Col = (i64, String, String, i64, Option<String>, i64);
    let columns = |c: &Connection| -> Vec<Col> {
        c.prepare(
            "SELECT cid, name, type, \"notnull\", dflt_value, pk FROM pragma_table_info('import_run_row') ORDER BY cid",
        )
        .unwrap()
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    };
    let objects = |c: &Connection| -> Vec<(String, String, Option<String>)> {
        c.prepare(
            "SELECT type, name, sql FROM sqlite_schema WHERE tbl_name='import_run_row' AND type<>'table' ORDER BY name",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    };
    let c = Connection::open(&path).unwrap();
    let before: (i64, String, i64, Option<String>) = c
        .query_row(
            "SELECT s.rootpage, r.calls_json, r.revision, NULL FROM import_run_row r
             JOIN sqlite_schema s ON s.name = 'import_run_row' WHERE r.row_id = 'row-1'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    let before_cols = columns(&c);
    let before_objects = objects(&c);
    assert!(before_cols.iter().all(|col| col.1 != "converting_json"));
    drop(c);

    production_open(&path);
    production_open(&path);
    let c = Connection::open(&path).unwrap();
    assert_eq!(recorded_versions(&c).unwrap().get("import_run"), Some(&4));
    let after: (i64, String, i64, Option<String>) = c
        .query_row(
            "SELECT s.rootpage, r.calls_json, r.revision, r.converting_json FROM import_run_row r
             JOIN sqlite_schema s ON s.name = 'import_run_row' WHERE r.row_id = 'row-1'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(after.0, before.0, "table was rebuilt");
    assert_eq!((&after.1, after.2), (&before.1, before.2));
    assert_eq!(after.3, before.3);
    assert_eq!(objects(&c), before_objects);
    let after_cols = columns(&c);
    assert_eq!(after_cols.len(), before_cols.len() + 1);
    assert_eq!(after_cols[..before_cols.len()], before_cols);
    let last = after_cols.last().unwrap();
    assert_eq!(last.1, "converting_json");
    assert_eq!(last.2, "TEXT");
    assert_eq!((last.3, last.4.clone(), last.5), (0, None, 0));
}

#[test]
fn retiring_report_and_audit_schema_preserves_campaign_relations() {
    let scratch = ScratchDir::new("retired-report-and-audit-schema");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    let campaign_row = |conn: &Connection| -> (i64, i64, i64, String) {
        conn.query_row(
            "SELECT s.rootpage, c.phase_epoch, r.round, p.plan_fingerprint
             FROM campaign c JOIN campaign_round r USING (campaign_id)
             JOIN campaign_fanout_plan p USING (campaign_id, round)
             JOIN sqlite_schema s ON s.name='campaign' WHERE c.campaign_id='legacy'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap()
    };
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "PRAGMA foreign_keys=ON;
         INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,
             prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,
             caller_project_id,caller_project_id_provisional)
         VALUES ('legacy','spec','primary','ses','/fixture','{}','{}','gather',1,1,'/fixture','p',0);
         INSERT INTO campaign(campaign_id,phase,phase_epoch,epoch_counter,cleanup_required,created_at,updated_at)
         VALUES ('legacy','fanout',7,3,1,1,1);
         INSERT INTO campaign_round(campaign_id,round) VALUES ('legacy',1);
         INSERT INTO campaign_fanout_plan(campaign_id,round,plan_json,plan_fingerprint,created_at)
         VALUES ('legacy',1,'{}','plan',1);
         INSERT INTO campaign_report_publication(campaign_id,publication_status,updated_at)
         VALUES ('legacy','published',1);
         INSERT INTO room_operator_audit(room_id,operation,device_harness,device_session_id,created_at)
         VALUES ('room','post','opencode','ses',1);",
    )
    .unwrap();
    let before = campaign_row(&conn);
    drop(conn);

    let store = AlfonsoCoreStore::open_cut_release(&descriptor(&path)).unwrap();
    store.check_foreign_keys().unwrap();
    store
        .with_read(|conn| {
            assert_eq!(campaign_row(conn), before, "live rows and table root must survive");
            assert_eq!(recorded_versions(conn).unwrap().get("dead_store_tables"), Some(&6));
            let remaining: i64 = conn.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name IN
                 ('campaign_report_manifest','campaign_report_retained_index',
                  'campaign_report_publication','room_operator_audit','campaign_cleanup_required_monotonic')",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(remaining, 0);
            Ok(())
        })
        .unwrap();
}

/// Most stores hold no finished switch; their consults must not be touched.
/// The migration's recorded time is the moment core began to prompt heads after a
/// restart, so a later open must not move it.
#[test]
fn the_restart_prompt_mark_is_set_once_when_the_store_is_first_opened() {
    let scratch = ScratchDir::new("restart-prompt-mark");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    let before = Connection::open(&path)
        .unwrap()
        .query_row("SELECT unixepoch()*1000", [], |r| r.get::<_, i64>(0))
        .unwrap();
    let store = AlfonsoCoreStore::open_cut_release(&descriptor(&path)).unwrap();
    assert!(store.restart_prompts_since_ms().unwrap() >= before);
    drop(store);
    execute(
        &path,
        "UPDATE cortexkit_schema_version SET applied_at_unix=7
         WHERE namespace='runner_head_restart_prompt'",
        [],
    );
    let store = AlfonsoCoreStore::open_cut_release(&descriptor(&path)).unwrap();
    assert_eq!(store.restart_prompts_since_ms().unwrap(), 7_000);
}

#[test]
fn a_store_without_finished_switches_keeps_every_consult_row() {
    let scratch = ScratchDir::new("unswitched-consults");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    execute(
        &path,
        "INSERT INTO consult(consult_id,caller_kind,caller_session,caller_directory,prompt_json,
            resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,
            caller_project_id_provisional)
         VALUES('c','primary','ses','/fixture','{}','{}','gather',1,1,'/fixture','p',0)",
        [],
    );
    let c = Connection::open(&path).unwrap();
    let changes = c.total_changes();
    c.execute_batch(include_str!(
        "../../migrations/898_switched_head_consults.sql"
    ))
    .unwrap();
    assert_eq!(c.total_changes(), changes);
}

fn reconcile_only(path: &Path) {
    let store = MigratingStore::for_open(cortexkit_store::open_sqlite(&descriptor(path)).unwrap());
    store
        .with_conn(crate::presence_delivery::register_unknown)
        .unwrap();
    reconcile(&store).unwrap();
}

fn execute(path: &Path, sql: &str, values: impl rusqlite::Params) {
    Connection::open(path)
        .unwrap()
        .execute(sql, values)
        .unwrap();
}

/// Remove the baseline's own version row, which only a store that went
/// through the baseline check carries.
fn without_baseline_row(mut snapshot: Snapshot) -> Snapshot {
    let marker = format!("'{NAMESPACE}'");
    let rows = snapshot.rows.get_mut("cortexkit_schema_version").unwrap();
    let before = rows.len();
    rows.retain(|row| row[0] != marker);
    assert_eq!(before - rows.len(), 1, "exactly one baseline version row");
    snapshot
}

fn open_error(path: &Path) -> String {
    match AlfonsoCoreStore::open_cut_release(&descriptor(path)) {
        Ok(_) => panic!("the store opened"),
        Err(error) => error.to_string(),
    }
}

/// The snapshot was taken from a store built through every namespace chain
/// before they were deleted, so this compares the baseline with that history.
#[test]
fn a_new_store_runs_the_baseline_and_matches_the_chain_built_schema() {
    let scratch = ScratchDir::new("baseline-fresh");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(classify(&conn).unwrap(), State::Marked);
    let recorded = recorded_versions(&conn).unwrap();
    for (namespace, version) in versions() {
        assert_eq!(recorded.get(namespace), Some(&version), "{namespace}");
    }
    assert_eq!(recorded.get(NAMESPACE), Some(&VERSION));
    let actual = without_baseline_row(snapshot_of(&path));
    let differences = Snapshot::from_text(SNAPSHOT).unwrap().differences(&actual);
    assert!(
        differences.is_empty(),
        "a baseline store differs from the chain-built snapshot:\n{}",
        differences.join("\n")
    );
    // A second baseline check finds the store marked and changes no schema.
    drop(conn);
    reconcile_only(&path);
    assert_eq!(snapshot_of(&path).objects, actual.objects);
}

/// A store that reached the baseline versions through the deleted history
/// has the baseline's schema and rows without its version row. Removing that
/// row from a baseline store makes one.
#[test]
fn a_store_at_the_baseline_versions_is_marked_and_otherwise_unchanged() {
    let scratch = ScratchDir::new("baseline-at");
    let built = scratch.path().join("built.db");
    reconcile_only(&built);
    // A user row, so the comparison covers data beyond the seeded rows.
    execute(
        &built,
        "INSERT INTO wake_policy (policy_id, scope_kind, scope_key, source_kind, source_key,
             min_interval_ms, break_through, created_by, created_at, updated_at)
         VALUES ('wp_0123456789abcdef', 'global', '', 'room_post', 'probe', 5, 0, 'test', 1, 1)",
        [],
    );
    let unmarked = scratch.path().join("unmarked.db");
    let marked = scratch.path().join("marked.db");
    copy_store(&built, &unmarked);
    copy_store(&built, &marked);
    execute(
        &unmarked,
        "DELETE FROM cortexkit_schema_version WHERE namespace = ?1",
        [NAMESPACE],
    );
    assert_eq!(
        classify(&Connection::open(&unmarked).unwrap()).unwrap(),
        State::AtBaseline
    );
    let before = snapshot_of(&unmarked);
    reconcile_only(&unmarked);
    reconcile_only(&marked);
    assert_eq!(
        classify(&Connection::open(&unmarked).unwrap()).unwrap(),
        State::Marked
    );
    // Nothing ran: no migration recorded a version, and no schema changed.
    let after = without_baseline_row(snapshot_of(&unmarked));
    assert_eq!(
        after.rows["cortexkit_schema_version"],
        before.rows["cortexkit_schema_version"]
    );
    assert_eq!(after.objects, before.objects);
    // The data matches the same store opened with its marker already present.
    let differences = without_baseline_row(snapshot_of(&marked)).differences(&after);
    assert!(
        differences.is_empty(),
        "the newly marked store differs from the already marked one:\n{}",
        differences.join("\n")
    );
    assert!(after.rows["wake_policy"]
        .iter()
        .any(|row| row[0] == "'wp_0123456789abcdef'"));
}

/// Build a store from the chain-built snapshot itself rather than from the
/// baseline SQL: every table, its rows, then indexes, views and triggers.
/// Cells the snapshot records only as a birth time or random token get 1.
fn store_from_snapshot(path: &Path, snapshot: &Snapshot) {
    let conn = Connection::open(path).unwrap();
    // Thousands of statements: flushed to disk one by one, they take minutes on Windows.
    conn.execute_batch("BEGIN").unwrap();
    let created = move |kind: &'static str| {
        snapshot
            .objects
            .iter()
            .filter(move |object| object.kind == kind && !object.name.starts_with("sqlite_"))
    };
    for object in created("table") {
        conn.execute_batch(&object.sql).unwrap();
    }
    for (table, rows) in &snapshot.rows {
        // The snapshot lists each row's writable columns in column order.
        let columns: Vec<String> = conn
            .prepare("SELECT name FROM pragma_table_xinfo(?1) WHERE hidden = 0 ORDER BY cid")
            .unwrap()
            .query_map([table], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let columns = columns
            .iter()
            .map(|column| format!("\"{column}\""))
            .collect::<Vec<_>>()
            .join(", ");
        for row in rows {
            let cells: Vec<&str> = row
                .iter()
                .map(|cell| if cell == snapshot::BIRTH { "1" } else { cell })
                .collect();
            conn.execute(
                &format!(
                    "INSERT INTO \"{table}\" ({columns}) VALUES ({})",
                    cells.join(", ")
                ),
                [],
            )
            .unwrap_or_else(|error| panic!("row of {table}: {error}"));
        }
    }
    for kind in ["index", "view", "trigger"] {
        for object in created(kind) {
            conn.execute_batch(&object.sql).unwrap();
        }
    }
    conn.execute_batch("COMMIT").unwrap();
}

fn version_rows(path: &Path) -> BTreeSet<(String, u32, i64)> {
    Connection::open(path)
        .unwrap()
        .prepare("SELECT namespace, version, applied_at_unix FROM cortexkit_schema_version")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// A store built through migration 890 gets the same schema as a fresh open,
/// without replaying migration history or skipping post-baseline migrations.
#[test]
fn a_store_at_890_runs_only_the_later_migrations_and_matches_a_fresh_open() {
    let scratch = ScratchDir::new("baseline-chain-890");
    let path = scratch.path().join("store.db");
    store_from_snapshot(&path, &Snapshot::from_text(SNAPSHOT).unwrap());
    let conn = Connection::open(&path).unwrap();
    let recorded = recorded_versions(&conn).unwrap();
    assert_eq!(recorded.get(NAMESPACE), None);
    assert_eq!(recorded.get("agent_inbox"), Some(&32));
    assert_eq!(recorded.get("room_hub"), Some(&19));
    assert_eq!(recorded.get("antigravity_head_harness"), Some(&1));
    assert_eq!(recorded.get("ask"), Some(&53));
    assert_eq!(recorded.get("flow_packages"), Some(&9));
    assert_eq!(recorded.get("inbox_receipt_prune_floor"), None);
    assert_eq!(recorded.get("agent_move"), Some(&15));
    assert_eq!(recorded.get("agent_configuration"), Some(&15));
    assert_eq!(classify(&conn).unwrap(), State::AtBaseline);
    drop(conn);

    execute(
        &path,
        "INSERT INTO agent_configuration (agent_id, persona_id, revision, updated_at_ms, updated_by)
         VALUES ('legacy-agent', 'swe-head', 2, 1, 'person')",
        [],
    );
    execute(
        &path,
        "INSERT INTO ask_requests (request_id, recipient_kind, asker_session_id, question, asked_at)
         VALUES ('legacy-ask', 'user', 'legacy-session', 'fixture', 1)",
        [],
    );
    let legacy_photo = "art_0000000000000917";
    let digest = "a".repeat(64);
    execute(
        &path,
        "INSERT INTO artifact_blob (digest, byte_count, refcount, created_at)
         VALUES (?1, 200, 1, 1)",
        [&digest],
    );
    execute(
        &path,
        "INSERT INTO artifact (artifact_id, owner_agent_id, title, mime, kind, sealed, digest,
                               byte_count, created_at, sealed_at)
         VALUES (?1, 'legacy-agent', 'picture.png', 'image/png', 'file', 1, ?2, 200, 1, 1)",
        [legacy_photo, digest.as_str()],
    );
    execute(
        &path,
        "INSERT INTO ask_artifact (request_id, ordinal, artifact_id)
         VALUES ('legacy-ask', 0, ?1)",
        [legacy_photo],
    );
    let before = version_rows(&path);
    let store = AlfonsoCoreStore::open_cut_release(&descriptor(&path)).unwrap();
    store.check_foreign_keys().unwrap();
    let photo = store.artifact(legacy_photo).unwrap().unwrap();
    assert_eq!(photo.image_dimensions, None);
    let ask = prefrontal_core::ask::store::AskStore::get(&store, "legacy-ask")
        .unwrap()
        .unwrap();
    let projection = store.ask_wire_projection(&ask).unwrap();
    let attachment = &projection["attachments"][0];
    assert_eq!(attachment["artifactId"], legacy_photo);
    assert_eq!(attachment["byteCount"], 200);
    assert!(attachment.get("width").is_none());
    assert!(attachment.get("height").is_none());
    store
        .with_read(|conn| {
            assert!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_configuration WHERE agent_id = 'legacy-agent'
                 AND persona_id = 'swe-head' AND revision = 2 AND autonomy_level IS NULL
                 AND autonomy_only = 0)",
                [],
                |row| row.get::<_, bool>(0),
            )?);
            assert!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id = 'legacy-ask'
                 AND question = 'fixture' AND filing_head_agent_id IS NULL)",
                [],
                |row| row.get::<_, bool>(0),
            )?);
            Ok(())
        })
        .unwrap();
    drop(store);
    let after = version_rows(&path);
    assert!(before.is_subset(&after), "old version rows changed");
    assert_eq!(
        after
            .difference(&before)
            .map(|(name, version, _)| (name.as_str(), *version))
            .collect::<Vec<_>>(),
        [
            ("accepted_before", 1),
            ("agent_ability_flow", 1),
            ("agent_configuration", 16),
            ("agent_configuration", 17),
            ("agent_move", 16),
            ("agent_move", 17),
            ("agent_tool_choice", 1),
            ("artifact", 5),
            ("ask", 54),
            ("ask", 55),
            ("ask_frozen_countdown", 1),
            ("ask_open_again", 1),
            ("ask_review_news", 1),
            (NAMESPACE, VERSION),
            ("bus_reader_position", 1),
            ("bus_reader_position", 2),
            ("chat_commands", 1),
            ("codemode_run_scope", 7),
            ("consult", 107),
            ("dead_store_tables", 3),
            ("dead_store_tables", 4),
            ("dead_store_tables", 5),
            ("dead_store_tables", 6),
            ("delivery_capture", 1),
            ("entorhinal_registration_revision", 1),
            ("fed_handoff_retention", 1),
            ("flow_packages", 10),
            ("flow_template_instance_optional_expiry", 1),
            ("flows", 20),
            ("folder_change", 1),
            ("head_catalog_hold", 1),
            ("import_run", 4),
            ("imported_chat_adoption", 1),
            ("inbox_move_hold_person", 1),
            ("inbox_move_hold_set_at", 1),
            ("inbox_receipt_prune_floor", 1),
            ("mail_notice", 1),
            ("module_hook_permission", 1),
            ("payload_archive", 9),
            ("persona_release_notes", 1),
            ("plugin_access_notice", 1),
            ("private_persona", 1),
            ("push_phone_note", 1),
            ("push_phone_note", 2),
            ("quick_sessions", 3),
            ("quick_sessions", 4),
            ("quick_sessions", 5),
            ("quick_sessions", 6),
            ("quick_sessions", 7),
            ("quick_sessions", 8),
            ("quick_sessions", 9),
            ("quick_sessions", 10),
            ("replaced_computer", 1),
            ("room_hub", 20),
            ("room_hub", 21),
            ("room_hub_mention_coverage", 1),
            ("runner_head", 28),
            ("runner_head", 29),
            ("runner_head", 30),
            ("runner_head_move_wait", 1),
            ("runner_head_restart_prompt", 1),
            ("runner_head_session_hold", 1),
            ("runner_session_release", 6),
            ("runner_session_release", 7),
            ("session_description", 1),
            ("stored_work_ownership", 4),
            ("unshipped_work_told", 1),
            ("user_notice", 12),
            ("user_notice", 13),
            ("work_score", 1),
            ("worker_control", 1),
            ("worker_prompt", 1),
        ]
    );

    let fresh = scratch.path().join("fresh.db");
    production_open(&fresh);
    let upgraded = snapshot_of(&path);
    let fresh_snapshot = snapshot_of(&fresh);
    assert_eq!(upgraded.objects, fresh_snapshot.objects);
    assert_eq!(
        version_rows(&fresh)
            .into_iter()
            .map(|(name, version, _)| (name, version))
            .collect::<BTreeSet<_>>(),
        after
            .iter()
            .map(|(name, version, _)| (name.clone(), *version))
            .collect::<BTreeSet<_>>()
    );

    production_open(&path);
    assert_eq!(version_rows(&path), after);
    assert_eq!(snapshot_of(&path).objects, upgraded.objects);
}

#[test]
fn a_store_below_the_baseline_is_refused_naming_the_baseline_and_left_unchanged() {
    let scratch = ScratchDir::new("baseline-behind");
    let path = scratch.path().join("store.db");
    // Start at the baseline so no post-baseline version can mask the missing row.
    reconcile_only(&path);
    execute(
        &path,
        "DELETE FROM cortexkit_schema_version
         WHERE namespace = ?1 OR (namespace = ?2 AND version = ?3)",
        params![NAMESPACE, "agent_configuration", 15],
    );
    let before = snapshot_of(&path);
    let error = open_error(&path);
    for expected in [
        "store_behind_baseline",
        &format!("schema baseline {VERSION}"),
        SOURCE,
        "first agent_configuration at version 14 where the baseline needs 15",
    ] {
        assert!(
            error.contains(expected),
            "{expected:?} missing from: {error}"
        );
    }
    assert_eq!(snapshot_of(&path), before);
}

#[test]
fn a_store_a_newer_build_migrated_is_refused_as_ahead() {
    let scratch = ScratchDir::new("baseline-ahead");
    let path = scratch.path().join("store.db");
    production_open(&path);
    execute(
        &path,
        "INSERT INTO cortexkit_schema_version VALUES (?1, ?2, 0)",
        params!["agent_configuration", 18],
    );
    let error = open_error(&path);
    assert!(
        error.contains("store_ahead: namespace agent_configuration is at version 18 but this binary knows only up to 17"),
        "{error}"
    );
}

#[test]
fn a_migration_at_open_without_an_after_entry_is_refused() {
    let scratch = ScratchDir::new("baseline-after-guard");
    let path = scratch.path().join("store.db");
    let store = MigratingStore::for_open(cortexkit_store::open_sqlite(&descriptor(&path)).unwrap());
    let error = store
        .migrate(
            "unlisted_namespace",
            &[Migration {
                version: 1,
                statements: "CREATE TABLE unlisted (id INTEGER);",
            }],
        )
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(
            "namespace unlisted_namespace migrates at open but has no baseline::AFTER entry"
        ),
        "{error}"
    );
}

/// Tests seed agents through INSTEAD OF triggers on the `agent` view. Only
/// the test open installs them; the production open must not.
#[test]
fn only_the_test_open_installs_the_agent_view_triggers() {
    let triggers = |path: &Path| -> i64 {
        Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'trigger' AND name GLOB ?1",
                [format!("{}*", crate::test_agent_view::TRIGGER_PREFIX)],
                |row| row.get(0),
            )
            .unwrap()
    };
    let scratch = ScratchDir::new("baseline-test-agent-view");
    let production = scratch.path().join("production.db");
    production_open(&production);
    assert_eq!(triggers(&production), 0);
    let test = scratch.path().join("test.db");
    drop(AlfonsoCoreStore::open(&descriptor(&test)).unwrap());
    assert_eq!(triggers(&test), 6);
}

#[test]
fn move_hold_set_at_migration_backfills_existing_claims() {
    let scratch = ScratchDir::new("inbox-move-hold-set-at-migration");
    let path = scratch.path().join("store.db");
    reconcile_only(&path);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    conn.execute(
        "INSERT INTO inbox_dnd_layer(layer,agent_id,until_ms,created_at_ms,updated_at_ms)
         VALUES('move_hold','h',NULL,42,42)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO inbox_move_hold_claim(agent_id,claim,until_ms,created_at_ms)
         VALUES('h','person',NULL,42)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO inbox_move_hold_claim(agent_id,claim,until_ms,created_at_ms)
         VALUES('h','restart',500,43)",
        [],
    )
    .unwrap();
    drop(conn);

    production_open(&path);
    production_open(&path);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(
        recorded_versions(&conn)
            .unwrap()
            .get("inbox_move_hold_set_at"),
        Some(&1)
    );
    let rows = conn
        .prepare(
            "SELECT claim,set_at_ms FROM inbox_move_hold_claim WHERE agent_id='h' ORDER BY claim",
        )
        .unwrap()
        .query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            ("person".to_owned(), Some(42)),
            ("restart".to_owned(), Some(43))
        ]
    );
}
