use prefrontal_core::consult::store::ConsultStore;
use rusqlite::{params, types::Value, Connection};

use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};

const DAY_MS: i64 = 86_400_000;
const NOW: i64 = 100 * DAY_MS;
const HEAD_SHA: &str = "0123456789abcdef";

fn fixture() -> (ScratchDir, AlfonsoCoreStore, Connection) {
    let dir = ScratchDir::new("refired-payload-aging");
    let db = dir.join("store.db");
    let store = open_migrated_for_tests(&dev_descriptor(
        "refired-payload-aging",
        db.to_string_lossy(),
    ))
    .unwrap();
    let conn = Connection::open(db).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    (dir, store, conn)
}

fn insert_spec(conn: &Connection, id: &str, phase: &str, updated_at: i64, source: Option<&str>) {
    conn.execute(
        "INSERT INTO consult
         (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,
          phase,created_at,updated_at,terminal_reason,caller_origin_dir,caller_project_id,
          caller_project_id_provisional,caller_project_id_provisional_since,evidence_head_sha)
         VALUES (?1,'spec','test','/tmp','{}','{}',?2,1,?3,'settled','/tmp','fixture-project',0,NULL,?4)",
        params![id, phase, updated_at, HEAD_SHA],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO campaign (campaign_id,phase,created_at,updated_at,refired_from)
         VALUES (?1,?2,1,?3,?4)",
        params![id, phase, updated_at, source],
    )
    .unwrap();
}

fn insert_attempt(conn: &Connection, id: &str, source: &str, state: &str, settled_at: Option<i64>) {
    conn.execute(
        "INSERT INTO llm_attempt
         (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
          payload_digest,registry_context_json,session_id,send_id,state,next_action_at,created_at,sent_at,settled_at,usage_json,model_key,result_ref,error_json)
         VALUES (?1,?2,'spec','fanout',0,'slot0:'||?1,1,0,?1,
                 '{\"route\":\"fixture\"}',?1,?1,?3,2,1,2,?4,
                 '{\"input_tokens\":12,\"output_tokens\":3}','fixture/model','result','{}')",
        params![id, source, state, settled_at],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt_body VALUES (?1,'{\"prompt\":\"frozen request\"}')",
        [id],
    )
    .unwrap();
}

fn assert_payload_present(store: &AlfonsoCoreStore, id: &str, present: bool) {
    let attempt = store.get_llm_attempt(id).unwrap().unwrap();
    assert_eq!(attempt.send_payload_json.is_empty(), !present);
    assert_eq!(attempt.payload_digest, id);
}

#[test]
fn refired_spec_payload_aging_still_waits_until_late_verdict_window_closes() {
    let (_dir, store, conn) = fixture();
    insert_spec(
        &conn,
        "source",
        "failed",
        NOW - AlfonsoCoreStore::LATE_VERDICT_RECOVERY_WINDOW_MS,
        None,
    );
    insert_spec(&conn, "successor", "done", 1, Some("source"));
    insert_attempt(&conn, "late-attempt", "source", "dead", Some(1));
    conn.execute(
        "UPDATE llm_attempt SET error_json='{\"code\":\"member_outcome_unknown\"}' WHERE attempt_id='late-attempt'",
        [],
    )
    .unwrap();

    // Late-verdict recovery excludes spec seats, but payload aging still keeps
    // the request through the end of the recovery window.
    assert!(store
        .list_late_verdict_recovery_candidates(NOW, 10)
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW, 14, 10)
            .unwrap(),
        0
    );
    assert_payload_present(&store, "late-attempt", true);

    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW + 1, 14, 10)
            .unwrap(),
        1
    );
    assert_payload_present(&store, "late-attempt", false);
}

#[test]
fn refired_payload_aging_waits_until_parent_terminal_cancel_window_closes() {
    let (_dir, store, conn) = fixture();
    insert_spec(&conn, "source", "superseded", 1, None);
    insert_spec(&conn, "successor", "failed", 1, Some("source"));
    let settled_at = NOW - AlfonsoCoreStore::PARENT_TERMINAL_RUN_CANCEL_WINDOW_MS;
    insert_attempt(
        &conn,
        "cancel-attempt",
        "source",
        "canceled",
        Some(settled_at),
    );
    conn.execute(
        "UPDATE llm_attempt SET error_json='{\"code\":\"parent_terminal\"}' WHERE attempt_id='cancel-attempt'",
        [],
    )
    .unwrap();

    let candidates = store
        .list_parent_terminal_runs_to_cancel(settled_at, 10)
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].attempt_id, "cancel-attempt");
    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW, 14, 10)
            .unwrap(),
        0
    );
    assert_payload_present(&store, "cancel-attempt", true);

    assert!(store
        .list_parent_terminal_runs_to_cancel(settled_at + 1, 10)
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW + 1, 14, 10)
            .unwrap(),
        1
    );
    assert_payload_present(&store, "cancel-attempt", false);
}

fn durable_rows(conn: &Connection, table: &str) -> Vec<Vec<Value>> {
    let mut statement = conn
        .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
        .unwrap();
    let columns: Vec<_> = statement
        .column_names()
        .enumerate()
        .filter(|(_, name)| *name != "payload_aging_complete")
        .map(|(index, _)| index)
        .collect();
    statement
        .query_map([], |row| {
            columns.iter().map(|index| row.get(*index)).collect()
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn settled_refire_payloads_age_in_chunks_without_losing_usage_proof_or_evidence() {
    let (_dir, store, conn) = fixture();
    let terminal_phases = ["done", "failed", "superseded"];
    for phase in terminal_phases {
        let source = format!("source-{phase}");
        insert_spec(&conn, &source, phase, 1, None);
        for successor_phase in terminal_phases {
            insert_spec(
                &conn,
                &format!("{source}-{successor_phase}"),
                successor_phase,
                1,
                Some(&source),
            );
        }
        for state in ["replied", "failed", "canceled", "dead", "superseded"] {
            insert_attempt(&conn, &format!("{source}-{state}"), &source, state, Some(2));
        }
        conn.execute(
            "INSERT INTO consult_evidence
             (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
             VALUES (?1,'source-unit',1,'snippet','{}','producer','fingerprint',1)",
            [&source],
        )
        .unwrap();
    }
    store.backfill_terminal_consult_usage(100).unwrap();
    let tables = [
        "consult",
        "campaign",
        "llm_attempt",
        "consult_evidence",
        "consult_terminal_tombstone",
        "consult_usage_summary",
        "consult_usage_model",
    ];
    let before: Vec<_> = tables
        .iter()
        .map(|table| durable_rows(&conn, table))
        .collect();

    assert_eq!(
        store.age_terminal_llm_attempt_payloads(NOW, 14, 2).unwrap(),
        2
    );
    let aged: Vec<String> = conn
        .prepare("SELECT attempt_id FROM llm_attempt a WHERE NOT EXISTS (SELECT 1 FROM llm_attempt_body b WHERE b.attempt_id=a.attempt_id) ORDER BY attempt_id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(aged, ["source-done-canceled", "source-done-dead"]);
    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW, 14, 100)
            .unwrap(),
        13
    );
    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW, 14, 100)
            .unwrap(),
        0
    );

    for (table, rows) in tables.iter().zip(before) {
        assert_eq!(durable_rows(&conn, table), rows, "{table}");
    }
    for phase in terminal_phases {
        assert!(store
            .validate_consult_usage_summary(&format!("source-{phase}"))
            .unwrap());
    }
    assert_eq!(store.prune_raw_consult_attempts(NOW, 7, 100).unwrap(), 0);
    assert_eq!(store.prune_consult_evidence(NOW, 7, 100).unwrap(), 0);

    // A later refire still imports the source's gathered evidence after its
    // frozen requests have aged. Aging keeps both the evidence and the repository
    // commit SHA that identifies its source snapshot.
    insert_spec(&conn, "future-refire", "gather", NOW, None);
    assert!(store
        .reuse_consult_evidence("source-superseded", "future-refire", HEAD_SHA, NOW)
        .unwrap());
    assert_eq!(
        conn.query_row(
            "SELECT unit_json FROM consult_evidence WHERE consult_id='future-refire' AND unit_id='source-unit'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        "{}"
    );
}

#[test]
fn refired_payload_aging_requires_terminal_lineage_and_known_settlement() {
    let (_dir, store, conn) = fixture();
    insert_spec(&conn, "live-source", "gather", 1, None);
    insert_spec(
        &conn,
        "live-source-successor",
        "done",
        1,
        Some("live-source"),
    );
    insert_spec(&conn, "mixed-source", "failed", 1, None);
    insert_spec(
        &conn,
        "settled-successor",
        "failed",
        1,
        Some("mixed-source"),
    );
    insert_spec(
        &conn,
        "unsettled-successor",
        "mint_pending",
        1,
        Some("mixed-source"),
    );
    insert_spec(&conn, "unknown-source", "superseded", 1, None);
    insert_spec(
        &conn,
        "unknown-successor",
        "done",
        1,
        Some("unknown-source"),
    );
    insert_attempt(
        &conn,
        "live-source-attempt",
        "live-source",
        "replied",
        Some(2),
    );
    insert_attempt(&conn, "mixed-attempt", "mixed-source", "replied", Some(2));
    insert_attempt(&conn, "unknown-attempt", "unknown-source", "failed", None);

    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW, 14, 100)
            .unwrap(),
        0
    );
    for attempt in ["live-source-attempt", "mixed-attempt", "unknown-attempt"] {
        assert_payload_present(&store, attempt, true);
    }
    conn.execute_batch(
        "UPDATE consult SET phase='done' WHERE consult_id IN ('live-source','unsettled-successor');
         UPDATE campaign SET phase='done' WHERE campaign_id IN ('live-source','unsettled-successor');
         UPDATE llm_attempt SET settled_at=2 WHERE attempt_id='unknown-attempt';",
    )
    .unwrap();
    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW, 14, 100)
            .unwrap(),
        3
    );
}

#[test]
fn payload_aging_backfill_keeps_bodies_and_journals_eligible() {
    let (_dir, store, conn) = fixture();
    insert_spec(&conn, "source", "done", 1, None);
    for id in ["aged", "body-only", "journal-only", "body-and-journal"] {
        insert_attempt(&conn, id, "source", "replied", Some(2));
    }
    conn.execute_batch(
        "DELETE FROM llm_attempt_body WHERE attempt_id IN ('aged','journal-only');
         INSERT INTO llm_attempt_send_journal VALUES
          ('journal-only','journal-only','{}'),('body-and-journal','body-and-journal','{}');",
    )
    .unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    let complete: Vec<String> = conn
        .prepare("SELECT attempt_id FROM llm_attempt WHERE payload_aging_complete=1")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(complete, ["aged"]);
    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW, 14, 10)
            .unwrap(),
        3
    );
}

#[test]
fn payload_aging_skips_backfilled_and_newly_aged_history_after_reopen() {
    use prefrontal_core::write_ledger::with_store_label;

    let (dir, store, conn) = fixture();
    insert_spec(&conn, "history", "done", 1, None);
    insert_spec(&conn, "held", "done", 1, None);
    insert_spec(&conn, "successor", "gather", 1, Some("held"));
    insert_attempt(&conn, "held-body", "held", "replied", Some(2));
    insert_attempt(&conn, "fresh-body", "history", "replied", Some(2));
    // Use the size of the old history on a long-lived store. Wide metadata makes
    // reading an attempt row for each missing payload visible in the page count.
    conn.execute_batch(
        "WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<6971)
         INSERT INTO llm_attempt
          (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
           payload_digest,registry_context_json,session_id,send_id,state,next_action_at,created_at,settled_at)
         SELECT 'old-'||i,'history','spec','fanout',0,'slot:'||i,1,0,'digest',
                json_object('context',printf('%012000d',0)), 'old-'||i,'old-'||i,'replied',2,0,2
           FROM seq;",
    )
    .unwrap();
    let held = store
        .with_conn(crate::startup_indexes::prepare_payload_aging_index)
        .unwrap()
        .unwrap();
    eprintln!("payload aging backfill/index writer hold (6,971 old attempts): {held:?}");
    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW, 14, 10)
            .unwrap(),
        1
    );
    assert_payload_present(&store, "fresh-body", false);
    assert_payload_present(&store, "held-body", true);
    let still_pending: String = conn
        .query_row(
            "SELECT group_concat(attempt_id) FROM llm_attempt WHERE payload_aging_complete=0",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(still_pending, "held-body");

    drop(store);
    let ledger = crate::write_ledger::IsolatedRegistry::install();
    let store = open_migrated_for_tests(&dev_descriptor(
        "refired-payload-aging",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    assert!(store
        .with_conn(crate::startup_indexes::prepare_payload_aging_index)
        .unwrap()
        .is_none());
    assert_eq!(
        with_store_label("payload-aging:reopened", || store
            .age_terminal_llm_attempt_payloads(NOW, 14, 10))
        .unwrap(),
        0
    );
    let pages = ledger
        .registry
        .pending()
        .into_iter()
        .find(|row| row.domain == "store:payload-aging:reopened")
        .unwrap()
        .read_bytes
        / 4096;
    eprintln!("payload aging after reopen: {pages} page misses");
    // The first read on a new connection also loads the SQLite schema. Allow
    // for that fixed cost, but not a page lookup for each old attempt.
    assert!(
        pages <= 256,
        "payload aging reread history: {pages} page misses"
    );

    // A late receipt can add a journal after the first aging pass. It must not
    // leave the attempt marked payload-free.
    assert!(store
        .record_attempt_broca_receipt("fresh-body", "fresh-body", "{}", Some("{}"))
        .unwrap());
    assert_eq!(
        store
            .pending_attempt_broca_request("fresh-body", "fresh-body")
            .unwrap()
            .as_deref(),
        Some("{}")
    );
    insert_attempt(&conn, "new-body", "history", "replied", Some(2));
    conn.execute(
        "UPDATE campaign SET phase='done' WHERE campaign_id='successor'",
        [],
    )
    .unwrap();
    assert_eq!(
        store
            .age_terminal_llm_attempt_payloads(NOW, 14, 10)
            .unwrap(),
        3
    );
    assert!(store
        .pending_attempt_broca_request("fresh-body", "fresh-body")
        .unwrap()
        .is_none());
    assert_payload_present(&store, "new-body", false);
    assert_payload_present(&store, "held-body", false);
}
