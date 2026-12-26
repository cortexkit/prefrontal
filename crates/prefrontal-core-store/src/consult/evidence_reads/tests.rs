use super::*;
use crate::consult::tests::TestDb;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

#[test]
fn evidence_presence_uses_a_covering_index_without_loading_bodies() {
    let db = TestDb::new("evidence-presence");
    let store = db.open();
    super::super::tests::create(&store, "present", 1);
    super::super::tests::create(&store, "empty", 1);
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO consult_evidence
             (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
             VALUES ('present','ev',1,'snippet',zeroblob(300000),'test','ev',1)",
                [],
            )?;
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {EVIDENCE_EXISTS}"))?
                .query_map(["present"], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                plan.iter()
                    .any(|step| step.contains("USING COVERING INDEX")
                        && step.contains("consult_id=?")),
                "{plan:?}"
            );
            Ok(())
        })
        .unwrap();
    let writers = store.writer_access_call_count();
    assert!(store.has_consult_evidence("present").unwrap());
    assert!(!store.has_consult_evidence("empty").unwrap());
    assert_eq!(store.writer_access_call_count(), writers);
}

#[test]
fn include_count_reads_no_frozen_body_columns() {
    let db = TestDb::new("include-count");
    let store = db.open();
    super::super::tests::create(&store, "counted", 1);
    super::super::tests::create(&store, "other", 1);
    store.with_conn(|conn| {
        let body = serde_json::json!({"text": "x".repeat(600_000)}).to_string();
        for (consult, id, seq, kind) in [
            ("counted", "first", 1, "include"),
            ("counted", "second", 2, "include"),
            ("counted", "snippet", 3, "snippet"),
            ("counted", "image", 4, "image_include"),
            ("other", "other-include", 1, "include"),
        ] {
            conn.execute(
                "INSERT INTO consult_evidence
                 (consult_id, unit_id, unit_seq, kind, unit_json, producer_key, source_fingerprint, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'test', ?2, 1)",
                params![consult, id, seq, kind, body],
            )?;
        }
        conn.execute("UPDATE consult_evidence SET superseded_by='second' WHERE unit_id='first'", [])?;
        Ok(())
    }).unwrap();

    let writers = store.writer_access_call_count();
    assert_eq!(store.count_consult_include_evidence("counted").unwrap(), 3);
    assert_eq!(store.count_consult_include_evidence("missing").unwrap(), 0);
    assert_eq!(store.writer_access_call_count(), writers);
    store
        .with_conn_mut(|conn| {
            conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "consult_evidence",
                    column_name,
                } if !matches!(column_name, "consult_id" | "kind" | "") => Authorization::Deny,
                _ => Authorization::Allow,
            }))?;
            let count = conn.query_row(INCLUDE_COUNT, ["counted"], |row| row.get::<_, i64>(0));
            let selects_body = conn
                .prepare("SELECT unit_json FROM consult_evidence")
                .is_err();
            conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            assert_eq!(count?, 3);
            assert!(selects_body, "the authorizer must forbid reading payloads");
            Ok(())
        })
        .unwrap();
}

#[test]
fn pictures_have_a_read_of_their_own_up_to_the_watermark() {
    let db = TestDb::new("picture-evidence");
    let store = db.open();
    super::super::tests::create(&store, "pictures", 1);
    store
        .with_conn(|conn| {
            for (id, seq, kind) in [
                ("text", 1, "include"),
                ("second", 3, "image_include"),
                ("first", 2, "image_include"),
                ("later", 4, "image_include"),
            ] {
                conn.execute(
                    "INSERT INTO consult_evidence
                     (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
                     VALUES ('pictures',?1,?2,?3,'{}','test',?1,1)",
                    params![id, seq, kind],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let ids = |records: Vec<EvidenceRecord>| {
        records
            .into_iter()
            .map(|record| record.unit_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ids(store.list_consult_picture_evidence("pictures", 3).unwrap()),
        ["first", "second"]
    );
    assert_eq!(
        ids(list_package(&store, "pictures", None).unwrap()),
        ["text"]
    );
}

#[test]
fn verdict_basis_projections_use_point_and_range_seeks_without_body_columns() {
    let db = TestDb::new("verdict-basis-plans");
    let store = db.open();
    store
        .with_conn_mut(|conn| {
            let plan = |sql| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(params!["consult", 42], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            };
            let round = plan(ROUND_WATERMARK)?;
            assert_eq!(round.len(), 1, "{round:?}");
            assert!(
                round[0].contains("sqlite_autoindex_panel_round_1 (consult_id=? AND round=?)"),
                "{round:?}"
            );
            let evidence = plan(EVIDENCE_STATUSES)?;
            assert_eq!(evidence.len(), 2, "{evidence:?}");
            assert!(
                evidence[0]
                    .contains("sqlite_autoindex_consult_evidence_2 (consult_id=? AND unit_seq<?)"),
                "{evidence:?}"
            );
            assert!(
                evidence[1].contains(
                    "sqlite_autoindex_consult_evidence_1 (consult_id=? AND unit_id=?) LEFT-JOIN"
                ),
                "{evidence:?}"
            );
            let observed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let denied = observed.clone();
            conn.authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "panel_round",
                    column_name,
                } if !matches!(column_name, "consult_id" | "round" | "evidence_watermark") => {
                    denied.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Authorization::Deny
                }
                AuthAction::Read {
                    table_name: "consult_evidence",
                    column_name,
                } if !matches!(
                    column_name,
                    "consult_id" | "unit_id" | "unit_seq" | "superseded_by"
                ) =>
                {
                    denied.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Authorization::Deny
                }
                _ => Authorization::Allow,
            }))?;
            let round = conn
                .prepare(ROUND_WATERMARK)
                .map(|stmt| stmt.column_count());
            let evidence = conn
                .prepare(EVIDENCE_STATUSES)
                .map(|stmt| stmt.column_count());
            let body_denied = conn
                .prepare("SELECT unit_json FROM consult_evidence")
                .is_err();
            conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            assert_eq!(round?, 1);
            assert_eq!(evidence?, 3);
            assert!(body_denied);
            assert_eq!(observed.load(std::sync::atomic::Ordering::Relaxed), 1);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.panel_round_evidence_watermark("missing", 0).unwrap(),
        None
    );
}
