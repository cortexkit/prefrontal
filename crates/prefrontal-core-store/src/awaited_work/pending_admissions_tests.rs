use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

const OLD_SQL: &str = "
    SELECT module_id, work_key, owner_id, owner_kind = 'worker' FROM awaited_work
    WHERE (notice_inbox_id IS NULL AND (handed_progress_seq IS NOT NULL OR progress_text IS NOT NULL OR
              (state IN ('done', 'failed', 'lost') AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL)))
       OR ((state IN ('done', 'failed', 'lost') AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL)
              AND handed_progress_seq IS NOT NULL AND EXISTS (
                  SELECT 1 FROM inbox_item WHERE item_id = awaited_work.notice_inbox_id AND state = 'pending'
              ))
    ORDER BY module_id, work_key";

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new("awaited-work-pending-admissions");
    let store = open_migrated_for_tests(&dev_descriptor(
        "awaited-work-pending-admissions",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO inbox_item (item_id, principal, delegated_source, target_kind, target_id,
                   family, idempotency_key, notice_json, attention, deliver_after_ms, state, created_at_ms)
                 VALUES ('pending', 'test', 'test', 'head', 'scope', 'awaited_work_result', 'p', '{}', 'ride', 1, 'pending', 1),
                        ('in-flight', 'test', 'test', 'head', 'scope', 'awaited_work_result', 'f', '{}', 'ride', 1, 'in_flight', 1);

                 WITH cases(provider, key, state, notice, staged, handed, delivered, dropped) AS (VALUES
                    ('zeta', 'a',                      'done',          NULL,        0, 0, 0, 0),
                    ('alpha', 'p-staged',              'open',          NULL,        1, 0, 0, 0),
                    ('alpha', 'p-handed',              'open',          NULL,        0, 1, 0, 0),
                    ('alpha', 'p-linked',              'open',          'pending',   0, 1, 0, 0),
                    ('alpha', 'p-empty',               'open',          NULL,        0, 0, 0, 0),
                    ('alpha', 'a',                     'done',          NULL,        1, 1, 0, 0),
                    ('alpha', 'done-queued',           'done',          'pending',   0, 1, 0, 0),
                    ('alpha', 'done-inflight',         'done',          'in-flight', 0, 1, 0, 0),
                    ('alpha', 'done-orphan',           'done',          'missing',   0, 1, 0, 0),
                    ('alpha', 'done-result-linked',    'done',          'pending',   0, 0, 0, 0),
                    ('alpha', 'done-delivered-linked', 'done',          'pending',   0, 1, 1, 0),
                    ('alpha', 'done-dropped-linked',   'done',          'pending',   0, 1, 0, 1),
                    ('alpha', 'done-delivered-handed', 'done',          NULL,        0, 1, 1, 0),
                    ('alpha', 'failed-bare',           'failed',        NULL,        0, 0, 0, 0),
                    ('alpha', 'failed-delivered',      'failed',        NULL,        0, 0, 1, 0),
                    ('alpha', 'failed-queued',         'failed',        'pending',   0, 1, 0, 0),
                    ('alpha', 'lost-bare',             'lost',          NULL,        0, 0, 0, 0),
                    ('alpha', 'lost-dropped',          'lost',          NULL,        0, 0, 0, 1),
                    ('alpha', 'lost-queued',           'lost',          'pending',   0, 1, 0, 0),
                    ('alpha', 'cancelled-bare',        'cancelled',     NULL,        0, 0, 0, 0),
                    ('alpha', 'cancelled-linked',      'cancelled',     'pending',   0, 1, 0, 0),
                    ('alpha', 'session-ended-bare',    'session_ended', NULL,        0, 0, 0, 0),
                    ('alpha', 'session-ended-linked',  'session_ended', 'pending',   0, 1, 0, 0)
                 )
                 INSERT INTO awaited_work (module_id, work_key, owner_kind, owner_id, label, state,
                      instance, opened_at_ms, ended_at_ms, notice_inbox_id, progress_text,
                      handed_progress_seq, handed_progress_text, delivered_at_ms, result_dropped_at_ms)
                 SELECT provider, key, CASE WHEN provider = 'zeta' THEN 'worker' ELSE 'head' END,
                        'owner-' || provider, key, state, 'test', 1, CASE WHEN state <> 'open' THEN 2 END,
                        notice, CASE WHEN staged THEN 'staged' END, NULLIF(handed, 0),
                        CASE WHEN handed THEN 'handed' END, CASE WHEN delivered THEN 3 END,
                        CASE WHEN dropped THEN 3 END FROM cases;",
            )
        })
        .unwrap();
    (scratch, store)
}

#[test]
fn pending_admissions_uses_both_partial_indexes() {
    let (_scratch, store) = fixture();
    let explain = |sql: &str| {
        store
            .with_read(|conn| {
                let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(3))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    let old = explain(OLD_SQL);
    let new = explain(PENDING_ADMISSIONS_SQL);
    eprintln!("old plan: {old:?}\nnew plan: {new:?}");

    let indexes = [
        "awaited_work_pending_admission",
        "awaited_work_pending_supersession",
    ];
    for index in indexes {
        assert!(new.iter().any(|step| step.contains(index)), "{new:?}");
    }
    assert!(
        new.iter().all(|step| !step.starts_with("SCAN awaited_work")
            || indexes.iter().any(|&index| step.contains(index))),
        "full awaited_work scan: {new:?}"
    );
}

#[test]
fn pending_admissions_matches_legacy_rows_in_key_order() {
    let (_scratch, store) = fixture();
    let old = store
        .with_read(|conn| {
            let mut stmt = conn.prepare(OLD_SQL)?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, bool>(3)?,
                ))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    let new = store
        .awaited_work_pending_admissions()
        .unwrap()
        .into_iter()
        .map(|r| (r.module, r.key, r.owner, r.worker))
        .collect::<Vec<_>>();
    assert_eq!(new, old);
    let keys = new
        .iter()
        .map(|(module, key, _, _)| (module.as_str(), key.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        keys,
        [
            ("alpha", "a"),
            ("alpha", "done-delivered-handed"),
            ("alpha", "done-queued"),
            ("alpha", "failed-bare"),
            ("alpha", "failed-queued"),
            ("alpha", "lost-bare"),
            ("alpha", "lost-queued"),
            ("alpha", "p-handed"),
            ("alpha", "p-staged"),
            ("zeta", "a"),
        ]
    );
}
