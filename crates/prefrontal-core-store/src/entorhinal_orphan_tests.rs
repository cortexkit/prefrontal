use super::*;
use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};

#[test]
fn orphan_candidates_preserve_results_before_and_after_index_build() {
    let scratch = crate::ScratchDir::new("entorhinal-orphan-candidates");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "entorhinal-orphan-candidates",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    // Include NULL and empty session IDs as well as both runner substrates.
    for (id, substrate, session, state, finalized, reclaimed, reason) in [
        (
            "ended",
            Some("other"),
            Some("s"),
            "completed",
            Some(10),
            None,
            None,
        ),
        (
            "live",
            Some("other"),
            Some("s"),
            "running",
            None,
            None,
            None,
        ),
        (
            "runner-ended",
            Some("broca"),
            Some("s"),
            "completed",
            Some(10),
            None,
            None,
        ),
        (
            "runner-live",
            Some("thalamus-opencode"),
            Some("s"),
            "running",
            None,
            None,
            None,
        ),
        (
            "runner-empty",
            Some("broca"),
            Some(""),
            "completed",
            Some(10),
            None,
            None,
        ),
        (
            "runner-null",
            Some("broca"),
            None,
            "completed",
            Some(10),
            None,
            None,
        ),
        (
            "null-substrate",
            None,
            Some("s"),
            "completed",
            Some(10),
            None,
            None,
        ),
        (
            "cancel-reclaimed",
            Some("other"),
            None,
            "cancelled",
            None,
            Some(10),
            None,
        ),
        (
            "cancel-open",
            Some("other"),
            None,
            "cancelled",
            None,
            None,
            None,
        ),
        (
            "cancel-breaker",
            Some("other"),
            None,
            "cancelled",
            None,
            Some(10),
            Some("circuit_breaker"),
        ),
    ] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    substrate: substrate.map(str::to_owned),
                    task_state: Some(state.into()),
                    status_snapshot: state.into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store.with_conn(|c| {
            c.execute("UPDATE manager_task SET session_id=?2, finalized_at=?3, worktree_reclaimed_at=?4, terminal_reason=?5 WHERE background_task_id=?1",
                params![id, session.map(|s| if s == "s" { id } else { s }), finalized, reclaimed, reason])?;
            Ok(())
        }).unwrap();
    }
    store.with_conn(|c| {
        for (i, id) in ["missing", "ended", "live", "runner-ended", "runner-live", "runner-empty", "runner-null", "null-substrate", "cancel-reclaimed", "cancel-open", "cancel-breaker", "future", "settled"].iter().enumerate() {
            c.execute("INSERT INTO entorhinal_session_sync (background_task_id,op,outcome,attempts,retry_due_at,updated_at) VALUES (?1,'end',?2,?3,?4,?5)",
                params![id, (*id == "settled").then_some("ended"), (i % 2) as i64, (*id == "future").then_some(200), i as i64])?;
        }
        c.execute("INSERT INTO entorhinal_session_sync (background_task_id,op,updated_at) VALUES ('runner-only','runner',0)", [])?;
        Ok(())
    }).unwrap();
    let old = format!("SELECT sync.background_task_id FROM entorhinal_session_sync sync
        LEFT JOIN manager_task task ON task.background_task_id=sync.background_task_id
        WHERE sync.op='end' AND sync.outcome IS NULL AND COALESCE(sync.retry_due_at,0)<=?1
          AND (task.background_task_id IS NULL OR ({SESSION_ENDED_PREDICATE} AND NOT COALESCE(({BROCA_SESSION_TASK}),0)))
        ORDER BY sync.attempts > 0, sync.updated_at, sync.background_task_id LIMIT ?2");
    for built in [false, true] {
        if built {
            store.prepare_deferred_migration_indexes().unwrap();
        }
        for now in [100, 200] {
            for limit in [0, 1, 3, 100] {
                let expected: Vec<String> = store
                    .with_read(|c| {
                        c.prepare(&old)?
                            .query_map(params![now, limit], |r| r.get(0))?
                            .collect()
                    })
                    .unwrap();
                assert_eq!(
                    store
                        .entorhinal_orphan_end_candidates(now, limit as usize)
                        .unwrap(),
                    expected,
                    "built={built} now={now} limit={limit}"
                );
            }
        }
        assert_eq!(
            store.entorhinal_orphan_end_candidates(100, 100).unwrap(),
            [
                "missing",
                "runner-null",
                "cancel-reclaimed",
                "ended",
                "runner-empty",
                "null-substrate"
            ]
        );
    }
}
