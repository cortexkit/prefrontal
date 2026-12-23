use super::*;
use crate::ask::hire_decision::PENDING_HIRE_RETIRE_CLEANUP;
use crate::hire_request::RETIRED_HIRE_REQUESTS;
use crate::runner_head::switch_harness::app::RETIRED_APP_SWITCHES;

#[test]
fn retired_cleanup_reads_seek_by_owner() {
    let scratch = crate::ScratchDir::new("retired-work-plan");
    let desc = crate::dev_descriptor(
        "retired-work-plan",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&desc).unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    store.with_read(|conn| {
        for (sql, required) in [
            (RETIRED_OPEN_WORK, &[
                "SEARCH o USING COVERING INDEX work_owner_agent (agent_id=? AND kind=?)",
                "SEARCH w USING COVERING INDEX ownership_live_items (id=?)",
                "SEARCH a USING INDEX ask_requests_parent_pending_idx (parent_session_id=?)",
                "SEARCH w USING INDEX awaited_work_owner (owner_kind=? AND owner_id=? AND state=?)",
                "SEARCH s USING INDEX agent_sidekick_owner_history (agent_id=?)",
            ][..]),
            (USER_ASKS, &[
                "SEARCH ask_requests USING INDEX ask_requests_retired_owner_pending_idx (<expr>=?)",
                "SEARCH a USING INDEX ask_requests_user_asker_pending_idx (asker_session_id=?)",
                "SEARCH a USING INDEX ask_requests_user_task_pending_idx (task_id=?)",
            ][..]),
            (RETIRED_APP_SWITCHES, &[
                "runner_head_harness_switch_open (agent_id=?)",
                "runner_head_harness_switch_retired_release_idx (agent_id=?)",
            ][..]),
            (RETIRED_HIRE_REQUESTS, &["idx_hire_requests_agent (agent_id=?)"][..]),
            (PENDING_HIRE_RETIRE_CLEANUP, &["hire_decisions_cleanup (agent_id=?)"][..]),
        ] {
            for query in [sql.to_string(), format!("SELECT EXISTS({sql})")] {
                let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {query}"))?
                    .query_map(["agent_aaaaaaaa"], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for seek in required {
                    assert!(plan.iter().any(|step| step.starts_with("SEARCH ") && step.contains(seek)), "missing {seek}: {plan:?}");
                }
                assert!(plan.iter().all(|step| !step.starts_with("SCAN w USING INDEX ownership_live_items")), "{plan:?}");
            }
        }
        Ok(())
    }).unwrap();
}
