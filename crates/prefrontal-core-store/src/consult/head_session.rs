//! Keeps a head's consults and campaigns on the session the head lives in.
//!
//! `consult.caller_session` is read as "the session its owner lives in": the
//! owner's actions on a campaign are allowed by comparing it with the calling
//! session. When a head gets a new session, the transaction that gives it one
//! calls this module, or the head can no longer act on what it started.

use rusqlite::{params, Connection};
use serde_json::Value;

/// `work_owner`, not the session alone, decides which rows move: a worker of
/// the head owns consults through the head too, but names its own session, and
/// another agent's consult may name the old session. Starting at the session
/// index keeps the cost to the consults of that one session. Closed consults
/// move as well: correcting the record of a finished campaign's work checks the
/// same column.
const FOLLOW_SQL: &str = "UPDATE consult SET caller_session=?3,
        caller_harness=CASE WHEN COALESCE(caller_harness,'')='' THEN caller_harness ELSE ?4 END
     WHERE consult_id IN (
        SELECT c.consult_id FROM consult c INDEXED BY board_version_consult_owner_idx
        CROSS JOIN work_owner o ON o.kind='consult' AND o.id=c.consult_id AND o.agent_id=?1
        WHERE c.caller_session=?2)";

/// Point every consult `agent` owns under `from` at `session` on `harness`,
/// and address the open questions and running workers of `from` to `session`.
/// Call it in the transaction that replaces the agent's session. A consult
/// that records no harness keeps recording none.
pub(crate) fn follow_head_session(
    conn: &Connection,
    agent: &str,
    from: &str,
    harness: &str,
    session: &str,
) -> rusqlite::Result<usize> {
    if from.is_empty() || session.is_empty() || from == session {
        return Ok(0);
    }
    crate::agent_registry::rehome_open_routes(conn, from, session)?;
    conn.prepare_cached(FOLLOW_SQL)?
        .execute(params![agent, from, session, harness])
}

/// The session names in a residence address. A consult may name either one;
/// the first is the one the agent's host calls from.
fn session_names(address: &Value) -> Vec<&str> {
    ["session", "lineage"]
        .into_iter()
        .filter_map(|key| address[key].as_str())
        .filter(|name| !name.is_empty())
        .collect()
}

/// [`follow_head_session`] for a change of residence, from the two address
/// JSON texts. Consults under any old name move to the name the host calls
/// from now, because only that one is compared with the calling session.
pub(crate) fn follow_head_residence(
    conn: &Connection,
    agent: &str,
    old_address: &str,
    harness: &str,
    new_address: &str,
) -> rusqlite::Result<usize> {
    let [old_address, new_address] = [old_address, new_address]
        .map(|address| serde_json::from_str(address).unwrap_or(Value::Null));
    let Some(session) = session_names(&new_address).first().copied() else {
        return Ok(0);
    };
    let mut moved = 0;
    for old in session_names(&old_address) {
        moved += follow_head_session(conn, agent, old, harness, session)?;
    }
    Ok(moved)
}

/// The address `agent` lived at when it last left this computer. Its consults
/// stayed here under that session. A departure this computer never recorded
/// left the head's runner binding behind, which names the session instead.
pub(crate) fn departed_address(conn: &Connection, agent: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT COALESCE(
            (SELECT json_extract(c.header_json,'$.residence_address')
             FROM agent_move_tombstone t JOIN agent_move_cut c USING(cut_id) WHERE t.agent_id=?1),
            (SELECT json_object('session',native_session) FROM runner_head_binding WHERE agent_id=?1))",
        [agent],
        |row| row.get(0),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_registry::{AgentResidence, NewResidenceFlip, PiHeadClaim, ResidenceHarness};
    use crate::{AlfonsoCoreStore, ScratchDir};
    use prefrontal_core::consult::store::ConsultStore as _;
    use serde_json::json;

    const AGENT: &str = "moving-head";

    /// A head in `ses_old` with one consult, and another agent's consult that
    /// names the same session.
    fn fixture(harness: &str) -> (ScratchDir, AlfonsoCoreStore, AgentResidence) {
        let dir = ScratchDir::new("head-session");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "head-session",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head(AGENT, harness, "ses_old")
            .unwrap();
        store
            .with_board_write_for_test(|c| {
                for id in ["ct_own", "ct_lent"] {
                    c.execute(
                        "INSERT INTO consult(consult_id,caller_kind,caller_session,caller_directory,
                            prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,
                            caller_project_id,caller_project_id_provisional)
                         VALUES(?1,'primary','ses_old','/fixture','{}','{}','fanout',1,1,'/fixture','p',0)",
                        [id],
                    )?;
                }
                for (id, state) in [("bg_running", "running"), ("bg_ended", "completed")] {
                    c.execute(
                        "INSERT INTO manager_task(background_task_id,parent_session_id,description,substrate,
                            task_state,status_snapshot,time_created,time_updated)
                         VALUES(?1,'ses_old','fixture','broca',?2,?2,1,1)",
                        [id, state],
                    )?;
                }
                for (id, answered) in [("ask_open", None), ("ask_answered", Some(2))] {
                    c.execute(
                        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,parent_session_id,
                            question,answer_kind,blocking,asked_at,answered_at)
                         VALUES(?1,'parent_session','bg_running','ses_old','fixture','free_form',0,1,?2)",
                        params![id, answered],
                    )?;
                }
                c.execute(
                    "UPDATE work_owner SET agent_id='someone-else' WHERE kind='consult' AND id='ct_lent'",
                    [],
                )
            })
            .unwrap();
        let residence = store
            .get_agent_row(AGENT)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        (dir, store, residence)
    }

    fn assert_followed(store: &AlfonsoCoreStore, session: &str) {
        let caller = |id| store.get_consult(id).unwrap().unwrap().caller_session;
        assert_eq!(caller("ct_own").as_deref(), Some(session));
        assert_eq!(caller("ct_lent").as_deref(), Some("ses_old"));
        let parent = |table: &str, key: &str, id: &str| -> String {
            store
                .with_read(|c| {
                    c.query_row(
                        &format!("SELECT parent_session_id FROM {table} WHERE {key}=?1"),
                        [id],
                        |row| row.get(0),
                    )
                })
                .unwrap()
        };
        let task = |id| parent("manager_task", "background_task_id", id);
        let ask = |id| parent("ask_requests", "request_id", id);
        assert_eq!([task("bg_running"), ask("ask_open")], [session, session]);
        assert_eq!(
            [task("bg_ended"), ask("ask_answered")],
            ["ses_old", "ses_old"]
        );
        use crate::ask::AskAnswerAuthority;
        let answers = |id| {
            store
                .ask_answer_authority(id, Some(session), false)
                .unwrap()
        };
        assert_eq!(answers("ask_open"), AskAnswerAuthority::Authorized);
    }

    fn next(old: &AgentResidence, harness: ResidenceHarness, address: Value) -> AgentResidence {
        AgentResidence {
            harness,
            address_json: address.to_string(),
            epoch: old.epoch + 1,
            ..old.clone()
        }
    }

    #[test]
    fn a_new_runner_session_keeps_the_heads_consults() {
        let (_dir, store, old) = fixture("broca");
        let started = next(&old, old.harness, json!({"session":"ses_started"}));
        store
            .set_runner_head_residence(AGENT, Some(&old), &started, 10)
            .unwrap();
        assert_followed(&store, "ses_started");

        // A fresh session of a held head.
        store
            .with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                crate::inbox::establish_agent_move_hold(&tx, AGENT, 11)?;
                tx.commit_at(11)
            })
            .unwrap();
        let fresh = next(&started, old.harness, json!({"session":"ses_fresh"}));
        store
            .set_held_runner_head_residence(AGENT, &started, &fresh, 12)
            .unwrap();
        assert_followed(&store, "ses_fresh");
    }

    #[test]
    fn a_forced_residence_move_keeps_the_heads_consults() {
        let (_dir, store, old) = fixture("opencode");
        store
            .begin_residence_flip(&NewResidenceFlip {
                agent_id: AGENT.into(),
                flip_id: "flip".into(),
                canonical_input_hash: "a".repeat(64),
                expected_residence_epoch: old.epoch,
                expected_machine_id: Some(old.machine_id.clone()),
                expected_harness: Some(old.harness),
                destination: next(
                    &old,
                    old.harness,
                    json!({"version":1,"server":"elsewhere","session":"ses_forced"}),
                ),
                mode: "forced".into(),
                started_at_ms: 20,
            })
            .unwrap();
        store
            .advance_residence_flip(AGENT, "flip", "prepared", "source_revoked", 21)
            .unwrap();
        assert_followed(&store, "ses_old");
        store.mint_flip_destination(AGENT, "flip", 22).unwrap();
        assert_followed(&store, "ses_forced");
    }

    #[test]
    fn a_pi_session_that_replaces_its_predecessor_takes_over_its_consults() {
        let (_dir, store, old) = fixture("pi");
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO agent_identity_cutover(singleton,state) SELECT 1,'active'
                     WHERE NOT EXISTS(SELECT 1 FROM agent_identity_cutover)",
                    [],
                )?;
                c.execute("UPDATE agent_identity_cutover SET state='active'", [])
            })
            .unwrap();
        let new = next(
            &old,
            ResidenceHarness::Pi,
            json!({"v":1,"route":"pi_plugin","session":"ses_next","registration_id":"next-registration",
                "project_root":"/fixture","connection_epoch":1,"generation":8}),
        );
        let claim = |previous| {
            store
                .claim_pi_plugin_residence(&format!("project-{AGENT}"), &new, previous, 30)
                .unwrap()
        };
        assert!(matches!(claim(None), PiHeadClaim::Conflict { .. }));
        assert_followed(&store, "ses_old");
        assert!(matches!(
            claim(Some("fixture-registration")),
            PiHeadClaim::Attached { .. }
        ));
        assert_followed(&store, "ses_next");
    }

    #[test]
    fn the_update_seeks_the_session_and_each_owner_row() {
        let c = crate::baseline::test_connection();
        let plan = c
            .prepare(&format!("EXPLAIN QUERY PLAN {FOLLOW_SQL}"))
            .unwrap()
            .query_map(params!["head", "old", "new", "claude-code"], |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            !plan.iter().any(|step| step.starts_with("SCAN")),
            "{plan:?}"
        );
        for expected in [
            "SEARCH c USING COVERING INDEX board_version_consult_owner_idx (caller_session=?)",
            "SEARCH o USING PRIMARY KEY (kind=? AND id=?)",
            "SEARCH consult USING COVERING INDEX sqlite_autoindex_consult_1 (consult_id=?)",
        ] {
            assert!(
                plan.iter().any(|step| step == expected),
                "{expected}: {plan:?}"
            );
        }
    }
}
