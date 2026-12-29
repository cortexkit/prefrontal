//! What retiring an agent records for a chat that switched harness with its
//! older messages left in place.

use super::*;
use crate::runner_history_release::HistoryPart;
use crate::runner_session_release::{reason, SEALED_PART_IN_USE};

const A: &str = "agent_00000001";
const B: &str = "agent_00000002";

struct Chats {
    _dir: ScratchDir,
    store: AlfonsoCoreStore,
    epoch: i64,
}

fn chats() -> Chats {
    let (dir, store) = store();
    let epoch = activate(
        &store,
        &snapshot(vec![agent(A, "First"), agent(B, "Second")], vec![]),
    );
    Chats {
        _dir: dir,
        store,
        epoch,
    }
}

impl Chats {
    fn lives_in(&self, agent: &str, session: &str) {
        let mut home = residence(session);
        home.harness = ResidenceHarness::ClaudeCode;
        home.address_json = json!({"session": session, "project_root": "/project"}).to_string();
        self.store
            .bind_agent_first_residence(agent, &home, None, 40)
            .unwrap();
    }

    /// A switch of `agent` out of `from`, as (harness, session), in the state
    /// `phase` with the parts `parts`. An open one is past the point where the
    /// new chat may have started. Without parts it is a copy.
    fn switched(&self, agent: &str, epoch: i64, from: (&str, &str), phase: &str, parts: &[&str]) {
        let sealed = (!parts.is_empty()).then_some(parts);
        self.switched_with(agent, epoch, from, phase, sealed);
    }

    /// `parts` is `None` for a copy, and empty for a switch that left the old
    /// session in place while nothing of the chat was closed.
    fn switched_with(
        &self,
        agent: &str,
        epoch: i64,
        from: (&str, &str),
        phase: &str,
        parts: Option<&[&str]>,
    ) {
        let source = json!({
            "agent_id": agent, "harness": from.0, "native_session": from.1,
            "runner_module": if from.0 == "broca" { "broca" } else { "thalamus-harness" },
            "project_root": "/project", "model": null, "plan": null, "plan_identity": "",
            "host_started_at_ms": null, "adopted_at_ms": 1,
        });
        let end = json!({"ordinal": 5, "mid": "m5", "tag_checkpoint": 5});
        let sealed = json!({
            "fits": true,
            "through": {"mid": "m9", "source_entry": 9},
            "parts": parts.unwrap_or_default().iter().map(|part| json!({
                "store": "thalamus-harness", "locator": part, "incarnation": "one",
                "position": format!("in switch {epoch}"), "first": 1, "tag_before": 0, "through": end,
            })).collect::<Vec<_>>(),
        });
        let state = match phase {
            "committed" => "done",
            "open" => "stuck",
            _ => "aborted",
        };
        self.store
            .with_board_write_for_test(|c| {
                c.execute(
                    "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,
                        source_epoch,target_harness,target_model_json,phase,state,history,sealed_json,
                        point_of_no_return_at_ms)
                     VALUES(?1||?3,?1,?2,?3,'claude-code','{}',?4,?5,?6,?7,CASE WHEN ?4='open' THEN 5 END)",
                    params![
                        agent,
                        source.to_string(),
                        epoch,
                        phase,
                        state,
                        if parts.is_some() { "sealed" } else { "copy" },
                        parts.map(|_| sealed.to_string()),
                    ],
                )
            })
            .unwrap();
    }

    fn end(&self, id: &str, seq: i64, survivor: Option<&str>) -> Result<(), CoreStoreError> {
        let mut row = agent(id, if id == A { "First" } else { "Second" });
        row.status = if survivor.is_some() {
            "merged"
        } else {
            "retired"
        }
        .into();
        row.merged_into = survivor.map(str::to_owned);
        row.terminal_at_ms = Some(80);
        let op = match survivor {
            Some(_) => "agent.merge",
            None => "agent.dispose",
        };
        let mut ended = entry(seq, op, row, vec![]);
        ended.merged_into = survivor.map(str::to_owned);
        self.store
            .apply_agent_identity_page(
                &IdentityPage {
                    incarnation: "0123456789abcdef".into(),
                    generation: seq,
                    cursor: seq,
                    entries: vec![ended],
                },
                self.epoch,
                seq,
            )
            .map(|_| ())
    }

    fn sessions(&self) -> Vec<(String, String, bool)> {
        self.store
            .list_runner_session_releases()
            .unwrap()
            .into_iter()
            .map(|row| (row.session_id, row.reason, row.history_agent_id.is_some()))
            .collect()
    }

    fn parts(&self) -> Vec<String> {
        self.store
            .list_history_part_releases()
            .unwrap()
            .into_iter()
            .map(|row| row.part.locator)
            .collect()
    }

    fn due_parts(&self, now: i64) -> Vec<String> {
        self.store
            .due_history_part_releases(now, 10)
            .unwrap()
            .into_iter()
            .map(|row| row.part.locator)
            .collect()
    }
}

fn part(locator: &str) -> HistoryPart {
    HistoryPart {
        store: "thalamus-harness".into(),
        locator: locator.into(),
        incarnation: "one".into(),
    }
}

#[test]
fn retiring_records_every_session_and_part_in_the_commit_that_ends_the_agent() {
    let chats = chats();
    chats.lives_in(A, "ses_c");
    // Nothing was sealed while the chat ran in ses_b, so the list didn't grow.
    chats.switched(A, 1, ("opencode2", "ses_a"), "committed", &["old", "grown"]);
    chats.switched(A, 2, ("broca", "ses_b"), "committed", &["old", "grown"]);
    // A switch that stopped before the new chat started moved nothing.
    chats.switched(
        A,
        3,
        ("claude-code", "ses_c"),
        "aborted",
        &["old", "grown", "second-copy"],
    );
    chats.lives_in(B, "ses_other");
    chats.switched(
        B,
        1,
        ("opencode2", "ses_other_old"),
        "committed",
        &["other"],
    );

    chats
        .store
        .with_conn(|c| c.execute_batch("CREATE TRIGGER fault BEFORE INSERT ON runner_history_part_release BEGIN SELECT RAISE(ABORT,'fault'); END;"))
        .unwrap();
    assert!(chats.end(A, 61, None).is_err());
    assert!(chats.sessions().is_empty());
    assert!(chats
        .store
        .agent_identity_terminal_receipt(A)
        .unwrap()
        .is_none());
    chats
        .store
        .with_conn(|c| c.execute_batch("DROP TRIGGER fault"))
        .unwrap();

    chats.end(A, 61, None).unwrap();
    assert_eq!(
        chats.sessions(),
        [
            ("ses_a".into(), reason::LEFT_SESSION.into(), true),
            ("ses_b".into(), reason::LEFT_SESSION.into(), true),
            ("ses_c".into(), reason::AGENT_TERMINAL.into(), true),
        ]
    );
    assert_eq!(chats.parts(), ["grown", "old"]);
    // The current session is asked for first, whatever the names are.
    let due: Vec<_> = chats
        .store
        .due_runner_session_releases(61, 10)
        .unwrap()
        .into_iter()
        .map(|row| row.session_id)
        .collect();
    assert_eq!(due, ["ses_c", "ses_a", "ses_b"]);
}

#[test]
fn a_chat_that_was_only_copied_records_what_it_always_did() {
    let chats = chats();
    chats.lives_in(A, "ses_b");
    chats.switched(A, 1, ("opencode2", "ses_a"), "committed", &[]);
    chats.end(A, 61, None).unwrap();
    assert_eq!(
        chats.sessions(),
        [("ses_b".into(), reason::AGENT_TERMINAL.into(), false)]
    );
    assert!(chats.parts().is_empty());
}

/// Nothing of the chat was closed when it switched, so no part names the
/// sessions it left. Each of them still holds the chat's messages.
#[test]
fn a_chat_that_moved_without_parts_releases_every_session_it_left() {
    let chats = chats();
    chats.lives_in(A, "ses_c");
    chats.switched_with(A, 1, ("opencode2", "ses_a"), "committed", Some(&[]));
    chats.switched_with(A, 2, ("broca", "ses_b"), "committed", Some(&[]));
    chats.end(A, 61, None).unwrap();
    assert_eq!(
        chats.sessions(),
        [
            ("ses_a".into(), reason::LEFT_SESSION.into(), true),
            ("ses_b".into(), reason::LEFT_SESSION.into(), true),
            ("ses_c".into(), reason::AGENT_TERMINAL.into(), true),
        ]
    );
    assert!(chats.parts().is_empty());
}

#[test]
fn a_part_waits_for_the_current_session_and_a_left_session_for_the_part() {
    let chats = chats();
    let store = &chats.store;
    chats.lives_in(A, "ses_b");
    chats.switched(A, 1, ("opencode2", "ses_a"), "committed", &["old"]);
    chats.end(A, 61, None).unwrap();
    let in_use = |session: &str, next| {
        assert!(store
            .defer_runner_session_release("/project", session, SEALED_PART_IN_USE, next)
            .unwrap());
    };

    // The session it left being unfinished doesn't matter, the current one does.
    in_use("ses_a", 1_000_000);
    assert!(chats.due_parts(100).is_empty());
    assert!(store
        .defer_runner_session_release("/project", "ses_b", "offline", 200)
        .unwrap());
    assert!(chats.due_parts(100).is_empty());
    // A runner that already counts the current session as left refuses it for
    // the part. Waiting for each other would keep both for good.
    in_use("ses_b", 300);
    assert_eq!(chats.due_parts(100), ["old"]);
    assert!(store
        .finish_runner_session_release("/project", "ses_b", "deleted", 100)
        .unwrap());
    assert_eq!(chats.due_parts(100), ["old"]);

    let key = store.list_history_part_releases().unwrap()[0]
        .request_key
        .clone();
    assert!(store
        .defer_history_part_release(&part("old"), "offline", 7_200_000)
        .unwrap());
    assert!(chats.due_parts(7_199_999).is_empty());
    let retried = &store.due_history_part_releases(7_200_000, 10).unwrap()[0];
    assert_eq!((&retried.request_key, retried.attempts), (&key, 1));
    let a_century_later = 100 * 365 * 24 * 60 * 60 * 1_000;
    assert_eq!(chats.due_parts(a_century_later), ["old"]);

    assert!(store
        .due_runner_session_releases(999_999, 10)
        .unwrap()
        .is_empty());
    assert!(store
        .finish_history_part_release(&part("old"), "released", 500)
        .unwrap());
    assert_eq!(
        store.due_runner_session_releases(500, 10).unwrap()[0].session_id,
        "ses_a",
        "the end of the part makes the session due at once"
    );
    assert!(!store
        .finish_history_part_release(&part("old"), "absent", 501)
        .unwrap());
    assert!(chats.due_parts(a_century_later).is_empty());
}

#[test]
fn a_part_that_another_chat_names_stays_until_that_chat_ends_too() {
    let chats = chats();
    chats.lives_in(A, "ses_a2");
    chats.lives_in(B, "ses_b2");
    chats.switched(
        A,
        1,
        ("opencode2", "ses_a1"),
        "committed",
        &["own", "shared"],
    );
    chats.switched(B, 1, ("opencode2", "ses_b1"), "committed", &["shared"]);
    chats.end(A, 61, None).unwrap();
    assert_eq!(chats.parts(), ["own"]);
    chats.end(B, 62, None).unwrap();
    let rows = chats.store.list_history_part_releases().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| (row.part.locator.as_str(), row.agent_id.as_str()))
            .collect::<Vec<_>>(),
        [("own", A), ("shared", B)]
    );
}

#[test]
fn a_survivor_that_keeps_the_session_keeps_the_chat_and_its_end_releases_everything() {
    let chats = chats();
    chats.lives_in(A, "ses_shared");
    chats.lives_in(B, "ses_shared");
    chats.switched(A, 1, ("opencode2", "ses_old"), "committed", &["old"]);
    chats.end(A, 61, Some(B)).unwrap();
    assert!(chats.sessions().is_empty() && chats.parts().is_empty());

    chats.end(B, 62, None).unwrap();
    assert_eq!(
        chats.sessions(),
        [
            ("ses_old".into(), reason::LEFT_SESSION.into(), true),
            ("ses_shared".into(), reason::AGENT_TERMINAL.into(), true),
        ]
    );
    assert_eq!(chats.parts(), ["old"]);
}

#[test]
fn a_switch_that_may_have_started_when_the_agent_ends_leaves_nothing_behind() {
    let chats = chats();
    let store = &chats.store;
    // Built after startup, and the search for ended switches insists on it.
    store.prepare_deferred_migration_indexes().unwrap();
    chats.lives_in(A, "ses_a");
    chats.switched(A, 1, ("opencode2", "ses_a"), "open", &["first"]);
    let destination = json!({
        "agent_id": A, "harness": "broca", "native_session": "ses_new", "runner_module": "broca",
        "project_root": "/project", "model": null, "plan": null, "plan_identity": "",
        "host_started_at_ms": 7, "adopted_at_ms": null,
    });
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE runner_head_harness_switch SET origin='app', step='start', step_states_json='{}',
                    destination_binding_json=?1, started_at_ms=1, stopped_code='timed_out',
                    stopped_message='stopped'",
                [destination.to_string()],
            )
        })
        .unwrap();
    chats.end(A, 61, None).unwrap();
    assert_eq!(chats.parts(), ["first"]);
    assert!(store
        .finish_runner_session_release("/project", "ses_a", "deleted", 62)
        .unwrap());
    assert!(chats.due_parts(62).is_empty(), "the switch is still open");

    assert!(store.end_retired_app_switches(A, 63).unwrap().is_empty());
    assert_eq!(
        chats.sessions(),
        [
            ("ses_a".into(), reason::AGENT_TERMINAL.into(), true),
            ("ses_new".into(), reason::AGENT_TERMINAL.into(), true),
        ]
    );
    assert!(
        chats.due_parts(64).is_empty(),
        "the new session names the part"
    );
    assert!(store
        .finish_runner_session_release("/project", "ses_new", "deleted", 64)
        .unwrap());
    assert_eq!(chats.due_parts(64), ["first"]);
}

/// Removing a project retires all its agents at once, and an agent whose start
/// failed has no binding. Both reach this computer as ended identities, here in
/// one snapshot, and neither agent has a binding.
#[test]
fn a_removed_project_releases_the_chats_of_all_its_agents() {
    let chats = chats();
    chats.lives_in(A, "ses_a2");
    chats.lives_in(B, "ses_b2");
    chats.switched(
        A,
        1,
        ("opencode2", "ses_a1"),
        "committed",
        &["own", "shared"],
    );
    chats.switched(B, 1, ("opencode2", "ses_b1"), "committed", &["shared"]);
    let ended = [(A, "First"), (B, "Second")].map(|(id, name)| {
        let mut row = agent(id, name);
        row.status = "retired".into();
        row.terminal_at_ms = Some(80);
        row
    });
    let mut snapshot = snapshot(ended.into(), vec![]);
    snapshot.generation = 62;
    let epoch = chats.store.begin_agent_identity_sync("test").unwrap();
    chats
        .store
        .replace_agent_identity_snapshot(&snapshot, epoch, 62)
        .unwrap();
    let sessions: Vec<_> = chats.sessions().into_iter().map(|row| row.0).collect();
    assert_eq!(sessions, ["ses_a1", "ses_a2", "ses_b1", "ses_b2"]);
    assert_eq!(chats.parts(), ["own", "shared"]);
}

/// The row of a part can be older than another chat's claim on it, so the last
/// look comes right before the runner is asked.
#[test]
fn a_part_that_another_chat_named_since_is_not_asked_for() {
    let chats = chats();
    chats.switched(A, 1, ("opencode2", "ses_a1"), "committed", &["old"]);
    chats.end(A, 61, None).unwrap();
    assert_eq!(chats.due_parts(61), ["old"]);
    chats.switched(B, 1, ("opencode2", "ses_b1"), "committed", &["old"]);
    assert!(chats.due_parts(61).is_empty());
}

#[test]
fn an_unasked_end_on_a_replaced_computer_keeps_the_chat_for_a_week() {
    use crate::agent_identity_replica::terminal_residence::UNCERTAIN_END_MS;
    use crate::replaced_computer::{Replacement, ReplacementState};

    let now = 1_000;
    let due = |chats: &Chats, at: i64| {
        let sessions = chats.store.due_runner_session_releases(at, 10).unwrap();
        (sessions.len(), chats.due_parts(at).len())
    };
    for (replaced, asked_here) in [(false, false), (true, true), (true, false)] {
        let chats = chats();
        chats.lives_in(A, "now");
        chats.switched(A, 1, ("broca", "before"), "committed", &["part"]);
        if replaced {
            chats
                .store
                .observe_computer_replacement(
                    Replacement {
                        id: "swap".into(),
                        by: Some("Birch".into()),
                        at_ms: 50,
                        state: ReplacementState::Kept,
                    },
                    60,
                )
                .unwrap();
        }
        if asked_here {
            chats
                .store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "INSERT INTO agent_identity_relay(request_key,key_origin,op,frozen_body_json,
                            admitted_at_ms,created_at_ms,updated_at_ms)
                         VALUES('retire-a','caller','agent.dispose',?1,70,70,70)",
                        [json!({"agent_id": A}).to_string()],
                    )
                })
                .unwrap();
        }
        chats.end(A, now, None).unwrap();
        let recorded = chats.sessions().len();
        assert_eq!(recorded, 2);
        let held = replaced && !asked_here;
        assert_eq!(due(&chats, now).0, if held { 0 } else { recorded });
        if held {
            assert_eq!(due(&chats, now + UNCERTAIN_END_MS - 1), (0, 0));
        }
        assert_eq!(due(&chats, now + UNCERTAIN_END_MS).0, recorded);
    }
}
