//! An agent is retired after it was archived here or had moved away. Its runner
//! still has the session hidden, and only the retirement may have it deleted.

use super::*;
use crate::agent_identity_replica::{IdentityAgent, IdentityEntry, IdentityPage, IdentitySnapshot};

const INCARNATION: &str = "0123456789abcdef";

fn identity(id: &str, name: &str, project: &str) -> IdentityAgent {
    serde_json::from_value(json!({
        "agent_id": id, "name": name, "tag": id, "role": "head", "project_id": project,
        "workspace_id": null, "labels": [], "avatar": null, "github_identity": null,
        "status": "live", "merged_into": null, "supervisor_agent_id": null, "request_key": null,
        "name_version": 1, "name_normalization_version": 1, "created_at_ms": 1,
        "updated_at_ms": 1, "terminal_at_ms": null, "agent_generation": 1,
    }))
    .unwrap()
}

impl Computer {
    /// Apply the first list of agent identities, with `HEAD` and `other` live.
    fn learn_identities(&self) -> i64 {
        let epoch = self.store.begin_agent_identity_sync("test").unwrap();
        let snapshot = IdentitySnapshot {
            incarnation: INCARNATION.into(),
            generation: 1,
            agents: vec![
                identity(HEAD, "Head", "project"),
                identity("other", "Other", "project-other"),
            ],
            claims: vec![],
        };
        self.store
            .replace_agent_identity_snapshot(&snapshot, epoch, 50)
            .unwrap();
        self.store.activate_agent_identity_replica(51).unwrap();
        epoch
    }

    /// Apply the change to that list which says that `HEAD` was retired.
    fn retire(&self, epoch: i64, now: i64) {
        let mut row = identity(HEAD, "Head", "project");
        row.status = "retired".into();
        row.terminal_at_ms = Some(now);
        row.agent_generation = 2;
        let page = IdentityPage {
            incarnation: INCARNATION.into(),
            generation: 2,
            cursor: 2,
            entries: vec![IdentityEntry {
                seq: 2,
                op: "agent.dispose".into(),
                agent_id: HEAD.into(),
                agent_generation: 2,
                row,
                claims: vec![],
                old_display_name: None,
                new_display_name: None,
                status: None,
                merged_into: None,
            }],
        };
        self.store
            .apply_agent_identity_page(&page, epoch, now)
            .unwrap();
    }

    fn due_sessions(&self, now: i64) -> Vec<(String, String)> {
        self.store
            .due_runner_session_releases(now, 10)
            .unwrap()
            .into_iter()
            .map(|row| (row.session_id, row.reason))
            .collect()
    }
}

fn row(session: &str, reason: &str) -> (String, String) {
    (session.into(), reason.into())
}

fn retired_fonso_releases_its_hidden_copy(end: End) {
    let a = first_computer();
    let epoch = a.learn_identities();
    a.export(FIRST_CUT);
    a.release(FIRST_CUT, end, 110);
    assert!(
        a.queued_sessions().is_empty(),
        "the hidden copy is the second copy of a chat that still exists"
    );

    a.retire(epoch, 120);
    let releases = a.store.list_runner_session_releases().unwrap();
    let [release] = releases.as_slice() else {
        panic!("expected one release, got {releases:?}");
    };
    assert_eq!(
        (
            release.session_id.as_str(),
            release.reason.as_str(),
            release.project_root.as_str(),
            release.placement.module.as_str(),
            release.placement.harness.as_str(),
            release.requested_at_ms,
        ),
        (
            "ses_a",
            reason::HIDDEN_COPY,
            "/a",
            "thalamus-harness",
            "opencode2",
            120
        )
    );
    assert_eq!(a.due_sessions(120), [row("ses_a", reason::HIDDEN_COPY)]);
}

#[test]
fn an_archived_fonso_releases_its_hidden_copy_only_when_it_is_retired() {
    retired_fonso_releases_its_hidden_copy(End::Archived);
}

/// The other computer retires it. This one only reads that in the list of agents.
#[test]
fn a_fonso_that_moved_away_releases_its_hidden_copy_only_when_it_is_retired() {
    retired_fonso_releases_its_hidden_copy(End::Moved);
}

#[test]
fn a_hidden_copy_goes_before_the_sealed_parts_that_it_names() {
    for end in [End::Archived, End::Moved] {
        let a = switched_once();
        let epoch = a.learn_identities();
        a.export(FIRST_CUT);
        a.release(FIRST_CUT, end, 110);
        a.retire(epoch, 120);
        assert_eq!(
            a.store
                .runner_session_release("/a", "ses_b")
                .unwrap()
                .unwrap()
                .history_agent_id
                .as_deref(),
            Some(HEAD)
        );
        let sessions = a.due_sessions(120);
        assert!(sessions.contains(&row("ses_a", reason::LEFT_SESSION)));
        assert!(sessions.contains(&row("ses_b", reason::HIDDEN_COPY)));
        if matches!(end, End::Archived) {
            // Both became due at the retirement. After a move the left session
            // has been due since the move.
            assert_eq!(sessions[0], row("ses_b", reason::HIDDEN_COPY));
        }

        assert!(a.due(120).1.is_empty(), "the hidden copy names the part");
        assert!(a
            .store
            .defer_runner_session_release("/a", "ses_b", "session_held_elsewhere", 1_000)
            .unwrap());
        assert!(a.due(1_000).1.is_empty(), "the hidden copy is still there");
        assert!(a
            .store
            .finish_runner_session_release("/a", "ses_b", "deleted", 1_001)
            .unwrap());
        assert_eq!(a.due(1_001).1, ["old"]);
    }
}

#[test]
fn a_hidden_copy_that_another_live_fonso_uses_stays() {
    let a = first_computer();
    let epoch = a.learn_identities();
    a.export(FIRST_CUT);
    a.release(FIRST_CUT, End::Archived, 110);
    a.sql(
        "INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,updated_at_ms)
         VALUES('other','a','opencode2','{\"project_root\":\"/a\",\"session\":\"ses_a\"}',1,'live',1);",
    );
    a.retire(epoch, 120);
    assert!(a.queued_sessions().is_empty());
}
