//! A hired Fonso (role `hiree`) and a C-level one (role `workspace_head`, which
//! belongs to a workspace and has no project) switch like the head of a project.

use super::*;

const BACK: &str = "ses_switch_back";

/// Turn the fixture's head into an agent of another role.
fn rig_as(role: &str) -> Rig {
    let rig = Rig::new("opencode2");
    let (project, workspace, supervisor) = match role {
        "hiree" => (Some("project-head"), None, Some("supervisor")),
        "workspace_head" => (None, Some("workspace"), None),
        _ => (None, None, None),
    };
    rig.conn()
        .execute(
            "UPDATE agent_identity_replica_agent SET role=?1,project_id=?2,workspace_id=?3,supervisor_agent_id=?4
             WHERE agent_id=?5",
            params![role, project, workspace, supervisor, AGENT],
        )
        .unwrap();
    rig
}

fn place(rig: &Rig) -> (String, Option<String>, Option<String>, Option<String>) {
    rig.conn()
        .query_row(
            "SELECT role,project_id,workspace_id,supervisor_agent_id FROM agent_identity_replica_agent WHERE agent_id=?1",
            [AGENT],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap()
}

#[tokio::test]
async fn hired_and_c_level_fonsos_switch_to_claude_code_and_back() {
    for role in ["hiree", "workspace_head"] {
        let rig = rig_as(role);
        let before = place(&rig);

        app_past_postpoint(&rig, "there", "claude-code", NEW, &switch_model());
        let waiting = rig.item();
        let there = Fake::new(&rig);
        commit(&rig.store, &there, "there", NEW).await.unwrap();
        there.assert_calls(COMMIT_CALLS);
        let binding = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
        assert_eq!(
            (&*binding.harness, &*binding.native_session),
            ("claude-code", NEW),
            "{role}"
        );

        app_past_postpoint(&rig, "back", "opencode2", BACK, &switch_model());
        let back = Fake {
            new_session: BACK,
            source_epoch: 4,
            ..Fake::new(&rig)
        };
        commit(&rig.store, &back, "back", BACK).await.unwrap();
        let binding = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
        assert_eq!(
            (&*binding.harness, &*binding.native_session),
            ("opencode2", BACK),
            "{role}"
        );
        assert!(!rig.held());
        // The message that waited through both switches goes to the last chat.
        rig.send_item(&waiting, 5, BACK);
        assert_eq!(place(&rig), before, "{role}");
    }
}

#[test]
fn an_agent_without_its_own_chat_is_refused_at_the_start() {
    let rig = rig_as("assistant");
    for agent in [AGENT, "bg_0123456789abcdef"] {
        let source = rig.store.runner_head_binding(agent).unwrap();
        assert_eq!(
            rig.store
                .start_app_runner_head_switch(
                    "app-switch",
                    agent,
                    source.as_ref(),
                    "claude-code",
                    &switch_model(),
                    now()
                )
                .unwrap(),
            StartSwitch::NoSource
        );
    }
    assert!(!rig.held());
}

#[tokio::test]
async fn a_commit_that_cannot_change_the_residence_says_why() {
    let rig = rig_as("hiree");
    app_past_postpoint(&rig, "app-switch", "claude-code", NEW, &switch_model());
    let runner = Fake {
        lose_hold_after_adopt: true,
        ..Fake::new(&rig)
    };
    let refused = commit(&rig.store, &runner, "app-switch", NEW)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "runner_head_switch_residence_refused");
    assert_eq!(refused.detail, Some(json!({"reason": "move_hold_missing"})));
    assert!(
        refused.message.contains("isn't held"),
        "{}",
        refused.message
    );
}
