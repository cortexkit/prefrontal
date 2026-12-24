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

        let there = Fake::new(&rig);
        let id = there.prepare("claude-code").await;
        let waiting = rig.item();
        there.commit(&id).await.unwrap();
        there.assert_calls(COMMIT_CALLS);
        let binding = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
        assert_eq!(
            (&*binding.harness, &*binding.native_session),
            ("claude-code", NEW),
            "{role}"
        );

        let back = Fake {
            new_session: BACK,
            source_epoch: 4,
            ..Fake::new(&rig)
        };
        let id = back.prepare("opencode2").await;
        back.commit(&id).await.unwrap();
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

#[tokio::test]
async fn an_agent_without_its_own_chat_is_refused_at_the_start() {
    let rig = rig_as("assistant");
    let runner = Fake::new(&rig);
    let mut worker = prepare_params("claude-code", "anthropic");
    worker["agent_id"] = json!("bg_0123456789abcdef");
    for request in [prepare_params("claude-code", "anthropic"), worker] {
        let refused = runner.call(request).await.unwrap_err();
        assert_eq!(refused.code, "runner_head_switch_no_source");
    }
    assert!(!rig.held());
    runner.assert_calls(&[]);
}

#[tokio::test]
async fn a_commit_that_cannot_change_the_residence_says_why() {
    let rig = rig_as("hiree");
    let runner = Fake {
        lose_hold_after_adopt: true,
        ..Fake::new(&rig)
    };
    let id = runner.prepare("claude-code").await;
    let refused = runner.commit(&id).await.unwrap_err();
    assert_eq!(refused.code, "runner_head_switch_residence_refused");
    assert_eq!(refused.detail, Some(json!({"reason": "move_hold_missing"})));
    assert!(
        refused.message.contains("isn't held"),
        "{}",
        refused.message
    );
}
