//! A chat that was never summarized. Nothing of it is closed, so its list of
//! sealed parts is empty and every message moves.

use cortexkit_role_compaction::view::{Edit, EditOp, View};
use prefrontal_core_store::runner_head::switch_harness::{
    app::{SwitchState, SwitchStep, SwitchStepState},
    SwitchHistory,
};
use serde_json::json;

use super::{
    checks::part,
    path::ID,
    world::{Rig, Stop, FIRST, HEAD},
};

/// Thirty messages, too many for the new model, and none was ever summarized.
fn young_chat() -> Rig {
    let rig = Rig::new();
    {
        let mut state = rig.world.state();
        state.young = true;
        state.size = 5_000;
        state.chats.get_mut(FIRST).unwrap().last = 30;
    }
    rig
}

impl Rig {
    /// Whether the chat can still be archived, moved to another computer and
    /// copied as if it had never switched.
    fn is_free(&self) -> bool {
        let store = &self.store;
        let depends = store.runner_head_chat_depends_on_parts(&self.binding());
        let behind = store
            .agent_move_leaves_messages_behind(HEAD, false)
            .unwrap();
        assert_eq!(depends.unwrap(), behind);
        !behind
    }
}

#[tokio::test(start_paused = true)]
async fn a_chat_without_a_summary_moves_whole_between_all_harnesses() {
    for route in [
        ["claude-code", "opencode2"],
        ["pi", "claude-code"],
        ["broca", "pi"],
        ["broca", "opencode2"],
    ] {
        let rig = young_chat();
        for target in route {
            rig.world.state().calls.clear();
            let row = rig.switch(target, target).await;
            assert_eq!(
                (row.state, row.history),
                (SwitchState::Done, SwitchHistory::Sealed),
                "{route:?}: {target}"
            );
            assert_eq!(
                row.app.unwrap().steps[&SwitchStep::WrapUp],
                SwitchStepState::Done
            );
            for call in ["wrap_up", "check", "move_run", "view", "leave"] {
                assert!(rig.made(call), "{route:?}: {target}: {call}");
            }
            assert!(!rig.made("copy_freeze"));
            let session = row.destination.unwrap().native_session;
            rig.assert_running_only(&session);
            let chat = rig.world.state().chats[&session].clone();
            chat.assert_whole(30);
            assert_eq!(chat.parts, []);
            assert_eq!(
                rig.store.runner_head_sealed_parts(HEAD).unwrap(),
                Some(vec![])
            );
            assert!(rig.is_free(), "{route:?}: {target}");
        }

        // The first switch after a summary leaves a part behind.
        {
            let mut state = rig.world.state();
            state.young = false;
            let session = rig.binding().native_session;
            state.chats.get_mut(&session).unwrap().last = 40;
        }
        let writer = rig.binding().runner_module;
        rig.switch("summarized", "antigravity").await;
        let saved = rig.store.runner_head_sealed_parts(HEAD).unwrap();
        assert_eq!(saved, Some(vec![part(&writer, 1, 37)]), "{route:?}");
        assert!(!rig.is_free(), "{route:?}");
    }
}

/// Results can be dropped from the model's view long before anything is
/// summarized. The new chat's first view keeps them dropped.
#[tokio::test(start_paused = true)]
async fn a_view_without_a_cut_reaches_the_new_chat() {
    let rig = young_chat();
    let drop = |mid: &str| {
        let op = EditOp::Drop {
            mid: mid.into(),
            part: Some("result".into()),
        };
        Edit::new(1, op)
    };
    let view = json!(View::seal(1, vec![drop("m4"), drop("m9")]));
    rig.world.state().view = view.clone();
    let row = rig.switch(ID, "claude-code").await;
    assert_eq!(row.state, SwitchState::Done);
    let session = row.destination.unwrap().native_session;
    assert_eq!(rig.world.state().chats[&session].view, Some(view));
}

#[tokio::test(start_paused = true)]
async fn a_restart_at_any_call_of_a_chat_without_a_summary_ends_in_the_same_state() {
    for target in ["claude-code", "pi", "broca"] {
        let rig = young_chat();
        rig.switch(ID, target).await;
        assert_eq!(rig.row(ID).state, SwitchState::Done);
        let expected = rig.outcome();
        let calls = rig.world.state().calls.clone();
        for (at, call) in calls.iter().enumerate() {
            for stop in [Stop::BeforeTheOwnerActed, Stop::BeforeTheReplyArrived] {
                let rig = young_chat();
                rig.world.state().stop = Some((at + 1, stop));
                rig.switch(ID, target).await;
                assert!(rig.world.state().stop.is_none());
                let outcome = rig.outcome();
                assert!(
                    outcome == expected,
                    "{target}: {stop:?} at call {} ({call}) ended in\n{outcome}\ninstead of\n{expected}",
                    at + 1
                );
                assert!(rig.is_free());
            }
        }
    }
}
