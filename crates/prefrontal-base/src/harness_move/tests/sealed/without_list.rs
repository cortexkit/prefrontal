//! A chat whose old session has no compaction provider is imported without a move
//! list. It has no memory to move, and its new session must have none to begin.

use prefrontal_core_store::runner_head::switch_harness::{
    app::{SwitchCall, SwitchState, SwitchStep, SwitchStepState, SwitchStopCode},
    StartSwitch,
};
use serde_json::json;

use super::{
    path::ID,
    world::{model, Rig, Stop, FIRST, HEAD},
};
use crate::harness_move::ports::{MoveList, SealedImport};

const STOPPED: &str = "The move stopped: the new harness didn't get this chat's memory along. Nothing moved, and the Fonso stays where it is. Try again; if it stops here again, the old harness needs an update.";
const MEMORY_JOINED: &str = "The move isn't finished: Magic Context was turned on while this Fonso moved, and it doesn't know the chat. The Fonso gets no messages until the move is done. Turn Magic Context off and try again; you can turn it on afterwards.";

/// Every call that only a chat with memory needs.
const MEMORY_CALLS: [&str; 4] = ["wrap_up", "check", "move_run", "view"];

fn without_list(harness: &str) -> Rig {
    let rig = Rig::on(harness);
    rig.world.state().lists = false;
    rig.world.state().plans_compaction = false;
    rig
}

fn assert_no_memory_call(rig: &Rig) {
    for call in MEMORY_CALLS {
        assert!(!rig.made(call), "{call}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_chat_without_a_memory_module_moves_on_every_pair() {
    let harnesses = ["opencode2", "claude-code", "antigravity", "pi", "broca"];
    for from in harnesses {
        for to in harnesses.into_iter().filter(|to| *to != from) {
            // The rig's chats begin on Third-Party Harnesses, so one on Model
            // Runner has moved there before.
            let rig = without_list(if from == "broca" { "opencode2" } else { from });
            if from == "broca" {
                rig.switch("earlier", from).await;
            }
            let source = rig.binding();
            let row = rig.switch(ID, to).await;
            assert_eq!(row.state, SwitchState::Done, "{from} -> {to}");
            assert_eq!(row.source.native_session, source.native_session);
            let session = row.destination.unwrap().native_session;
            rig.assert_running_only(&session);
            rig.world.state().chats[&session].assert_whole(10);
            assert_no_memory_call(&rig);

            let steps = row.app.unwrap().steps;
            assert_eq!(
                steps.into_iter().collect::<Vec<_>>(),
                [
                    SwitchStep::Seal,
                    SwitchStep::Hold,
                    SwitchStep::Export,
                    SwitchStep::Import,
                    SwitchStep::Check,
                    SwitchStep::CodeHistory,
                    SwitchStep::Start,
                    SwitchStep::Leave,
                ]
                .map(|step| (step, SwitchStepState::Done)),
                "{from} -> {to}"
            );
            for effect in ["code_history", "leave"] {
                let effect = format!("{ID}:{effect}");
                assert!(rig.world.state().effects.contains(&effect), "{effect}");
            }
        }
    }
}

/// With a list the new session's plan is nobody's question: Magic Context checks
/// and moves the memory as before.
#[tokio::test(start_paused = true)]
async fn a_chat_with_a_list_is_checked_by_magic_context_alone() {
    let rig = Rig::new();
    let row = rig.switch(ID, "claude-code").await;
    assert!(!rig.made("plan_compaction"));
    let steps = row.app.unwrap().steps;
    assert!(
        steps.contains_key(&SwitchStep::MoveMemory) && steps.contains_key(&SwitchStep::FirstView)
    );
}

#[tokio::test(start_paused = true)]
async fn a_missing_list_stops_in_the_check_when_the_new_session_would_have_a_memory_module() {
    for target in ["broca", "claude-code"] {
        let rig = without_list("opencode2");
        rig.world.state().plans_compaction = true;
        let row = rig.switch(ID, target).await;
        let stopped = row.app.unwrap().stopped.unwrap();
        assert_eq!(stopped.message, STOPPED);
        let detail = rig.assert_stopped_at(FIRST, SwitchStopCode::CheckFailed);
        assert_eq!(detail, json!({"reason": "move_list_missing"}));
        let app = rig.app();
        assert_eq!(app.step, SwitchStep::Check);
        assert_eq!(app.steps[&SwitchStep::Check], SwitchStepState::Failed);

        // The staged session is dropped and the old chat thawed.
        assert_eq!(rig.world.state().chats.len(), 1, "{target}");
        for undone in ["abort_destination", "abort_source"] {
            let effect = format!("{ID}:{undone}");
            assert!(rig.world.state().effects.contains(&effect), "{effect}");
        }
        assert_no_memory_call(&rig);
        assert!(!rig.made("code_history") && !rig.made("compose") && !rig.made("commit"));

        rig.world.state().plans_compaction = false;
        assert_eq!(rig.switch("again", target).await.state, SwitchState::Done);
    }
}

/// While a module is away nobody knows what the new session's plan would name.
#[tokio::test(start_paused = true)]
async fn an_unread_plan_is_asked_for_again_and_never_taken_for_a_no() {
    let rig = without_list("opencode2");
    rig.world.state().plan_unread = 3;
    assert_eq!(rig.switch(ID, "claude-code").await.state, SwitchState::Done);
    let calls = rig.world.state().calls.clone();
    let asked = calls.iter().filter(|call| *call == "plan_compaction");
    assert_eq!(asked.count(), 4);

    let rig = without_list("opencode2");
    rig.world.state().plan_unread = usize::MAX;
    rig.switch(ID, "claude-code").await;
    let detail = rig.assert_stopped_at(FIRST, SwitchStopCode::OwnerUnreachable);
    assert_eq!(detail["call"], "plan_compaction");
    assert_eq!(detail["module"], "prefrontal");
    assert!(!rig.made("code_history"));
}

#[tokio::test(start_paused = true)]
async fn a_restart_at_any_call_without_a_list_ends_in_the_same_state() {
    for (target, plans_compaction) in [
        ("broca", false),
        ("claude-code", false),
        ("claude-code", true),
    ] {
        let rig = without_list("opencode2");
        rig.world.state().plans_compaction = plans_compaction;
        rig.switch(ID, target).await;
        let expected = rig.outcome();
        let calls = rig.world.state().calls.clone();
        assert!(calls.iter().any(|call| call == "plan_compaction"));
        for (at, call) in calls.iter().enumerate() {
            for stop in [Stop::BeforeTheOwnerActed, Stop::BeforeTheReplyArrived] {
                let rig = without_list("opencode2");
                rig.world.state().plans_compaction = plans_compaction;
                rig.world.state().stop = Some((at + 1, stop));
                rig.switch(ID, target).await;
                assert!(rig.world.state().stop.is_none());
                let outcome = rig.outcome();
                assert!(
                    outcome == expected,
                    "{target}: {stop:?} at call {} ({call}) ended in\n{outcome}\ninstead of\n{expected}",
                    at + 1
                );
            }
        }
    }
}

/// The composition can change after the check. Nothing starts then, for either
/// kind of destination, and another try composes the plan anew.
#[tokio::test(start_paused = true)]
async fn a_memory_module_that_comes_after_the_check_starts_nothing() {
    for target in ["broca", "claude-code"] {
        let rig = without_list("opencode2");
        {
            let mut state = rig.world.state();
            state.compaction_comes_with = Some("code_history");
            state.may_get_stuck = true;
        }
        let row = rig.switch(ID, target).await;
        assert_eq!(row.state, SwitchState::Stuck, "{target}");
        let destination = row.destination.unwrap();
        assert!(destination.plan.is_null() && destination.plan_identity.is_empty());
        let app = row.app.unwrap();
        assert_eq!(app.step, SwitchStep::Start);
        let stopped = app.stopped.unwrap();
        assert_eq!(
            (stopped.code, stopped.message.as_str()),
            (SwitchStopCode::MoveFailed, MEMORY_JOINED)
        );
        assert_eq!(stopped.detail, Some(json!({"reason": "move_list_missing"})));
        assert!(rig.world.state().chats[&destination.native_session].staged);
        assert!(!rig.made("first_send"));
        assert_eq!(rig.binding().native_session, FIRST);

        rig.world.state().compaction_comes_with = None;
        rig.world.state().plans_compaction = false;
        assert_eq!(
            rig.store
                .start_sealed_runner_head_switch(
                    ID,
                    HEAD,
                    Some(&rig.binding()),
                    target,
                    &model(),
                    rig.registry.now(),
                )
                .unwrap(),
            StartSwitch::AlreadyHeld(ID.into())
        );
        rig.drive(ID, |_| {}).await;
        assert_eq!(rig.row(ID).state, SwitchState::Done, "{target}");
        rig.assert_running_only(&destination.native_session);
        assert_no_memory_call(&rig);
    }
}

/// A switch can cross an update of this module between the import and the check.
#[test]
fn a_saved_answer_of_an_older_build_still_names_its_list() {
    let saved = json!({
        "session_id_new": "own:new",
        "session_ref_new": "ref:new",
        "list": {"id": "list-one", "messages": 3, "bytes": 30, "sha256": "sum"},
    });
    let import: SealedImport = serde_json::from_value(saved.clone()).unwrap();
    assert_eq!(
        import.list,
        Some(MoveList {
            id: "list-one".into(),
            messages: 3,
            bytes: 30,
            sha256: "sum".into(),
        })
    );
    assert_eq!(json!(import), saved);

    let none = json!({"session_id_new": "own:new", "session_ref_new": "ref:new"});
    let import: SealedImport = serde_json::from_value(none.clone()).unwrap();
    assert_eq!(import.list, None);
    assert_eq!(json!(import), none);
}

/// The same row, as the older build left it, goes on through Magic Context.
#[tokio::test(start_paused = true)]
async fn a_switch_an_older_build_imported_goes_on_with_its_list() {
    let rig = Rig::new();
    let check = {
        let rig = Rig::new();
        rig.switch(ID, "claude-code").await;
        let calls = rig.world.state().calls.clone();
        calls.iter().position(|call| call == "check").unwrap()
    };
    rig.world.state().stop = Some((check + 1, Stop::BeforeTheOwnerActed));
    rig.open(ID, "claude-code");
    rig.drive(ID, |rig| {
        let saved = &rig.app().call_replies[&SwitchCall::Import];
        let mut members: Vec<_> = saved.as_object().unwrap().keys().cloned().collect();
        members.sort();
        assert_eq!(members, ["list", "session_id_new", "session_ref_new"]);
    })
    .await;
    assert_eq!(rig.row(ID).state, SwitchState::Done);
    assert!(rig.made("move_run") && rig.made("view"));
}
