//! The commit of a sealed switch as its driver asks for it: the destination is
//! staged under its own harness and the point of no return is passed.

use super::*;
use prefrontal_core_store::runner_head::switch_harness::app::{
    AppSwitchPostpoint, NewestMessage, PartEnd, SealedFreezeReply, SealedHistory, SealedPart,
    SwitchCall,
};

const ID: &str = "sealed";

fn past_the_point_of_no_return(rig: &Rig, harness: &str) {
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let model = json!({"provider":"anthropic","model":"synthetic-model"});
    assert_eq!(
        rig.store
            .start_sealed_runner_head_switch(ID, AGENT, Some(&source), harness, &model, 1)
            .unwrap(),
        StartSwitch::Sealing
    );
    assert!(rig
        .store
        .mark_app_runner_head_switch_call_attempted(ID, SwitchCall::Freeze, 2)
        .unwrap());
    let sealed = SealedHistory {
        parts: vec![SealedPart {
            store: RUNNER.into(),
            locator: "chat".into(),
            incarnation: "one".into(),
            position: "at-5".into(),
            first: 1,
            tag_before: 0,
            through: PartEnd {
                ordinal: 5,
                mid: "m5".into(),
                tag_checkpoint: 5,
            },
        }],
        fits: true,
        size: None,
        through: NewestMessage {
            mid: "m8".into(),
            source_entry: 8,
        },
    };
    assert!(rig
        .store
        .record_sealed_freeze_reply(ID, SealedFreezeReply::Frozen(Some(&sealed)), 3)
        .unwrap());
    assert!(rig.store.mark_runner_head_switch_drained(ID, 4).unwrap());
    let destination = RunnerHeadBinding {
        harness: harness.into(),
        native_session: NEW.into(),
        model,
        plan: Value::Null,
        plan_identity: String::new(),
        host_started_at_ms: None,
        adopted_at_ms: None,
        ..source
    };
    assert!(rig
        .store
        .stage_runner_head_switch(ID, &destination, 5)
        .unwrap());
    assert_eq!(
        rig.store
            .enter_app_runner_head_switch_postpoint(ID, 6)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
}

fn pinned_plan(rig: &Rig) -> String {
    let row = rig.store.runner_head_switch(ID).unwrap().unwrap();
    row.destination.unwrap().plan_identity
}

#[tokio::test]
async fn a_sealed_switch_commits_on_every_harness_of_the_runner() {
    for harness in ["claude-code", "antigravity", "pi"] {
        let rig = Rig::new("opencode2");
        past_the_point_of_no_return(&rig, harness);
        let fake = Fake::new(&rig);
        // Antigravity continues a moved chat only with a compaction provider.
        fake.plan_compacts
            .store(harness == "antigravity", Ordering::SeqCst);
        commit(&rig.store, &fake, ID, NEW)
            .await
            .unwrap_or_else(|error| panic!("{harness}: {error:?}"));
        fake.assert_calls(COMMIT_CALLS);
        let row = rig.store.runner_head_switch(ID).unwrap().unwrap();
        assert!(row.destination.unwrap().adopted_at_ms.is_some());
    }
}

#[tokio::test]
async fn a_stale_plan_is_composed_again_once_and_never_sent_twice() {
    let rig = Rig::new("opencode2");
    past_the_point_of_no_return(&rig, "claude-code");
    let fake = Fake::new(&rig);
    fake.stale_starts.store(1, Ordering::SeqCst);
    commit(&rig.store, &fake, ID, NEW).await.unwrap();
    fake.assert_calls(&[
        ("compose", NEW),
        ("host_start", NEW),
        ("compose", NEW),
        ("host_start", NEW),
        ("adopt", NEW),
        ("register", NEW),
        ("end_binding", OLD),
    ]);
}

/// A plan that is stale twice in a row stops the switch. Trying again starts
/// with a new plan, not with the one that was refused.
#[tokio::test]
async fn a_commit_after_two_stale_plans_starts_with_a_new_one() {
    let rig = Rig::new("opencode2");
    past_the_point_of_no_return(&rig, "claude-code");
    let fake = Fake::new(&rig);
    fake.stale_starts.store(2, Ordering::SeqCst);
    let error = commit(&rig.store, &fake, ID, NEW).await.unwrap_err();
    assert_eq!(error.code, "plan_stale");
    assert_eq!(pinned_plan(&rig), "");
    assert!(rig.held());

    let again = Fake::new(&rig);
    commit(&rig.store, &again, ID, NEW).await.unwrap();
    again.assert_calls(COMMIT_CALLS);
}

/// After a lost reply the host may already run with the plan, so the repeat has
/// to carry the same one.
#[tokio::test]
async fn a_start_without_an_answer_keeps_its_plan() {
    let rig = Rig::new("opencode2");
    past_the_point_of_no_return(&rig, "claude-code");
    let fake = Fake {
        start_failure: Mutex::new(Some(StartFailure {
            error: refuse("runner_head_outcome_unknown", "plan_stale"),
            host_start_refused: false,
        })),
        ..Fake::new(&rig)
    };
    commit(&rig.store, &fake, ID, NEW).await.unwrap_err();
    assert_eq!(pinned_plan(&rig), "destination-plan");
    commit(&rig.store, &fake, ID, NEW).await.unwrap();
    let calls = fake.calls.lock().unwrap();
    let composed = calls.iter().filter(|(op, _)| *op == "compose").count();
    assert_eq!(composed, 1);
}
