//! Real-handler samples of the switch replies that a move with sealed history
//! changes, and of those that no longer list the copy of the undo history
//! (`test-vectors/harness-switch-app-v2`). Every other switch reply is still the
//! one in `test-vectors/harness-switch-app-v1`.

use super::*;
use crate::harness_switch_app::tests::sealed::Sealing;
use prefrontal_core_store::runner_head::switch_harness::app::{
    NewestMessage, PartEnd, SealedFreezeReply, SealedHistory, SealedPart,
};

fn begin_sealed(store: &AlfonsoCoreStore, target: &str) {
    let source = store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(
        store
            .start_sealed_runner_head_switch(ID, AGENT, Some(&source), target, &source.model, AT)
            .unwrap(),
        StartSwitch::Sealing
    );
    assert!(store
        .mark_app_runner_head_switch_call_attempted(ID, SwitchCall::Freeze, AT + 1)
        .unwrap());
}

fn answer_freeze(store: &AlfonsoCoreStore, reply: SealedFreezeReply<'_>) {
    assert!(store.record_sealed_freeze_reply(ID, reply, AT + 1).unwrap());
}

fn history(fits: bool) -> SealedHistory {
    SealedHistory {
        size: None,
        parts: vec![SealedPart {
            store: "thalamus-harness".into(),
            locator: "sample-part".into(),
            incarnation: "sample-incarnation".into(),
            position: "sample-position".into(),
            first: 1,
            tag_before: 0,
            through: PartEnd {
                ordinal: 64_000,
                mid: "mid-sealed".into(),
                tag_checkpoint: 90_000,
            },
        }],
        fits,
        through: NewestMessage {
            mid: "mid-newest".into(),
            source_entry: 64_020,
        },
    }
}

fn capture_seal(samples: &mut Samples) {
    let (handler, _) = initialized_handler_at();
    let store = &handler.state().unwrap().store;
    seed_source(store, "opencode2");
    begin_sealed(store, "claude-code");
    samples.status("status-seal-pending", store);
    answer_freeze(
        store,
        SealedFreezeReply::Sealing {
            done: 41_000,
            total: 64_000,
        },
    );
    samples.status("status-seal-running", store);
    answer_freeze(store, SealedFreezeReply::Busy(None));
    samples.status("status-sealed-hold", store);
    answer_freeze(store, SealedFreezeReply::Frozen(Some(&history(true))));
    assert!(store.mark_runner_head_switch_drained(ID, AT + 1).unwrap());
    assert!(store.skip_sealed_switch_summary(ID, AT + 2).unwrap());
    samples.status("status-sealed-export-without-summary", store);
}

fn capture_stopped_seal(samples: &mut Samples) {
    let (handler, _) = initialized_handler_at();
    let store = &handler.state().unwrap().store;
    seed_source(store, "opencode2");
    begin_sealed(store, "broca");
    answer_freeze(
        store,
        SealedFreezeReply::Sealing {
            done: 41_000,
            total: 64_000,
        },
    );
    assert_eq!(
        store
            .cancel_app_runner_head_switch(ID, CANCELLED, AT + 2)
            .unwrap(),
        AppSwitchCancel::Started
    );
    assert!(store.abort_runner_head_switch(ID, AT + 3).unwrap());
    samples.status("status-seal-cancelled", store);
}

fn capture_leave(samples: &mut Samples) {
    use SwitchStep::*;
    let (handler, _) = initialized_handler_at();
    let store = &handler.state().unwrap().store;
    seed_source(store, "opencode2");
    begin_sealed(store, "claude-code");
    answer_freeze(store, SealedFreezeReply::Frozen(Some(&history(true))));
    assert!(store.mark_runner_head_switch_drained(ID, AT + 1).unwrap());
    assert!(store.skip_sealed_switch_summary(ID, AT + 1).unwrap());
    advance(store, Export, Import);
    let mut destination = store.runner_head_binding(AGENT).unwrap().unwrap();
    destination.harness = "claude-code".into();
    destination.native_session = DESTINATION.into();
    destination.plan_identity.clear();
    destination.adopted_at_ms = None;
    destination.host_started_at_ms = None;
    assert!(store
        .pin_app_runner_head_switch_destination_name(ID, DESTINATION, AT + 2)
        .unwrap());
    assert!(store
        .stage_runner_head_switch(ID, &destination, AT + 2)
        .unwrap());
    advance(store, Import, Check);
    enter_postpoint(store);
    advance(store, CodeHistory, MoveMemory);
    advance(store, MoveMemory, FirstView);
    advance(store, FirstView, Start);
    destination.plan_identity = "destination-plan".into();
    assert!(store.pin_runner_head_switch_plan(ID, &destination).unwrap());
    assert!(store.authorize_runner_head_switch_start(ID).unwrap());
    assert!(store
        .record_runner_head_switch_host_start(ID, &json!({}), AT + 4)
        .unwrap());
    assert!(store
        .confirm_runner_head_switch_adopted(ID, AT + 5)
        .unwrap());
    advance(store, Start, Leave);
    samples.status("status-leave", store);
    assert!(store
        .mark_app_runner_head_switch_call_attempted(ID, SwitchCall::Leave, AT + 6)
        .unwrap());
    assert!(store
        .record_app_runner_head_switch_call_reply(ID, SwitchCall::Leave, &json!(true), AT + 6)
        .unwrap());
    assert!(store.finish_runner_head_switch(ID, AT + 7).unwrap());
    samples.status("status-sealed-done", store);
}

fn capture_without_memory(samples: &mut Samples) {
    use SwitchStep::*;
    let (handler, _) = initialized_handler_at();
    let store = &handler.state().unwrap().store;
    seed_source(store, "opencode2");
    begin_sealed(store, "claude-code");
    answer_freeze(store, SealedFreezeReply::Frozen(Some(&history(true))));
    assert!(store.mark_runner_head_switch_drained(ID, AT + 1).unwrap());
    assert!(store.skip_sealed_switch_summary(ID, AT + 1).unwrap());
    advance(store, Export, Import);
    assert!(store
        .mark_app_runner_head_switch_call_attempted(ID, SwitchCall::Import, AT + 2)
        .unwrap());
    let import = json!({"session_id_new": DESTINATION, "session_ref_new": "new-session"});
    assert!(store
        .record_app_runner_head_switch_call_reply(ID, SwitchCall::Import, &import, AT + 2)
        .unwrap());
    advance(store, Import, Check);
    enter_postpoint(store);
    // There is no memory step the copy of the undo history could show as.
    assert_eq!(read_status(store)["switch"]["step"], "start");
    advance(store, CodeHistory, Start);
    samples.status("status-sealed-start-without-memory", store);
}

async fn capture_start_refusals(samples: &mut Samples) {
    let (handler, _) = initialized_handler_at();
    let store = &handler.state().unwrap().store;
    seed_source(store, "opencode2");
    let ops = AppSwitchOps {
        store,
        signal_switch_driver: &|_| panic!("a refused start must not wake the driver"),
    };
    for (request, code) in [
        (start_params("not-a-harness"), "invalid_params"),
        // Pi is a harness now, but nothing can copy a chat into it.
        (start_params("pi"), "harness_unsupported"),
    ] {
        let reply = ops.start(request.clone(), &Reads::default()).await;
        samples.refusal(START, request, reply, code);
    }
    // The app that sent this didn't show the notice of `agent.switch_targets`.
    let request = start_params("claude-code");
    let reply = ops.start(request.clone(), &Sealing::new()).await;
    samples.refusal(START, request, reply, "switch_notice_required");
}

#[tokio::test]
async fn harness_switch_sealed_real_handler_samples() {
    let mut samples = Samples::default();
    capture_start_refusals(&mut samples).await;
    capture_seal(&mut samples);
    capture_stopped_seal(&mut samples);
    capture_leave(&mut samples);
    capture_without_memory(&mut samples);
    capture_refused_step(&mut samples);
    capture_spend_limit(&mut samples);
    let mut copies = capture_app_replies().await.0;
    copies.retain(|name, _| LISTED_UNDO_HISTORY.contains(&name.as_str()));
    samples.0.extend(copies);
    samples.check_or_record(
        "harness-switch-app-v2",
        "RECORD_HARNESS_SWITCH_SEALED_SAMPLES",
    );
}
