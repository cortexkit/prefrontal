//! A harness of another module is offered only when it reads every record
//! format that the chat needs, and that is checked again on the frozen chat.

use prefrontal_core_store::runner_head::switch_harness::{
    app::{SwitchCall, SwitchState, SwitchStopCode},
    StartSwitch, SwitchHistory,
};
use serde_json::json;

use super::{
    checks::part,
    path::ID,
    world::{formats, Rig, FIRST},
};
use crate::harness_move::{
    ports::{Answer, CallFailure, NewestMessage, SealedFreeze, SealedHistory},
    sealed::HistoryRefusal,
    start::StartRefusal,
};

const TEXT: &str = "The move stopped: the new harness can't read this chat's older messages yet. Nothing moved, and the Fonso stays where it is. Update CortexKit on this computer, then try the move again.";

impl Rig {
    async fn choice(&self, harness: &str) -> Result<SwitchHistory, HistoryRefusal> {
        let source = self.binding();
        let declared = self.registry.source_declarations(&source).await.unwrap();
        match self.registry.choose(&source, &declared, harness).await {
            Ok(history) => Ok(history),
            Err(StartRefusal::History(refusal)) => Err(refusal),
            Err(other) => panic!("{harness}: {other:?}"),
        }
    }

    fn assert_format_stop(&self, detail: serde_json::Value) {
        let stopped = self.row(ID).app.unwrap().stopped.unwrap();
        assert_eq!(stopped.message, TEXT);
        assert_eq!(
            self.assert_stopped_at(FIRST, SwitchStopCode::SealedHistoryUnavailable),
            detail
        );
        assert!(self.made("abort"), "the old chat has to be thawed");
        assert!(!self.made("export") && !self.made("import"));
    }
}

#[tokio::test(start_paused = true)]
async fn a_harness_of_another_module_needs_every_format() {
    use HistoryRefusal::{DestinationOutdated, SourceOutdated};
    let known = || Some(formats(&["record/v1"]));
    let newer = || Some(formats(&["record/v1", "record/v2"]));
    for (needed, readable, expected) in [
        (known(), newer(), None),
        (newer(), known(), Some(DestinationOutdated)),
        (known(), None, Some(DestinationOutdated)),
        (None, newer(), Some(SourceOutdated)),
        (None, None, Some(SourceOutdated)),
    ] {
        for from in ["opencode2", "antigravity", "pi"] {
            let what = format!("{from}: {needed:?} of {readable:?}");
            let rig = Rig::on(from);
            rig.world.state().needed = Ok(needed.clone());
            rig.world.state().readable = Ok(readable.clone());
            let choice = match expected {
                None => Ok(SwitchHistory::Sealed),
                Some(refusal) => Err(refusal),
            };
            assert_eq!(rig.choice("broca").await, choice, "{what}");
            assert_eq!(rig.world.state().head_reads, 1, "{what}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn harnesses_of_one_module_compare_nothing() {
    for (from, to) in [("opencode2", "claude-code"), ("claude-code", "pi")] {
        let rig = Rig::on(from);
        {
            let mut state = rig.world.state();
            (state.needed, state.readable) = (Ok(None), Ok(None));
            state.frozen_formats = None;
        }
        assert_eq!(rig.choice(to).await, Ok(SwitchHistory::Sealed));
        assert_eq!(rig.world.state().head_reads, 1);
        assert_eq!(rig.switch(ID, to).await.state, SwitchState::Done);
    }
}

/// The older messages are sealed before a change within one module, too.
#[tokio::test(start_paused = true)]
async fn a_chat_that_cannot_be_sealed_is_refused_before_anything_is_held() {
    for to in ["claude-code", "broca"] {
        let rig = Rig::on("opencode2");
        rig.world.state().blocked = Some("calls_unanswered".into());
        assert_eq!(rig.choice(to).await, Err(HistoryRefusal::NeedsSummary));
        rig.world.state().blocked = None;
        assert_eq!(rig.choice(to).await, Ok(SwitchHistory::Sealed));
    }
}

#[tokio::test(start_paused = true)]
async fn one_list_reads_the_head_once_for_every_harness() {
    let failure = CallFailure::transport("timeout", "no answer", false);
    for needed in [Ok(Some(formats(&["record/v1"]))), Err(failure)] {
        let rig = Rig::new();
        rig.switch("there", "broca").await;
        rig.world.state().needed = needed.clone();
        let source = rig.binding();
        let declared = rig.registry.source_declarations(&source).await.unwrap();
        let choose = |harness| rig.registry.choose(&source, &declared, harness);
        let (a, b, c, d) = tokio::join!(
            choose("opencode2"),
            choose("claude-code"),
            choose("antigravity"),
            choose("pi")
        );
        for choice in [a, b, c, d] {
            match (&needed, choice) {
                (Ok(_), Ok(SwitchHistory::Sealed)) => {}
                (Err(failure), Err(StartRefusal::DeclarationUnread(unread))) => {
                    assert_eq!(*failure, unread)
                }
                (_, other) => panic!("{needed:?}: {other:?}"),
            }
        }
        assert_eq!(rig.world.state().head_reads, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_head_opens_no_switch() {
    let rig = Rig::new();
    let failure = CallFailure::transport("timeout", "no answer", false);
    rig.world.state().needed = Err(failure.clone());
    match rig.start(ID, "broca").await {
        Err(StartRefusal::DeclarationUnread(unread)) => assert_eq!(unread, failure),
        other => panic!("{other:?}"),
    }
    assert!(rig.store.runner_head_switch(ID).unwrap().is_none());
    assert!(!rig.held() && rig.world.state().calls.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_frozen_chat_with_an_unreadable_format_is_thawed_and_nothing_is_exported() {
    let known = || Some(formats(&["record/v1"]));
    let newer = || Some(formats(&["record/v1", "record/v2"]));
    let unnamed = json!({"reason": "format_unreadable"});
    for (frozen, readable, detail) in [
        (
            newer(),
            known(),
            json!({"reason": "format_unreadable", "store": "broca", "format": "record/v2"}),
        ),
        (None, newer(), unnamed.clone()),
        (known(), None, unnamed),
    ] {
        let rig = Rig::new();
        rig.world.state().readable = Ok(readable);
        rig.world.state().frozen_formats = frozen;
        rig.switch(ID, "broca").await;
        rig.assert_format_stop(detail);
        assert_eq!(rig.row(ID).sealed.unwrap().parts.len(), 1);
    }
}

/// A run that was still going on can write a format that the head didn't name.
#[tokio::test(start_paused = true)]
async fn a_format_that_only_the_frozen_chat_needs_stops_an_offered_move() {
    let rig = Rig::new();
    {
        let mut state = rig.world.state();
        state.needed = Ok(Some(formats(&["record/v1"])));
        state.readable = Ok(Some(formats(&["record/v1"])));
        state.frozen_formats = Some(formats(&["record/v1", "record/v2"]));
    }
    assert_eq!(rig.choice("broca").await, Ok(SwitchHistory::Sealed));
    assert_eq!(rig.start(ID, "broca").await.unwrap(), StartSwitch::Sealing);
    while rig.row(ID).state == SwitchState::Running {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    rig.assert_format_stop(
        json!({"reason": "format_unreadable", "store": "broca", "format": "record/v2"}),
    );
}

/// The runner was updated while the summary ran.
#[tokio::test(start_paused = true)]
async fn the_freeze_after_the_summary_is_compared_too() {
    let rig = Rig::new();
    rig.world.state().size = 5_000;
    rig.world.state().polls_again = Box::new(|_| {
        Some(Ok(Answer::Accepted(SealedFreeze::Frozen {
            history: Some(SealedHistory {
                parts: vec![part("thalamus-harness", 1, 7)],
                fits: true,
                size: None,
                through: NewestMessage {
                    mid: "m10".into(),
                    source_entry: 10,
                },
            }),
            formats: Some(formats(&["record/v1", "record/v3"])),
        })))
    });
    rig.switch(ID, "broca").await;
    assert!(rig.made("wrap_up"));
    rig.assert_format_stop(
        json!({"reason": "format_unreadable", "store": "broca", "format": "record/v3"}),
    );
    let app = rig.row(ID).app.unwrap();
    assert!(app.attempted_calls.contains(&SwitchCall::FreezeAgain));
}

/// Without a closed message there is nothing of the old chat to read, and the
/// import still checks a chat whose destination doesn't describe itself now.
#[tokio::test(start_paused = true)]
async fn a_frozen_chat_moves_on_without_parts_or_without_a_describe() {
    for case in ["no parts", "no describe"] {
        let rig = Rig::new();
        assert_eq!(rig.start(ID, "broca").await.unwrap(), StartSwitch::Sealing);
        {
            let mut state = rig.world.state();
            state.frozen_formats = Some(formats(&["record/v9"]));
            if case == "no parts" {
                state.young = true;
            } else {
                state.readable = Err(CallFailure::transport("timeout", "no answer", false));
            }
        }
        while rig.row(ID).state == SwitchState::Running {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        assert_eq!(rig.row(ID).state, SwitchState::Done, "{case}");
    }
}
