use std::collections::BTreeMap;

use prefrontal_core_store::agent_registry::validate_residence_address;
use prefrontal_core_store::runner_head::switch_harness::{
    app::{
        AppSwitchCancel, AppSwitchProgress, SwitchCall, SwitchState, SwitchStep, SwitchStopCode,
    },
    HarnessSwitch, StartSwitch, SwitchHistory, SwitchPhase,
};
use serde_json::{json, Value};

use super::{
    checks::part,
    world::{model, Rig, Stop, FIRST, HEAD},
};
use crate::harness_move::{
    ports::{CallFailure, SealedFreeze, SEALED_HISTORY_UNAVAILABLE},
    sealed::HistoryRefusal,
    start::{NewSwitch, StartRefusal},
};

pub(super) const ID: &str = "switch";
const HOUR_MS: i64 = 3_600_000;

impl Rig {
    pub(super) fn open(&self, id: &str, harness: &str) {
        assert_eq!(
            self.store
                .start_sealed_runner_head_switch(
                    id,
                    HEAD,
                    Some(&self.binding()),
                    harness,
                    &model(),
                    self.registry.now(),
                )
                .unwrap(),
            StartSwitch::Sealing
        );
    }

    pub(super) async fn switch(&self, id: &str, harness: &str) -> HarnessSwitch {
        self.open(id, harness);
        self.drive(id, |_| {}).await;
        self.row(id)
    }

    pub(super) fn row(&self, id: &str) -> HarnessSwitch {
        self.store.runner_head_switch(id).unwrap().unwrap()
    }

    pub(super) fn app(&self) -> AppSwitchProgress {
        self.row(ID).app.unwrap()
    }

    pub(super) async fn start(&self, id: &str, harness: &str) -> Result<StartSwitch, StartRefusal> {
        self.registry
            .start_switch(NewSwitch {
                id,
                source: &self.binding(),
                harness,
                model: &model(),
            })
            .await
    }

    pub(super) fn made(&self, call: &str) -> bool {
        self.world.state().calls.iter().any(|made| made == call)
    }

    /// The switch stopped and the chat works on where it was.
    pub(super) fn assert_stopped_at(&self, session: &str, code: SwitchStopCode) -> Value {
        let row = self.row(ID);
        assert_eq!(row.state, SwitchState::Aborted);
        let stopped = row.app.unwrap().stopped.unwrap();
        assert_eq!(stopped.code, code);
        self.assert_running_only(session);
        stopped.detail.unwrap_or_default()
    }

    /// Everything a finished switch leaves behind, without times and without
    /// the random name of the new session.
    pub(super) fn outcome(&self) -> String {
        let row = self.row(ID);
        let app = row.app.as_ref().unwrap();
        let mut replies = app.call_replies.clone();
        // Each read of the limit finds another one here.
        replies.remove(&SwitchCall::InputLimit);
        let state = self.world.state();
        let text = format!(
            "{:#?}",
            (
                (row.history, row.phase, row.state, app.step, &app.steps),
                (&row.sealed, &app.attempted_calls, replies, &app.progress),
                self.store.runner_head_sealed_parts(HEAD).unwrap(),
                self.store
                    .runner_head_left_sessions(HEAD)
                    .unwrap()
                    .into_iter()
                    .map(|binding| binding.native_session)
                    .collect::<Vec<_>>(),
                self.binding().native_session,
                (&state.chats, &state.effects),
            )
        );
        match app.destination_name.as_deref() {
            Some(name) => text.replace(name, "<new session>"),
            None => text,
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_sealed_switch_moves_only_the_messages_in_use_on_every_pair() {
    for target in ["broca", "claude-code", "antigravity", "pi"] {
        let rig = Rig::new();
        let row = rig.switch(ID, target).await;
        assert_eq!(
            (row.phase, row.state, row.history),
            (
                SwitchPhase::Committed,
                SwitchState::Done,
                SwitchHistory::Sealed
            )
        );
        let session = row.destination.unwrap().native_session;
        rig.assert_running_only(&session);
        let state = rig.world.state();
        state.chats[&session].assert_whole(10);
        assert_eq!(
            state.chats[&session].parts,
            [part("thalamus-harness", 1, 7)]
        );
        // Every effect happens in the order the parts and the memory need.
        let order: Vec<_> = state
            .effects
            .iter()
            .filter_map(|effect| effect.strip_prefix("switch:"))
            .filter(|effect| {
                matches!(
                    *effect,
                    "freeze" | "export" | "import" | "code_history" | "run" | "view" | "leave"
                )
            })
            .collect();
        assert_eq!(
            order,
            [
                "freeze",
                "export",
                "import",
                "code_history",
                "run",
                "view",
                "leave"
            ]
        );
        // The Fonso gets its messages while the source seals, and none from the
        // first answer that says the chat is frozen.
        let freezes: Vec<_> = state
            .calls
            .iter()
            .zip(&state.held)
            .filter(|(call, _)| *call == "freeze")
            .map(|(_, held)| *held)
            .collect();
        assert_eq!(freezes, [false, false, false, true]);
        let after = state
            .calls
            .iter()
            .position(|call| call == "export")
            .unwrap();
        let leave = state.calls.iter().position(|call| call == "leave").unwrap();
        assert!(state.held[after..=leave].iter().all(|held| *held));
    }
}

/// Pi writes its residence in another form, which must not survive the switch.
#[tokio::test(start_paused = true)]
async fn a_chat_on_pi_moves_out_and_back() {
    let rig = Rig::on("pi");
    for (id, target) in [("out", "claude-code"), ("back", "pi"), ("on", "broca")] {
        let row = rig.switch(id, target).await;
        assert_eq!(row.state, SwitchState::Done, "{target}");
        let session = row.destination.unwrap().native_session;
        rig.assert_running_only(&session);
        rig.world.state().chats[&session].assert_whole(10);
        let residence = rig
            .store
            .get_agent_row(HEAD)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        assert_eq!(residence.harness.as_str(), target);
        validate_residence_address(residence.harness, &residence.address_json).unwrap();
    }
    assert_eq!(names(&rig).len(), 4);
}

#[tokio::test(start_paused = true)]
async fn a_restart_at_any_call_ends_in_the_same_state_with_each_effect_once() {
    for (target, size) in [("broca", 100), ("claude-code", 5_000)] {
        let rig = Rig::new();
        rig.world.state().size = size;
        rig.switch(ID, target).await;
        let expected = rig.outcome();
        let calls = rig.world.state().calls.clone();
        assert_eq!(calls.iter().any(|call| call == "wrap_up"), size > 1_000);
        for (at, call) in calls.iter().enumerate() {
            for stop in [Stop::BeforeTheOwnerActed, Stop::BeforeTheReplyArrived] {
                let rig = Rig::new();
                rig.world.state().size = size;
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

/// Before the point of no return a cancel undoes everything, whichever call was
/// under way; after it the switch goes on to its end.
#[tokio::test(start_paused = true)]
async fn a_cancel_at_any_call_leaves_one_working_chat() {
    let rig = Rig::new();
    rig.world.state().size = 5_000;
    rig.switch(ID, "claude-code").await;
    let calls = rig.world.state().calls.clone();
    let mut cancelled = 0;
    for at in 1..=calls.len() {
        for stop in [Stop::BeforeTheOwnerActed, Stop::BeforeTheReplyArrived] {
            let rig = Rig::new();
            rig.world.state().size = 5_000;
            rig.world.state().stop = Some((at, stop));
            rig.open(ID, "claude-code");
            rig.drive(ID, |rig| {
                rig.store
                    .cancel_app_runner_head_switch(ID, "cancel", rig.registry.now())
                    .unwrap();
            })
            .await;
            let row = rig.row(ID);
            if row.state == SwitchState::Aborted {
                cancelled += 1;
                rig.assert_stopped_at(FIRST, SwitchStopCode::Cancelled);
                assert_eq!(rig.world.state().chats.len(), 1);
                // The person did this, so nobody has to be told.
                assert!(rig.world.state().notices.is_empty());
            } else {
                assert_eq!(row.state, SwitchState::Done);
                rig.assert_running_only(&row.destination.unwrap().native_session);
            }
        }
    }
    let check = calls.iter().position(|call| call == "check").unwrap();
    assert_eq!(cancelled, 2 * (check + 1));
}

#[tokio::test(start_paused = true)]
async fn restored_cancel_after_the_point_of_no_return_uses_the_way_back() {
    let completed = Rig::new();
    completed.switch(ID, "claude-code").await;
    let at = completed
        .world
        .state()
        .calls
        .iter()
        .position(|c| c == "commit")
        .unwrap()
        + 1;

    let rig = Rig::new();
    rig.world.state().stop = Some((at, Stop::BeforeTheOwnerActed));
    rig.open(ID, "claude-code");
    rig.drive(ID, |rig| {
        assert!(rig.app().point_of_no_return_at_ms.is_some());
        rig.store.with_board_write_for_test(|conn| {
            let marker = json!({"run":"restore-test","old_name":"old","old_machine_id":"old",
                "copied_at_ms":1,"restored_at_ms":2,"this_computer":false,"fonsos":[HEAD],
                "done":["machine","residence"]});
            conn.execute("INSERT INTO module_config VALUES ('restored',?1,2)", [marker.to_string()])?;
            conn.execute("UPDATE runner_head_harness_switch SET abort_code='cancelled',abort_step=step,
                abort_message='The computer was replaced.',abort_detail_json='{\"reason\":\"computer_replaced\"}'
                WHERE switch_id=?1", [ID])?;
            Ok(())
        }).unwrap();
    }).await;
    assert_eq!(rig.row(ID).phase, SwitchPhase::Aborted);
    assert_eq!(rig.binding().native_session, FIRST);
    rig.assert_running_only(FIRST);
    assert!(!rig.made("leave"));
    assert_eq!(rig.world.state().chats.len(), 1);
}

/// While the source still seals, the chat was never frozen.
#[tokio::test(start_paused = true)]
async fn a_cancel_while_the_source_seals_has_nothing_to_thaw() {
    let rig = Rig::new();
    rig.world.state().polls = Box::new(|_| Some(SealedFreeze::Sealing { done: 1, total: 7 }));
    rig.open(ID, "claude-code");
    let task = rig.registry.spawn_or_signal(ID).unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let app = rig.app();
    assert_eq!(app.step, SwitchStep::Seal);
    assert_eq!(app.progress, Some(json!({"done": 1, "total": 7})));
    assert!(app.cancellable && !rig.held());
    assert_eq!(
        rig.store
            .cancel_app_runner_head_switch(ID, "cancel", rig.registry.now())
            .unwrap(),
        AppSwitchCancel::Started
    );
    rig.registry.signal(ID);
    task.await.unwrap();
    rig.assert_stopped_at(FIRST, SwitchStopCode::Cancelled);
    assert!(!rig.made("abort"));
}

#[tokio::test(start_paused = true)]
async fn a_cancel_that_wins_against_the_last_freeze_answer_undoes_the_switch_at_once() {
    let rig = Rig::new();
    let store = rig.store.clone();
    let now = rig.registry.now();
    rig.world.state().polls = Box::new(move |poll| {
        // The second busy answer arrives in `hold`, where the inbox drains.
        if poll < 2 {
            return Some(SealedFreeze::Busy(None));
        }
        store
            .cancel_app_runner_head_switch(ID, "cancel", now)
            .unwrap();
        None
    });
    rig.switch(ID, "claude-code").await;
    rig.assert_stopped_at(FIRST, SwitchStopCode::Cancelled);
    assert!(rig.made("abort"));
    let took = rig.registry.now() - now;
    assert!(
        took < 5_000,
        "the driver waited {took} ms as after an error"
    );
}

#[tokio::test(start_paused = true)]
async fn sealing_stops_one_hour_after_the_last_growth() {
    let rig = Rig::new();
    // The count grows once more after 1,000 polls and then never again.
    rig.world.state().polls = Box::new(|poll| {
        Some(SealedFreeze::Sealing {
            done: if poll < 1_000 { 1 } else { 2 },
            total: 9,
        })
    });
    let started = rig.registry.now();
    rig.switch(ID, "claude-code").await;
    let took = rig.registry.now() - started;
    assert!(
        (HOUR_MS + 2_000_000..HOUR_MS + 2_010_000).contains(&took),
        "{took}"
    );
    let detail = rig.assert_stopped_at(FIRST, SwitchStopCode::SealStalled);
    assert_eq!(detail, json!({"reason": "no_progress"}));
    assert!(!rig.made("abort"));
    assert_eq!(
        rig.world.state().effects,
        ["switch:seal_stalled:person", "switch:seal_stalled:alfonso"]
    );
}

#[tokio::test(start_paused = true)]
async fn only_a_measured_request_above_the_limit_needs_a_summary_up_front() {
    for (size, known, limit, reason) in [
        (100, true, Some(1_000), None),
        (5_000, true, Some(1_000), Some("measured_too_large")),
        (5_000, false, Some(1_000), None),
        (5_000, true, None, None),
        (5_000, false, None, None),
    ] {
        let summary = reason.is_some();
        let rig = Rig::new();
        rig.world.state().size = size;
        rig.world.state().size_known = known;
        rig.world.state().limit = limit;
        let row = rig.switch(ID, "broca").await;
        assert_eq!(row.state, SwitchState::Done);
        assert_eq!(rig.made("wrap_up"), summary, "{size} of {limit:?}");
        assert_eq!(
            rig.app().steps.contains_key(&SwitchStep::WrapUp),
            summary,
            "a summary that never ran is no step of the switch"
        );
        let saved = rig.app().call_replies.remove(&SwitchCall::SummaryReason);
        assert_eq!(saved, reason.map(Value::from), "{size} of {limit:?}");
    }
}

fn names(rig: &Rig) -> Vec<String> {
    rig.store
        .runner_head_left_sessions(HEAD)
        .unwrap()
        .into_iter()
        .chain([rig.binding()])
        .map(|binding| binding.native_session)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn there_and_back_keeps_all_three_names_and_the_right_parts() {
    let rig = Rig::new();
    let there = rig.switch("there", "broca").await;
    let middle = there.destination.unwrap().native_session;
    rig.world.state().chats.get_mut(&middle).unwrap().last = 20;
    let back = rig.switch("back", "opencode2").await;
    let last = back.destination.unwrap().native_session;
    assert_eq!(names(&rig), [FIRST, middle.as_str(), last.as_str()]);
    rig.assert_running_only(&last);
    let parts = vec![part("thalamus-harness", 1, 7), part("broca", 8, 17)];
    assert_eq!(
        rig.store.runner_head_sealed_parts(HEAD).unwrap(),
        Some(parts.clone())
    );
    let chat = rig.world.state().chats[&last].clone();
    chat.assert_whole(20);
    assert_eq!(chat.parts, parts);

    // The runner that wrote the first part starts a third one after Model
    // Runner's, and lets that one grow on the next move between its harnesses.
    rig.world.state().chats.get_mut(&last).unwrap().last = 30;
    rig.switch("on", "claude-code").await;
    let next = rig.binding().native_session;
    rig.world.state().chats.get_mut(&next).unwrap().last = 40;
    rig.switch("home", "opencode2").await;
    assert_eq!(
        rig.store.runner_head_sealed_parts(HEAD).unwrap().unwrap()[2],
        part("thalamus-harness", 18, 37)
    );
    assert_eq!(names(&rig).len(), 5);
}

#[tokio::test(start_paused = true)]
async fn a_list_that_lost_changed_or_shrank_a_part_stops_and_the_chat_works_on() {
    type Edit = fn(&mut Vec<crate::harness_move::ports::SealedPart>);
    let cases: [(&str, Edit); 4] = [
        ("part_lost", |parts| parts.truncate(1)),
        ("part_lost", |parts| parts.clear()),
        ("older_part_changed", |parts| {
            parts[0].through.mid = "other".into()
        }),
        ("last_part_shrank", |parts| {
            *parts = vec![parts[0].clone(), part("broca", 8, 9)]
        }),
    ];
    for (reason, edit) in cases {
        let rig = Rig::new();
        for (id, target) in [("one", "broca"), ("two", "opencode2")] {
            rig.switch(id, target).await;
            let session = rig.binding().native_session;
            rig.world.state().chats.get_mut(&session).unwrap().last += 10;
        }
        // The last saved part is Model Runner's, which nobody extends any more.
        let session = rig.binding().native_session;
        let saved = rig.store.runner_head_sealed_parts(HEAD).unwrap();
        assert_eq!(saved.as_ref().unwrap().len(), 2);
        rig.world.state().calls.clear();
        rig.world.state().edit_list = Some(edit);
        rig.switch(ID, "claude-code").await;
        let detail = rig.assert_stopped_at(&session, SwitchStopCode::SealedHistoryMismatch);
        assert_eq!(detail, json!({"reason": reason}));
        assert!(!rig.made("export") && !rig.made("import"));
        assert_eq!(rig.store.runner_head_sealed_parts(HEAD).unwrap(), saved);

        rig.world.state().edit_list = None;
        let again = rig.switch("again", "claude-code").await;
        assert_eq!(again.state, SwitchState::Done);
        rig.world.state().chats[&rig.binding().native_session].assert_whole(30);
    }
}

/// Dropping the package is a courtesy: the old session is left and the switch
/// finishes whatever the source answers.
#[tokio::test(start_paused = true)]
async fn a_package_the_source_does_not_drop_never_holds_the_switch() {
    for failure in [
        None,
        Some(CallFailure::OwnerRefused {
            code: "harness_move_not_permitted".into(),
            message: "refused".into(),
        }),
        Some(CallFailure::transport("timeout", "no answer", false)),
    ] {
        let rig = Rig::new();
        rig.world.state().release_failure = failure.clone();
        let row = rig.switch(ID, "claude-code").await;
        assert_eq!(row.state, SwitchState::Done, "{failure:?}");
        rig.assert_running_only(&row.destination.unwrap().native_session);
        let calls = rig.world.state().calls.clone();
        let released: Vec<_> = (0..calls.len())
            .filter(|at| calls[*at] == "release_package")
            .collect();
        assert_eq!(released.len(), 1, "{failure:?}");
        assert_eq!(calls[released[0] + 1], "leave", "{failure:?}");
    }
}

/// The destination compares the package's own list with the one we send, and
/// refuses when they differ or when it can't open a part.
#[tokio::test(start_paused = true)]
async fn a_refused_import_stops_before_the_commit_and_the_chat_works_on() {
    for code in ["harness_move_package_invalid", "sealed_part_unreadable"] {
        let rig = Rig::new();
        rig.world.state().import_refusal = Some(code);
        rig.switch(ID, "claude-code").await;
        let detail = rig.assert_stopped_at(FIRST, SwitchStopCode::OwnerRefused);
        assert_eq!(
            (&detail["code"], &detail["call"]),
            (&json!(code), &json!("import"))
        );
        assert!(!rig.made("check"));
        // The abort of the old chat drops the package with the freeze.
        assert!(rig.made("export") && !rig.made("release_package"));
        assert_eq!(rig.world.state().chats.len(), 1);
        // Only the old chat is let go. Nothing was staged at the destination.
        let calls = rig.world.state().calls.clone();
        assert_eq!(calls.iter().filter(|call| *call == "abort").count(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn an_unclassified_import_reply_still_cleans_up_the_staged_chat_after_restart() {
    for (failure, code) in [
        (
            CallFailure::UnreadableReply,
            SwitchStopCode::OwnerReplyUnreadable,
        ),
        (
            CallFailure::OwnerRefused {
                code: "unknown".into(),
                message: "unknown".into(),
            },
            SwitchStopCode::OwnerRefused,
        ),
    ] {
        let rig = Rig::new();
        rig.switch(ID, "claude-code").await;
        let import = rig
            .world
            .state()
            .calls
            .iter()
            .position(|call| call == "import")
            .unwrap();
        let rig = Rig::new();
        rig.world.state().lost_import = Some(failure);
        rig.world.state().stop = Some((import + 2, Stop::BeforeTheOwnerActed));
        rig.switch(ID, "claude-code").await;
        rig.assert_stopped_at(FIRST, code);
        assert!(rig.world.state().stop.is_none());
        assert_eq!(rig.world.state().chats.len(), 1);
    }
}

/// The runner answers every import with a code that this version doesn't know, and
/// can't undo an import either.
#[tokio::test(start_paused = true)]
async fn a_runner_that_always_answers_with_an_unknown_code_leaves_the_old_chat_free() {
    let unknown = || CallFailure::OwnerRefused {
        code: "a_later_code".into(),
        message: "a later rule".into(),
    };
    for failure in [unknown as fn() -> CallFailure, || {
        CallFailure::UnreadableReply
    }] {
        for undone in [true, false] {
            let rig = Rig::new();
            rig.world.state().import_failure = Some(failure);
            rig.world.state().keeps_import = !undone;
            rig.switch(ID, "claude-code").await;
            let row = rig.row(ID);
            assert_eq!(row.state, SwitchState::Aborted, "{:?}", row.app);
            let state = rig.world.state();
            assert!(state
                .chats
                .values()
                .all(|chat| chat.staged || (chat.frozen_by.is_none() && !chat.left)));
            assert_eq!(
                state.calls.iter().filter(|call| *call == "import").count(),
                2
            );
        }
    }
}

/// Only a start of the module, for example after an update, can end such a stop:
/// the person can't write to the Fonso and can't cancel.
#[tokio::test(start_paused = true)]
async fn the_next_start_undoes_a_switch_that_stopped_halfway_through_its_undoing() {
    let rig = Rig::new();
    rig.world.state().import_refusal = Some("harness_move_newest_not_standalone");
    rig.world.state().keeps_frozen = true;
    rig.world.state().may_get_stuck = true;
    rig.switch(ID, "claude-code").await;
    assert_eq!(rig.row(ID).state, SwitchState::Stuck);

    rig.world.state().keeps_frozen = false;
    rig.registry.start_existing().unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    let row = rig.row(ID);
    assert_eq!(row.state, SwitchState::Aborted);
    let stopped = row.app.unwrap().stopped.unwrap();
    assert_eq!(
        stopped.detail.unwrap()["code"],
        "harness_move_newest_not_standalone"
    );
    let state = rig.world.state();
    assert!(state.chats.values().all(|chat| chat.frozen_by.is_none()));
}

/// A driver that dies around a notice starts again and still tells each of them
/// once. `World` refuses a second text under the same key.
#[tokio::test(start_paused = true)]
async fn the_person_and_the_fonso_hear_of_a_switch_that_a_module_ended() {
    let refused = |stop| {
        let rig = Rig::new();
        rig.world.state().import_refusal = Some("sealed_part_unreadable");
        rig.world.state().stop = stop;
        rig
    };
    let rig = refused(None);
    rig.switch(ID, "claude-code").await;
    let calls = rig.world.state().calls.clone();
    let first = calls.iter().position(|call| call == "notice").unwrap() + 1;
    for stop in [
        None,
        Some((first, Stop::BeforeTheOwnerActed)),
        Some((first, Stop::BeforeTheReplyArrived)),
        Some((first + 1, Stop::BeforeTheOwnerActed)),
        Some((first + 1, Stop::BeforeTheReplyArrived)),
    ] {
        let rig = refused(stop);
        rig.switch(ID, "claude-code").await;
        rig.assert_stopped_at(FIRST, SwitchStopCode::OwnerRefused);
        assert!(rig.world.state().stop.is_none());
        let name = rig.store.get_agent_row(HEAD).unwrap().unwrap().name;
        let told = [
            (
                "switch:given_up:alfonso".to_owned(),
                "The person's switch of you to Claude Code was given up before anything moved. You're still on OpenCode 2, so carry on.".to_owned(),
            ),
            (
                "switch:given_up:person".to_owned(),
                format!("{name} stays on OpenCode 2. Third-Party Harnesses refused a step of the change to Claude Code, so nothing moved."),
            ),
        ];
        assert_eq!(rig.world.state().notices, BTreeMap::from(told), "{stop:?}");
        // The app reads the row's progress, which doesn't show the driver's mark.
        assert_eq!(rig.app().progress, None);

        let made = rig.world.state().calls.len();
        rig.registry.start_existing().unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        assert_eq!(rig.world.state().calls.len(), made, "{stop:?}");
    }
}

/// A sealed switch names the new chat itself. A copy to a harness that picks its
/// own name must not be held to that one.
#[tokio::test(start_paused = true)]
async fn the_copy_after_the_fallback_takes_the_name_the_harness_picks() {
    let rig = Rig::new();
    rig.world.state().size = 0;
    let row = rig.switch(ID, "antigravity").await;
    assert_eq!(
        (row.state, row.history),
        (SwitchState::Done, SwitchHistory::Copy)
    );
    assert_eq!(row.destination.unwrap().native_session, "ses_minted_switch");
    let replies = row.app.unwrap().call_replies;
    assert_eq!(replies[&SwitchCall::SummaryReason], json!("copy"));
}

#[tokio::test(start_paused = true)]
async fn the_fonso_learns_that_its_undo_history_stayed_behind() {
    const LEFT: &str = "undo history didn't come along";
    for (target, key) in [("claude-code", "switch:done"), ("broca", "switch:first")] {
        for fails in [false, true] {
            let rig = Rig::new();
            rig.world.state().undo_failure =
                fails.then(|| CallFailure::transport("timeout", "no answer", false));
            let row = rig.switch(ID, target).await;
            assert_eq!(row.state, SwitchState::Done, "{target}");
            let told = rig.world.state().notices[key].clone();
            assert!(told.starts_with("The person moved you to another harness."));
            assert_eq!(told.contains(LEFT), fails, "{target}: {told}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_source_that_cannot_seal_is_thawed_and_copied_once() {
    // A size of 0 makes the source answer that it can't seal the chat.
    let rig = Rig::new();
    rig.world.state().size = 0;
    rig.switch(ID, "claude-code").await;
    let calls = rig.world.state().calls.clone();
    for at in 0..=calls.len() {
        for stop in [Stop::BeforeTheOwnerActed, Stop::BeforeTheReplyArrived] {
            // A copy's freeze has no key to repeat it under, so stop only
            // while the switch is still a sealed one.
            if calls[..at].iter().any(|call| call == "copy_freeze") {
                continue;
            }
            let rig = Rig::new();
            rig.world.state().size = 0;
            rig.world.state().stop = Some((at, stop));
            let row = rig.switch(ID, "claude-code").await;
            assert_eq!(
                (row.state, row.history, row.sealed),
                (SwitchState::Done, SwitchHistory::Copy, None)
            );
            let state = rig.world.state();
            let count = |call| state.calls.iter().filter(|made| *made == call).count();
            assert_eq!((count("copy_freeze"), count("translate")), (1, 1));
            assert_eq!(count("export") + count("leave"), 0);
            state.chats[&row.destination.unwrap().native_session].assert_whole(10);
            drop(state);
            assert_eq!(rig.store.runner_head_sealed_parts(HEAD).unwrap(), None);
        }
    }
}

/// The copy that follows a sealed freeze has a thaw of its own to do.
#[tokio::test(start_paused = true)]
async fn a_cancelled_copy_after_the_fallback_is_thawed_too() {
    let rig = Rig::new();
    rig.world.state().size = 0;
    rig.switch(ID, "claude-code").await;
    let translate = rig
        .world
        .state()
        .calls
        .iter()
        .position(|call| call == "wrap_up")
        .unwrap();
    let rig = Rig::new();
    rig.world.state().size = 0;
    rig.world.state().stop = Some((translate + 1, Stop::BeforeTheOwnerActed));
    rig.open(ID, "claude-code");
    rig.drive(ID, |rig| {
        rig.store
            .cancel_app_runner_head_switch(ID, "cancel", rig.registry.now())
            .unwrap();
    })
    .await;
    rig.assert_stopped_at(FIRST, SwitchStopCode::Cancelled);
    assert!(rig.made("copy_abort"));
}

/// Without a copy to fall back to, the switch stops instead: the chat depends
/// on its parts, its runner says so, or no runner copies to that harness.
#[tokio::test(start_paused = true)]
async fn a_source_that_cannot_seal_stops_the_switch_when_a_copy_is_no_way_out() {
    for case in ["committed parts", "the runner says so", "pi"] {
        let rig = Rig::new();
        if case == "committed parts" {
            rig.switch("earlier", "broca").await;
        }
        let session = rig.binding().native_session;
        if case == "the runner says so" {
            rig.world.state().freeze_refusal = Some(SEALED_HISTORY_UNAVAILABLE);
        } else {
            rig.world.state().size = 0;
        }
        rig.world.state().calls.clear();
        rig.switch(ID, if case == "pi" { "pi" } else { "claude-code" })
            .await;
        let detail = rig.assert_stopped_at(&session, SwitchStopCode::SealedHistoryUnavailable);
        if case == "the runner says so" {
            assert_eq!(detail["code"], SEALED_HISTORY_UNAVAILABLE);
        }
        assert!(rig.made("abort"), "{case}");
        assert!(!rig.made("copy_freeze") && !rig.made("export"), "{case}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_full_disk_is_named_with_both_sizes() {
    let rig = Rig::new();
    rig.world.state().polls = Box::new(|_| {
        Some(SealedFreeze::NoSpace {
            free_bytes: Some(310_000_000),
            needed_bytes: 536_870_912,
        })
    });
    rig.switch(ID, "claude-code").await;
    let detail = rig.assert_stopped_at(FIRST, SwitchStopCode::SealedHistoryUnavailable);
    assert_eq!(detail["free_bytes"], 310_000_000);
    let stopped = rig.row(ID).app.unwrap().stopped.unwrap();
    assert_eq!(
        stopped.message,
        "The move stopped: this computer needs 536.9 MB of free disk space for it and has 310.0 MB free. Nothing moved, and the Fonso stays where it is. Free some space, then try the move again."
    );
    let cause = crate::harness_move::stopped_cause(&stopped);
    assert_eq!(
        serde_json::to_value(cause).unwrap(),
        json!({"code": "switch_not_enough_space", "group": "disk",
            "values": {"needed": 536_870_912, "free": 310_000_000}})
    );
    assert!(rig.made("abort") && !rig.made("export"));
}

#[tokio::test(start_paused = true)]
async fn any_other_refusal_of_the_source_stops_under_its_own_code() {
    let rig = Rig::new();
    rig.world.state().freeze_refusal = Some("harness_move_key_reused");
    rig.switch(ID, "claude-code").await;
    let detail = rig.assert_stopped_at(FIRST, SwitchStopCode::OwnerRefused);
    assert_eq!(detail["code"], "harness_move_key_reused");
}

#[tokio::test(start_paused = true)]
async fn the_start_decides_once_and_a_refusal_touches_nothing() {
    // Nothing depends on parts yet, so a runner that can't seal means a copy.
    let rig = Rig::new();
    rig.world.state().seals = false;
    assert_eq!(
        rig.start(ID, "claude-code").await.unwrap(),
        StartSwitch::Held
    );
    assert_eq!(rig.row(ID).history, SwitchHistory::Copy);
    assert!(rig.held());

    let rig = Rig::new();
    assert_eq!(rig.start(ID, "broca").await.unwrap(), StartSwitch::Sealing);
    assert_eq!(rig.row(ID).history, SwitchHistory::Sealed);
    assert!(!rig.held());
    while rig.row(ID).state == SwitchState::Running {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    assert_eq!(rig.row(ID).state, SwitchState::Done);

    let before = rig.world.state().calls.len();
    for (seals, compaction, refusal) in [
        (false, true, HistoryRefusal::SourceCannotSeal),
        (true, false, HistoryRefusal::CompactionProviderCannotFollow),
    ] {
        rig.world.state().seals = seals;
        rig.world.state().compaction = compaction;
        match rig.start("next", "claude-code").await {
            Err(StartRefusal::History(refused)) => assert_eq!(refused, refusal),
            other => panic!("expected {refusal:?}, got {other:?}"),
        }
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        assert!(rig.store.runner_head_switch("next").unwrap().is_none());
        assert!(!rig.held());
        assert_eq!(rig.world.state().calls.len(), before);
    }
}
