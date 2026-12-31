use std::time::Duration;

use prefrontal_core_store::runner_head::switch_harness::{
    app::{SwitchCall, SwitchState, SwitchStep},
    StartSwitch, SwitchHistory,
};
use serde_json::json;

use super::super::{crash, list, Answer, Call, Fixture, Freeze, Release};
use super::{
    path::ID,
    world::{model, Rig, Stop, FIRST, HEAD},
};

#[tokio::test(start_paused = true)]
async fn startup_undoes_or_finishes_an_old_copy_at_each_thalamus_step() {
    use SwitchStep::*;

    for (n, (step, call)) in [
        (Hold, "copy_freeze"),
        (WrapUp, "wrap_up"),
        (Translate, "translate"),
        (Check, "check"),
        (CodeHistory, "code_history"),
        (MoveMemory, "move_run"),
        (FirstView, "copy_view"),
        (Start, "commit"),
    ]
    .into_iter()
    .enumerate()
    {
        let rig = Rig::new();
        assert_eq!(
            rig.store
                .start_app_runner_head_switch(
                    ID,
                    HEAD,
                    Some(&rig.binding()),
                    "claude-code",
                    &model(),
                    rig.registry.now(),
                )
                .unwrap(),
            StartSwitch::Held,
        );
        rig.world.state().stop = Some((n + 1, Stop::BeforeTheOwnerActed));
        assert!(rig.drive_to_stop(ID).await);
        assert_eq!(rig.world.state().calls.last().unwrap(), call);
        let app = rig.app();
        assert_eq!(app.step, step);
        let past_point = matches!(step, CodeHistory | MoveMemory | FirstView | Start);
        assert_eq!(app.point_of_no_return_at_ms.is_some(), past_point);
        assert!(rig.held());

        // The driver didn't get the translate answer before shutdown. The
        // updated runner no longer implements that operation at all.
        rig.world.state().translates = false;
        if step == Start {
            tokio::time::advance(Duration::from_secs(3601)).await;
            assert!(app.retry_deadline_ms.unwrap() < rig.registry.now());
        }
        rig.registry.start_existing().unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while rig.held() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the delivery hold remained at {step:?}"));

        let row = rig.row(ID);
        assert_eq!(row.history, SwitchHistory::Copy);
        if past_point {
            assert_eq!(row.state, SwitchState::Done, "{step:?}");
            assert_ne!(rig.binding().native_session, FIRST);
            rig.assert_running_only(&rig.binding().native_session);
        } else {
            assert_eq!(row.state, SwitchState::Aborted, "{step:?}");
            rig.assert_running_only(FIRST);
            assert!(!rig.made("move_run"), "{step:?}");
            if step == Translate {
                assert_eq!(
                    rig.app().call_replies[&SwitchCall::Translate],
                    json!({"Refused": "InvalidParams"}),
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn startup_undoes_an_old_copy_at_import_after_settling_its_lost_reply() {
    let mut f = Fixture::new();
    let task = f.start("broca");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    f.translate("broca").await;
    let Call::Import(import, lost) = f.call().await else {
        panic!("expected import before the upgrade")
    };
    assert_eq!(f.app().step, SwitchStep::Import);
    crash(task).await;
    assert!(lost.is_closed());

    f.registry.start_existing().unwrap();
    let Call::Import(retry, reply) = f.call().await else {
        panic!("the undo overtook the unanswered import")
    };
    assert_eq!(retry, import);
    assert!(reply.send(Ok(Answer::Accepted(list()))).is_ok());
    let Call::Release(destination, reply) = f.call().await else {
        panic!("startup didn't release the imported chat")
    };
    assert_eq!(destination, import.destination);
    assert!(reply.send(Ok(Answer::Accepted(Release::Deleted))).is_ok());
    f.confirm_abort().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while f.held() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("startup completed the undo");
    assert_eq!(f.row().state, SwitchState::Aborted);
    f.no_call();
}
