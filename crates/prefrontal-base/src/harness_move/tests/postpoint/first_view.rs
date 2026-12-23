use super::*;

impl Fixture {
    async fn stop_with_view_rejected(&mut self) -> MoveRequest {
        let (task, request) = self.enter_move_memory("claude-code").await;
        assert!(self.move_run(&request).await.send(Ok(moved(false))).is_ok());
        assert!(self
            .view(&request)
            .await
            .send(Ok(Answer::Refused(Refused {
                code: "tag_checkpoint_mismatch".into(),
                message: "the checkpoint differs".into(),
            })))
            .is_ok());
        assert!(self.person(1).await.send(Ok(())).is_ok());
        done(task).await;
        assert_eq!(self.row().state, SwitchState::Stuck);
        let app = self.app();
        assert_eq!(app.stopped.unwrap().code, SwitchStopCode::ViewRejected);
        assert_eq!(app.steps[&SwitchStep::FirstView], SwitchStepState::Failed);
        assert!(self.held() && self.row().scope_staged);
        request
    }
}

#[tokio::test(start_paused = true)]
async fn view_rejected_retry_reasks_for_view_before_start() {
    let mut f = Fixture::new();
    let request = f.stop_with_view_rejected().await;
    let stopped = f.app().stopped.unwrap();
    assert_eq!(
        f.start_row("try-again", "claude-code"),
        StartSwitch::AlreadyHeld(ID.into())
    );
    let task = f.registry.spawn_or_signal(ID).unwrap();
    let run = f.move_run(&request).await;
    assert_eq!(f.app().step, SwitchStep::FirstView);
    assert_eq!(f.app().stopped.unwrap().detail, stopped.detail);

    let corrected = MoveRun::Done {
        view: json!({"moved": true}),
        tag_checkpoint: json!({"floor": 43}),
        source_advanced: false,
    };
    let stored = serde_json::to_value(&corrected).unwrap();
    assert!(run.send(Ok(corrected)).is_ok());
    let Call::View(session, install, reply) = f.call().await else {
        panic!("expected the refreshed view to be installed before start");
    };
    assert_eq!(session, request.destination.session);
    assert_eq!(install.view, json!({"moved": true}));
    assert_eq!(install.tag_checkpoint, json!({"floor": 43}));
    assert_eq!(f.app().call_replies[&SwitchCall::MoveRun], stored);
    assert_eq!(f.app().stopped.unwrap().detail, stopped.detail);

    crash(task).await;
    assert!(reply.is_closed());
    let task = f.registry.spawn_or_signal(ID).unwrap();
    let Call::View(session, replay, reply) = f.call().await else {
        panic!("expected to replay install_view without asking Magic Context again");
    };
    assert_eq!(session, request.destination.session);
    assert_eq!(replay.view, install.view);
    assert_eq!(replay.tag_checkpoint, install.tag_checkpoint);
    assert!(reply.send(Ok(Answer::Accepted(()))).is_ok());

    let commit = f.commit().await;
    assert!(f.app().stopped.is_none());
    assert_eq!(f.app().steps[&SwitchStep::FirstView], SwitchStepState::Done);
    f.apply_thalamus_commit();
    assert!(commit.send(Ok(())).is_ok());
    assert!(f.alfonso().await.send(Ok(())).is_ok());
    done(task).await;
    f.assert_finished("thalamus-harness");
}

#[tokio::test(start_paused = true)]
async fn first_view_uses_stored_move_run_without_asking_again() {
    let mut f = Fixture::new();
    let (task, request) = f.enter_move_memory("claude-code").await;
    assert!(f.move_run(&request).await.send(Ok(moved(false))).is_ok());
    let view = f.view(&request).await;
    assert!(view.send(Ok(Answer::Accepted(()))).is_ok());
    let commit = f.commit().await;
    f.apply_thalamus_commit();
    assert!(commit.send(Ok(())).is_ok());
    assert!(f.alfonso().await.send(Ok(())).is_ok());
    done(task).await;
    f.assert_finished("thalamus-harness");
}

#[tokio::test(start_paused = true)]
async fn refused_move_run_on_view_retry_stops_without_installing_stale_view() {
    let mut f = Fixture::new();
    let request = f.stop_with_view_rejected().await;
    f.try_again("claude-code");
    assert!(f
        .move_run(&request)
        .await
        .send(Ok(MoveRun::Refused(Refused {
            code: "list_gone".into(),
            message: "the move list is no longer served".into(),
        })))
        .is_ok());
    assert!(f.person(2).await.send(Ok(())).is_ok());
    assert_eq!(f.row().state, SwitchState::Stuck);
    let app = f.app();
    assert_eq!(app.step, SwitchStep::FirstView);
    assert_eq!(app.steps[&SwitchStep::FirstView], SwitchStepState::Failed);
    let stopped = app.stopped.unwrap();
    assert_eq!(stopped.code, SwitchStopCode::MoveFailed);
    assert_eq!(
        stopped.detail,
        Some(
            json!({"module":"magic-context", "call":"move_run", "code":"list_gone",
                    "message":"the move list is no longer served"})
        )
    );
    assert!(f.held() && f.row().scope_staged);
    f.no_call();
}
