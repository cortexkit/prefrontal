use super::*;
use tokio::sync::oneshot::Sender;

mod code_history;
mod first_view;
mod notices;
mod restart;

type Ack = Sender<CallResult<()>>;
type ViewReply = Sender<CallResult<Answer<(), Refused>>>;

fn move_refusal() -> MoveRun {
    MoveRun::Refused(Refused {
        code: "session_moved".into(),
        message: "the session was already moved".into(),
    })
}

impl Fixture {
    async fn enter_move_memory(&mut self, target: &str) -> (JoinHandle<()>, MoveRequest) {
        let (task, request) = self.enter_code_history(target).await;
        self.finish_code_history().await;
        (task, request)
    }

    async fn enter_code_history(&mut self, target: &str) -> (JoinHandle<()>, MoveRequest) {
        let task = self.start(target);
        self.freeze(Ok(Freeze::Frozen)).await;
        self.anchor().await;
        self.translate(target).await;
        if target == "broca" {
            let Call::Import(_, reply) = self.call().await else {
                panic!("expected import")
            };
            assert!(reply.send(Ok(Answer::Accepted(list()))).is_ok());
        }
        let Call::Check(request, reply) = self.call().await else {
            panic!("expected check")
        };
        assert!(reply.send(Ok(MoveCheck::Ok)).is_ok());
        (task, request)
    }

    pub(super) async fn finish_code_history(&mut self) {
        let Call::CopySession(_, reply) = self.call().await else {
            panic!("expected AFT to copy code history")
        };
        assert!(reply.send(Ok(code_history::copied(false))).is_ok());
    }

    async fn move_run(&mut self, expected: &MoveRequest) -> Sender<CallResult<MoveRun>> {
        let Call::Run(request, reply) = self.call().await else {
            panic!("expected run")
        };
        assert_eq!(&request, expected);
        assert!(self.app().attempted_calls.contains(&SwitchCall::MoveRun));
        reply
    }

    async fn view(&mut self, expected: &MoveRequest) -> ViewReply {
        let Call::View(session, request, reply) = self.call().await else {
            panic!("expected view install")
        };
        assert_eq!(session, expected.destination.session);
        assert_eq!(request.view, json!({"moved": true}));
        assert_eq!(request.tag_checkpoint, json!({"floor": 42}));
        assert!(self
            .app()
            .attempted_calls
            .contains(&SwitchCall::InstallView));
        reply
    }

    async fn commit(&mut self) -> Ack {
        let Call::Commit(reply) = self.call().await else {
            panic!("expected the Thalamus start port")
        };
        reply
    }

    fn apply_thalamus_commit(&self) {
        let mut destination = self.row().destination.unwrap();
        if destination.plan_identity.is_empty() {
            destination.plan_identity = "thalamus-plan".into();
            destination.plan = json!({"items": []});
            assert!(self
                .store
                .pin_runner_head_switch_plan(ID, &destination)
                .unwrap());
        }
        if self.row().host_start_reply.is_none() {
            assert!(self.store.authorize_runner_head_switch_start(ID).unwrap());
            assert!(self
                .store
                .record_runner_head_switch_host_start(ID, &json!({"started": true}), self.now())
                .unwrap());
        }
        assert!(self
            .store
            .confirm_runner_head_switch_adopted(ID, self.now())
            .unwrap());
        self.assert_before_finish();
        assert!(self
            .store
            .finish_runner_head_switch(ID, self.now())
            .unwrap());
    }

    fn assert_before_finish(&self) {
        assert!(self.held());
        assert_eq!(self.live_binding(), ("thalamus-harness".into(), OLD.into()));
        assert_eq!(self.residence_epoch(), self.row().source_epoch + 1);
    }

    fn assert_finished(&self, runner: &str) {
        let row = self.row();
        assert_eq!(row.state, SwitchState::Done);
        assert_eq!(self.residence_epoch(), row.source_epoch + 1);
        assert_eq!(
            self.live_binding(),
            (runner.into(), row.destination.unwrap().native_session)
        );
        assert!(!self.held());
        assert_eq!(self.app().steps[&SwitchStep::Start], SwitchStepState::Done);
    }

    fn residence_epoch(&self) -> i64 {
        self.store
            .get_agent_row(HEAD)
            .unwrap()
            .unwrap()
            .residence
            .unwrap()
            .epoch
    }

    fn live_binding(&self) -> (String, String) {
        let mut q = self
            .conn
            .prepare(
                "SELECT runner_module,native_session FROM runner_head_binding WHERE agent_id=?1",
            )
            .unwrap();
        let bindings: Vec<_> = q
            .query_map([HEAD], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(bindings.len(), 1);
        bindings.into_iter().next().unwrap()
    }

    fn try_again(&self, target: &str) -> i64 {
        assert_eq!(
            self.start_row("try-again", target),
            StartSwitch::AlreadyHeld(ID.into())
        );
        let deadline = self.app().retry_deadline_ms.unwrap();
        assert_eq!(deadline, self.now() + 3_600_000);
        self.registry.signal(ID);
        deadline
    }

    async fn person(&mut self, episode: i64) -> Ack {
        let Call::PersonNotice(key, _, reply) = self.call().await else {
            panic!("expected person notice {episode}")
        };
        assert_eq!(key, format!("switch:stuck:{episode}"));
        reply
    }

    async fn alfonso(&mut self) -> Ack {
        let Call::AlfonsoNotice(key, reply) = self.call().await else {
            panic!("expected Alfonso notice")
        };
        assert_eq!(key, "switch:done");
        reply
    }
}

fn moved(source_advanced: bool) -> MoveRun {
    MoveRun::Done {
        view: json!({"moved": true}),
        tag_checkpoint: json!({"floor": 42}),
        source_advanced,
    }
}

#[tokio::test(start_paused = true)]
async fn run_honors_running_hint_and_repeats_both_incomplete_answers_and_not_checked() {
    let mut f = Fixture::new();
    let (task, request) = f.enter_move_memory("claude-code").await;
    let first = f.move_run(&request).await;
    assert!(first
        .send(Ok(MoveRun::Running {
            retry_after_ms: 750
        }))
        .is_ok());
    tokio::task::yield_now().await;
    advance(749).await;
    f.no_call();
    advance(1).await;
    for (rerun, delay) in [(true, 5_000), (false, 10_000)] {
        assert!(f
            .move_run(&request)
            .await
            .send(Ok(MoveRun::Incomplete { rerun }))
            .is_ok());
        tokio::task::yield_now().await;
        advance(delay - 1).await;
        f.no_call();
        advance(1).await;
    }
    assert!(f
        .move_run(&request)
        .await
        .send(Ok(MoveRun::NotChecked))
        .is_ok());
    let Call::Check(recheck, reply) = f.call().await else {
        panic!("expected a recheck")
    };
    assert_eq!(recheck, request);
    assert!(f.app().recheck);
    assert!(reply.send(Ok(MoveCheck::Ok)).is_ok());
    let run = f.move_run(&request).await;
    assert!(!f.app().recheck);
    assert!(run.send(Ok(moved(false))).is_ok());
    assert!(f
        .view(&request)
        .await
        .send(Ok(Answer::Accepted(())))
        .is_ok());
    let commit = f.commit().await;
    f.apply_thalamus_commit();
    assert!(commit.send(Ok(())).is_ok());
    assert!(f.alfonso().await.send(Ok(())).is_ok());
    done(task).await;
    f.assert_finished("thalamus-harness");
}

#[tokio::test(start_paused = true)]
async fn move_run_busy_and_chat_held_retry_identically_without_sticking() {
    let mut f = Fixture::new();
    let (task, request) = f.enter_move_memory("claude-code").await;
    for (answer, delay) in [(MoveRun::Busy, 5_000), (MoveRun::ChatHeld, 10_000)] {
        assert!(f.move_run(&request).await.send(Ok(answer)).is_ok());
        tokio::task::yield_now().await;
        advance(delay - 1).await;
        f.no_call();
        assert_eq!(f.row().state, SwitchState::Running);
        assert_eq!(f.app().stuck_episode, 0);
        assert!(!f.app().recheck);
        assert!(f.held() && f.row().scope_staged);
        advance(1).await;
    }
    assert!(f.move_run(&request).await.send(Ok(moved(false))).is_ok());
    assert!(f
        .view(&request)
        .await
        .send(Ok(Answer::Accepted(())))
        .is_ok());
    let commit = f.commit().await;
    f.apply_thalamus_commit();
    assert!(commit.send(Ok(())).is_ok());
    assert!(f.alfonso().await.send(Ok(())).is_ok());
    done(task).await;
    f.assert_finished("thalamus-harness");
}

#[tokio::test(start_paused = true)]
async fn move_check_busy_retries_without_aborting_before_or_sticking_after_the_point() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    f.translate("claude-code").await;
    let Call::Check(request, first) = f.call().await else {
        panic!("expected initial check")
    };
    assert!(first.send(Ok(MoveCheck::Busy)).is_ok());
    tokio::task::yield_now().await;
    advance(4_999).await;
    f.no_call();
    assert!(f.app().abort.is_none());
    assert!(f.app().point_of_no_return_at_ms.is_none());
    advance(1).await;
    let Call::Check(replay, reply) = f.call().await else {
        panic!("expected check retry")
    };
    assert_eq!(replay, request);
    assert!(reply.send(Ok(MoveCheck::Ok)).is_ok());
    f.finish_code_history().await;

    assert!(f
        .move_run(&request)
        .await
        .send(Ok(MoveRun::NotChecked))
        .is_ok());
    let Call::Check(recheck, reply) = f.call().await else {
        panic!("expected post-point recheck")
    };
    assert_eq!(recheck, request);
    assert!(reply.send(Ok(MoveCheck::Busy)).is_ok());
    tokio::task::yield_now().await;
    advance(4_999).await;
    f.no_call();
    assert_eq!(f.row().state, SwitchState::Running);
    assert!(f.app().recheck);
    assert_eq!(f.app().stuck_episode, 0);
    advance(1).await;
    let Call::Check(replay, reply) = f.call().await else {
        panic!("expected busy recheck retry")
    };
    assert_eq!(replay, request);
    assert!(reply.send(Ok(MoveCheck::Ok)).is_ok());
    assert!(f.move_run(&request).await.send(Ok(moved(false))).is_ok());
    assert!(f
        .view(&request)
        .await
        .send(Ok(Answer::Accepted(())))
        .is_ok());
    let commit = f.commit().await;
    f.apply_thalamus_commit();
    assert!(commit.send(Ok(())).is_ok());
    assert!(f.alfonso().await.send(Ok(())).is_ok());
    done(task).await;
    f.assert_finished("thalamus-harness");
}

#[tokio::test(start_paused = true)]
async fn all_three_postpoint_steps_back_off_and_expire_at_the_stored_deadline() {
    for step in [
        SwitchStep::MoveMemory,
        SwitchStep::FirstView,
        SwitchStep::Start,
    ] {
        let mut f = Fixture::new();
        let (task, request) = f.enter_move_memory("claude-code").await;
        if step != SwitchStep::MoveMemory {
            assert!(f.move_run(&request).await.send(Ok(moved(false))).is_ok());
        }
        if step == SwitchStep::Start {
            assert!(f
                .view(&request)
                .await
                .send(Ok(Answer::Accepted(())))
                .is_ok());
        }
        // The start asks a harness that is still coming up more often.
        let delays: [u64; 8] = if step == SwitchStep::Start {
            [2_000, 4_000, 8_000, 16_000, 32_000, 60_000, 60_000, 60_000]
        } else {
            [
                5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000,
            ]
        };
        for delay in delays {
            fail_step(&mut f, step, &request).await;
            tokio::task::yield_now().await;
            assert_eq!(f.app().steps[&step], SwitchStepState::Running);
            assert!(f.held() && f.row().scope_staged);
            advance(delay - 1).await;
            f.no_call();
            advance(1).await;
        }
        let pending = f.call().await;
        let deadline = f.app().retry_deadline_ms.unwrap();
        advance((deadline - f.now() - 1) as u64).await;
        assert_eq!(f.row().state, SwitchState::Running);
        advance(2).await;
        assert!(f.person(1).await.send(Ok(())).is_ok());
        done(task).await;
        drop(pending);
        assert_eq!(f.app().stopped.unwrap().code, SwitchStopCode::TimedOut);
        assert_eq!(f.app().step, step);
        assert_eq!(f.app().steps[&step], SwitchStepState::Failed);
        assert!(f.held() && f.row().scope_staged);
        assert_eq!(f.app().retry_deadline_ms, Some(deadline));

        advance(3_600_000).await;
        let mut resumed_deadline = f.try_again("claude-code");
        fail_step(&mut f, step, &request).await;
        tokio::task::yield_now().await;
        advance(5_000).await;
        if step == SwitchStep::MoveMemory {
            assert!(f.move_run(&request).await.send(Ok(moved(false))).is_ok());
            // The memory moved after 5 seconds, and the steps after it have a new hour.
            resumed_deadline += 5_000;
        }
        if step != SwitchStep::Start {
            assert!(f
                .view(&request)
                .await
                .send(Ok(Answer::Accepted(())))
                .is_ok());
        }
        let commit = f.commit().await;
        f.apply_thalamus_commit();
        assert!(commit.send(Ok(())).is_ok());
        assert!(f.alfonso().await.send(Ok(())).is_ok());
        tokio::task::yield_now().await;
        assert_eq!(f.app().retry_deadline_ms, Some(resumed_deadline));
        f.assert_finished("thalamus-harness");
    }
}

async fn fail_step(f: &mut Fixture, step: SwitchStep, request: &MoveRequest) {
    match step {
        SwitchStep::MoveMemory => assert!(f
            .move_run(request)
            .await
            .send(Err(transport_lost()))
            .is_ok()),
        SwitchStep::FirstView => assert!(f.view(request).await.send(Err(transport_lost())).is_ok()),
        SwitchStep::Start => assert!(f.commit().await.send(Err(transport_lost())).is_ok()),
        _ => unreachable!(),
    }
}
