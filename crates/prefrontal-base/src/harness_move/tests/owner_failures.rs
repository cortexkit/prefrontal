use prefrontal_core_store::runner_session_release::reason;

use super::*;

fn refusal() -> CallFailure {
    CallFailure::OwnerRefused {
        code: "future_owner_error".into(),
        message: "owner's explanation".into(),
    }
}

fn refuse<T>(reply: tokio::sync::oneshot::Sender<CallResult<T>>) {
    assert!(reply.send(Err(refusal())).is_ok());
}

#[tokio::test(start_paused = true)]
async fn prepoint_owner_refusals_stop_without_replaying_the_refused_call() {
    use SwitchCall::*;
    for (call, module) in [
        (Freeze, "thalamus-harness"),
        (WrapUpStart, "magic-context"),
        (SummarizerWatch, "magic-context"),
        (SummarizerRead, "magic-context"),
        (Translate, "thalamus-harness"),
        (Import, "broca"),
        (Check, "magic-context"),
    ] {
        let mut f = Fixture::new();
        let target = if call == Import {
            "broca"
        } else {
            "claude-code"
        };
        let task = f.start(target);
        f.freeze(if call == Freeze {
            Err(refusal())
        } else {
            Ok(super::Freeze::Frozen)
        })
        .await;
        match call {
            Freeze => {}
            WrapUpStart => {
                let Call::Wrap(reply) = f.call().await else {
                    panic!("wrapup.start")
                };
                refuse(reply);
            }
            SummarizerRead | SummarizerWatch => {
                f.wrap(super::WrapUpStart::Scheduled { total_messages: 1 })
                    .await;
                let Call::Watch(watch) = f.call().await else {
                    panic!("summarizer.watch")
                };
                if call == SummarizerWatch {
                    refuse(watch);
                } else {
                    assert!(watch.send(Ok(Box::new(QuietWatch))).is_ok());
                    let Call::Read(read) = f.call().await else {
                        panic!("summarizer.read")
                    };
                    refuse(read);
                }
            }
            Translate | Import | Check => {
                f.anchor().await;
                if call == Translate {
                    let Call::Translate(_, reply) = f.call().await else {
                        panic!("translate")
                    };
                    refuse(reply);
                } else {
                    f.translate(target).await;
                    if call == Import {
                        let Call::Import(_, reply) = f.call().await else {
                            panic!("import")
                        };
                        refuse(reply);
                        let Call::Release(_, reply) = f.call().await else {
                            panic!("release")
                        };
                        assert!(reply.send(Ok(Answer::Accepted(Release::Absent))).is_ok());
                    } else {
                        refuse(f.check(target).await);
                    }
                }
            }
            _ => unreachable!(),
        }
        f.confirm_abort().await;
        f.given_up_notices().await;
        done(task).await;
        assert_eq!(f.row().state, SwitchState::Aborted, "{call:?}");
        assert!(!f.held(), "{call:?}");
        f.no_call();
        assert_refusal(&f, call, module);
    }
}

fn assert_refusal(f: &Fixture, call: SwitchCall, module: &str) {
    let stopped = f.app().stopped.unwrap();
    assert_eq!(stopped.code, SwitchStopCode::OwnerRefused, "{call:?}");
    assert_eq!(
        stopped.detail.unwrap(),
        json!({
            "module": module, "call": call, "code": "future_owner_error", "message": "owner's explanation",
        })
    );
}

/// Model Runner refused a chat's import and then its deletion too, and the Fonso
/// stayed paused although nothing had moved.
#[tokio::test(start_paused = true)]
async fn an_undo_goes_on_when_the_new_chat_cannot_be_deleted() {
    for answer in [
        Err(refusal()),
        Err(transport_lost()),
        Err(CallFailure::UnreadableReply),
        Ok(Answer::Refused(Refused {
            code: "busy".into(),
            message: "not now".into(),
        })),
    ] {
        let mut f = Fixture::new();
        let task = f.start("broca");
        f.freeze(Ok(Freeze::Frozen)).await;
        f.anchor().await;
        f.translate("broca").await;
        let Call::Import(request, reply) = f.call().await else {
            panic!("import")
        };
        refuse(reply);
        let Call::Release(_, reply) = f.call().await else {
            panic!("release")
        };
        assert!(reply.send(answer).is_ok());
        f.confirm_abort().await;
        f.given_up_notices().await;
        done(task).await;
        assert_eq!(f.row().state, SwitchState::Aborted);
        assert!(!f.held());
        f.no_call();
        assert_refusal(&f, SwitchCall::Import, "broca");
        assert_eq!(
            f.app().stopped.unwrap().message,
            "Model Runner refused a step of the move, so nothing moved. The Fonso goes on where it was."
        );
        let left = f.store.list_runner_session_releases().unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].session_id, request.destination.session);
        assert_eq!(left[0].placement.module, "broca");
        assert_eq!(left[0].reason, reason::UNUSED_DESTINATION);
        assert_eq!(left[0].finished_at_ms, None);
    }
}

#[tokio::test(start_paused = true)]
async fn owner_refusals_during_abort_and_after_cutover_hold_and_notify() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Err(refusal())).await;
    let Call::Abort(abort) = f.call().await else {
        panic!("abort")
    };
    refuse(abort);
    let Call::PersonNotice(_, _, ack) = f.call().await else {
        panic!("stuck notice")
    };
    assert!(ack.send(Ok(())).is_ok());
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Stuck);
    assert!(f.held());
    assert_refusal(&f, SwitchCall::AbortSource, "thalamus-harness");
    assert_eq!(
        f.app().stopped.unwrap().message,
        "Third-Party Harnesses refused a step of the move, so the move couldn't finish."
    );
    let abort = f.app().abort.unwrap();
    assert_eq!(abort.reason.detail.unwrap()["call"], "freeze");

    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    f.translate("claude-code").await;
    assert!(f.check("claude-code").await.send(Ok(MoveCheck::Ok)).is_ok());
    f.finish_code_history().await;
    let Call::Run(_, run) = f.call().await else {
        panic!("move.run")
    };
    refuse(run);
    let Call::PersonNotice(_, _, ack) = f.call().await else {
        panic!("stuck notice")
    };
    assert!(ack.send(Ok(())).is_ok());
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Stuck);
    assert!(f.held());
    assert_refusal(&f, SwitchCall::MoveRun, "magic-context");
}

#[tokio::test(start_paused = true)]
async fn route_open_refusal_logs_each_minute_and_rolls_back_after_ten_minutes() {
    let log = crate::log_capture::LogCapture::default();
    let _guard = tracing::subscriber::set_default(log.clone());
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    let started = tokio::time::Instant::now();
    for second in [0_u64, 5, 15, 35, 75, 155, 315] {
        advance((second * 1000).saturating_sub(started.elapsed().as_millis() as u64)).await;
        let Call::Freeze(reply) = f.call().await else {
            panic!("freeze at {second}s")
        };
        assert!(reply
            .send(Err(CallFailure::route_refused(
                "route_unavailable".into(),
                format!("certificate rejected at {second}s")
            )))
            .is_ok());
        tokio::task::yield_now().await;
        assert_eq!(f.row().state, SwitchState::Running);
        let cause = &f.app().progress.unwrap()["owner_transport"];
        assert_eq!(cause["call"], "freeze");
        assert_eq!(cause["owner_code"], "route_unavailable");
        assert_eq!(
            cause["message"],
            format!("certificate rejected at {second}s")
        );
    }
    advance(284_999).await;
    assert_eq!(f.row().state, SwitchState::Running);
    f.no_call();
    advance(1).await;
    f.given_up_notices().await;
    done(task).await;
    f.no_call();
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert!(!f.held());
    let stopped = f.app().stopped.unwrap();
    assert_eq!(stopped.code, SwitchStopCode::OwnerUnreachable);
    assert_eq!(
        stopped.message,
        "Third-Party Harnesses didn't answer for ten minutes, so nothing moved. The Fonso goes on where it was."
    );
    assert_eq!(
        stopped.detail.unwrap(),
        json!({
            "module":"thalamus-harness", "call":"freeze", "code":"route_open_refused",
            "owner_code":"route_unavailable", "message":"certificate rejected at 315s",
        })
    );
    let seen: Vec<_> = log
        .entries()
        .into_iter()
        .filter_map(|(level, fields)| {
            (level == tracing::Level::WARN
                && fields.contains("harness switch owner transport failure"))
            .then_some(fields)
        })
        .collect();
    assert_eq!(seen.len(), 4, "{seen:?}");
    for (warning, second) in seen.iter().zip([0, 75, 155, 315]) {
        assert!(
            warning.contains("switch_id=\"switch\"")
                && warning.contains("call=\"freeze\"")
                && warning.contains("route_unavailable")
                && warning.contains(&format!("certificate rejected at {second}s")),
            "{warning}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn later_route_refusals_do_not_erase_a_lost_freeze_reply() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Err(transport_lost())).await;
    for delay in [5, 10, 20, 40, 80, 160] {
        advance(delay * 1000).await;
        f.freeze(Err(CallFailure::route_refused(
            "route_unavailable".into(),
            "not open".into(),
        )))
        .await;
    }
    advance(285_000).await;
    assert!(f.held());
    assert_eq!(
        f.app().stopped.unwrap().code,
        SwitchStopCode::OwnerUnreachable
    );
    f.freeze(Ok(Freeze::Frozen)).await;
    f.confirm_abort().await;
    f.given_up_notices().await;
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert!(!f.held());
}
