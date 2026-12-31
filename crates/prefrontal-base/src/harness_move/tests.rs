use std::{sync::Arc, time::Duration};

use prefrontal_core_store::{
    dev_descriptor,
    inbox::ReceiptOutcome,
    open_migrated_for_tests,
    runner_head::{
        switch_harness::{app::*, HarnessSwitch, StartSwitch},
        RunnerHeadBinding,
    },
    AlfonsoCoreStore,
};
use prefrontal_test_support::ScratchDir;
use serde_json::json;
use tokio::{sync::mpsc, task::JoinHandle};

use super::{ports::*, DriverRegistry};
use crate::inbox::runner_head::RunnerHeadAdapter;

mod check_stall;
mod fake;
mod held_sends;
mod hold_limit;
mod owner_failures;
mod postpoint;
mod sealed;
mod wrap_up_retry;
mod wrap_up_stall;
use fake::{Call, Fake, QuietWatch};
use held_sends::Sends;

const ID: &str = "switch";
const HEAD: &str = "harness-head";
const OLD: &str = "ses_old_chat";
const NEW: &str = "ses_new_chat";

struct Fixture {
    _scratch: ScratchDir,
    conn: rusqlite::Connection,
    store: Arc<AlfonsoCoreStore>,
    source: RunnerHeadBinding,
    registry: DriverRegistry,
    calls: mpsc::UnboundedReceiver<Call>,
    sends: Arc<Sends>,
    adapter: RunnerHeadAdapter,
}

impl Fixture {
    fn new() -> Self {
        let scratch = ScratchDir::new("harness-move-driver");
        let path = scratch.join("store.db");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "harness-move-driver",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        store
            .register_inbox_test_head(HEAD, "opencode2", OLD)
            .unwrap();
        let source = RunnerHeadBinding {
            agent_id: HEAD.into(),
            runner_module: "thalamus-harness".into(),
            harness: "opencode2".into(),
            native_session: OLD.into(),
            project_root: "/project".into(),
            model: model(),
            plan: json!({"items": []}),
            plan_identity: "source-plan".into(),
            host_started_at_ms: Some(1),
            adopted_at_ms: Some(1),
        };
        store.record_runner_head_plan(&source, 1).unwrap();
        assert!(store
            .mark_runner_head_host_started(HEAD, "source-plan", 1)
            .unwrap());
        assert!(store
            .mark_runner_head_adopted(HEAD, "source-plan", 1)
            .unwrap());
        let conn = rusqlite::Connection::open(path).unwrap();
        let (sender, calls) = mpsc::unbounded_channel();
        let owner = Arc::new(Fake(sender));
        let sends = Sends::new(store.clone(), Arc::default());
        let adapter = RunnerHeadAdapter::new(store.clone(), sends.clone());
        let registry = DriverRegistry::new(
            store.clone(),
            owner.clone(),
            owner.clone(),
            owner.clone(),
            owner.clone(),
            owner.clone(),
            owner,
            Arc::new(adapter.clone()),
        );
        Self {
            _scratch: scratch,
            conn,
            store,
            source,
            registry,
            calls,
            sends,
            adapter,
        }
    }

    fn now(&self) -> i64 {
        self.registry.now()
    }

    fn start_row(&self, id: &str, harness: &str) -> StartSwitch {
        self.store
            .start_app_runner_head_switch(
                id,
                HEAD,
                Some(&self.source),
                harness,
                &model(),
                self.now(),
            )
            .unwrap()
    }

    fn start(&self, harness: &str) -> JoinHandle<()> {
        assert_eq!(self.start_row(ID, harness), StartSwitch::Held);
        self.registry.spawn_or_signal(ID).unwrap()
    }

    fn row(&self) -> HarnessSwitch {
        self.store.app_runner_head_switch(ID).unwrap().unwrap()
    }

    fn app(&self) -> AppSwitchProgress {
        self.row().app.unwrap()
    }

    fn held(&self) -> bool {
        self.conn.query_row("SELECT EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE layer='move_hold' AND agent_id=?1)", [HEAD], |r| r.get(0)).unwrap()
    }

    fn cancel(&self) -> AppSwitchCancel {
        let result = self
            .store
            .cancel_app_runner_head_switch(ID, "cancel", self.now())
            .unwrap();
        self.registry.signal(ID);
        result
    }

    async fn call(&mut self) -> Call {
        tokio::time::timeout(Duration::from_secs(10), self.calls.recv())
            .await
            .expect("next owner call")
            .unwrap()
    }

    fn no_call(&mut self) {
        assert!(matches!(
            self.calls.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    fn in_flight_send(&self) {
        let epoch = self
            .store
            .get_agent_row(HEAD)
            .unwrap()
            .unwrap()
            .residence
            .unwrap()
            .epoch;
        self.conn.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms,sending_at_ms)
            VALUES('inbox-fixture','send','head',?1,'wake','runner','{}',?2,'single','sending',1,1)", rusqlite::params![HEAD, epoch]).unwrap();
    }

    fn land_send(&self) {
        self.store
            .inbox_receipt("inbox-fixture", &ReceiptOutcome::Landed, self.now())
            .unwrap();
    }
}

fn model() -> serde_json::Value {
    json!({"provider":"anthropic","model":"test"})
}

fn transport_lost() -> CallFailure {
    CallFailure::transport("closed", "owner connection closed", false)
}

fn list() -> MoveList {
    MoveList {
        id: "list".into(),
        messages: 2,
        bytes: 42,
        sha256: "checksum".into(),
    }
}

async fn done(task: JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("driver stops")
        .unwrap();
}

async fn advance(ms: u64) {
    tokio::time::advance(Duration::from_millis(ms)).await;
    tokio::task::yield_now().await;
}

impl Fixture {
    async fn freeze(&mut self, answer: CallResult<Freeze>) {
        let Call::Freeze(reply) = self.call().await else {
            panic!("expected freeze")
        };
        assert!(reply.send(answer).is_ok());
        tokio::task::yield_now().await;
    }

    async fn wrap(&mut self, outcome: WrapUpStart) {
        let Call::Wrap(reply) = self.call().await else {
            panic!("expected wrapup.start")
        };
        assert!(reply.send(Ok(Answer::Accepted(outcome))).is_ok());
    }

    async fn anchor(&mut self) {
        self.wrap(WrapUpStart::NothingToDo {
            through_message_id: Some("anchor".into()),
        })
        .await;
    }

    async fn translate(&mut self, target: &str) -> TranslateRequest {
        let Call::Translate(request, reply) = self.call().await else {
            panic!("expected translate")
        };
        assert_eq!(request.to, target);
        assert_eq!(request.through_mid, "anchor");
        assert_eq!(request.model, model());
        let translation = if target == "broca" {
            assert!(request.session_name.is_none());
            Translation::Broca(ExportFile {
                source: ExportSource {
                    harness: "opencode2".into(),
                    session: OLD.into(),
                    path: "/export/file".into(),
                    sha256: "export-checksum".into(),
                },
                source_map: ExportSourceMap {
                    path: "/export/source-map".into(),
                    sha256: "source-map-checksum".into(),
                },
                tag_floor: 1,
            })
        } else {
            assert_eq!(request.session_name.is_some(), target == "claude-code");
            let name = request.session_name.as_deref().unwrap_or(NEW);
            Translation::Thalamus {
                session_id_new: name.into(),
                session_ref_new: format!("{target}:{name}"),
                list: list(),
            }
        };
        assert!(reply.send(Ok(Answer::Accepted(translation))).is_ok());
        request
    }

    async fn check(&mut self, target: &str) -> tokio::sync::oneshot::Sender<CallResult<MoveCheck>> {
        let Call::Check(request, reply) = self.call().await else {
            panic!("expected move.check")
        };
        assert_eq!(request.destination.harness, target);
        assert_eq!(request.list.list, list());
        assert_eq!(
            request.list.served_by,
            if target == "broca" {
                ListOwner::Destination
            } else {
                ListOwner::Source
            }
        );
        assert!(self.row().scope_staged);
        assert_eq!(
            self.row().destination.unwrap().native_session,
            request.destination.session
        );
        reply
    }

    async fn confirm_abort(&mut self) {
        let Call::Abort(reply) = self.call().await else {
            panic!("expected abort")
        };
        assert!(self.held());
        assert!(reply.send(Ok(Answer::Accepted(()))).is_ok());
    }

    /// Take the two notices about a switch that was given up before anything moved.
    async fn given_up_notices(&mut self) {
        let Call::PersonNotice(key, _, ack) = self.call().await else {
            panic!("expected the person's notice")
        };
        assert_eq!(key, "switch:given_up:person");
        assert!(ack.send(Ok(())).is_ok());
        let Call::AlfonsoNotice(key, ack) = self.call().await else {
            panic!("expected the Fonso's notice")
        };
        assert_eq!(key, "switch:given_up:alfonso");
        assert!(ack.send(Ok(())).is_ok());
    }

    async fn stop_at_move_memory(&mut self, task: JoinHandle<()>) {
        self.finish_code_history().await;
        let Call::Run(_, pending) = self.call().await else {
            panic!("expected move.run")
        };
        crash(task).await;
        assert!(pending.is_closed());
    }
}

async fn crash(task: JoinHandle<()>) {
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn hold_freezes_immediately_and_waits_for_the_local_send() {
    let mut f = Fixture::new();
    f.in_flight_send();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    assert_eq!(f.app().steps[&SwitchStep::Hold], SwitchStepState::Waiting);
    assert_eq!(f.app().until_ms, None);
    assert!(f.row().held_at_ms.is_none());
    advance(61_000).await;
    f.no_call();
    f.land_send();
    f.store
        .inbox_mark_send_returned("inbox-fixture", f.now())
        .unwrap();
    f.anchor().await;
    assert!(f.row().held_at_ms.is_some());
    assert!(!f.row().source_received);
    let translate = f.translate("claude-code").await;
    let name = translate.session_name.unwrap();
    assert_eq!(name.len(), 36);
    assert!(
        name.starts_with("ses_")
            && name[4..]
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    assert!(f.check("claude-code").await.send(Ok(MoveCheck::Ok)).is_ok());
    f.stop_at_move_memory(task).await;
    assert_eq!(f.app().step, SwitchStep::MoveMemory);
    assert_eq!(f.cancel(), AppSwitchCancel::NotCancellable);
    assert!(f.held());
}

#[tokio::test(start_paused = true)]
async fn hold_waits_for_thalamus_busy_even_when_the_local_hold_is_drained() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Busy(None))).await;
    assert!(f.row().held_at_ms.is_some());
    assert_eq!(f.app().steps[&SwitchStep::Hold], SwitchStepState::Waiting);
    advance(1_999).await;
    f.no_call();
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    f.translate("claude-code").await;
    assert!(f.check("claude-code").await.send(Ok(MoveCheck::Ok)).is_ok());
    f.stop_at_move_memory(task).await;
}

fn tool_call_blocker() -> FreezeBlocker {
    FreezeBlocker {
        code: "tool_call_in_flight".into(),
        text: "the session has a held or in-flight tool call".into(),
        run_id: Some("run-1".into()),
        call_id: Some("call-1".into()),
        tool: Some("peer_send".into()),
        since_ms: Some(1),
    }
}

#[tokio::test(start_paused = true)]
async fn hold_keeps_the_freeze_blocker_until_the_owner_confirms_frozen() {
    let mut f = Fixture::new();
    f.in_flight_send();
    let task = f.start("claude-code");
    let blocker = tool_call_blocker();
    f.freeze(Ok(Freeze::Busy(Some(blocker.clone())))).await;
    let app = f.app();
    assert_eq!(app.freeze_blocker.as_ref(), Some(&blocker));
    // Only a frozen and idle chat is an answer that a cleanup may rely on.
    assert!(app.call_replies[&SwitchCall::Freeze].is_null());

    let Call::Freeze(poll) = f.call().await else {
        panic!("expected a busy poll");
    };
    let app = f.app();
    assert_eq!(app.freeze_blocker.as_ref(), Some(&blocker));
    assert!(app.call_replies[&SwitchCall::Freeze].is_null());

    assert!(poll.send(Ok(Freeze::Frozen)).is_ok());
    tokio::task::yield_now().await;
    let app = f.app();
    assert_eq!(app.call_replies[&SwitchCall::Freeze], json!("Frozen"));
    assert_eq!(app.freeze_blocker, None);
    assert_eq!(app.step, SwitchStep::Hold);
    assert_eq!(app.steps[&SwitchStep::Hold], SwitchStepState::Waiting);
    crash(task).await;
}

#[tokio::test(start_paused = true)]
async fn landing_after_drain_is_vetoed_at_the_point_of_no_return() {
    let mut f = Fixture::new();
    f.in_flight_send();
    f.store
        .inbox_mark_send_returned("inbox-fixture", f.now())
        .unwrap();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    f.translate("claude-code").await;
    let check = f.check("claude-code").await;
    f.land_send();
    assert!(f.row().source_received);
    assert!(check.send(Ok(MoveCheck::Ok)).is_ok());
    f.confirm_abort().await;
    f.given_up_notices().await;
    done(task).await;
    assert_eq!(
        f.app().stopped.unwrap().code,
        SwitchStopCode::SourceReceived
    );
    assert_eq!(f.app().point_of_no_return_at_ms, None);
    assert!(!f.held() && !f.row().scope_staged);
}

fn read_progress(messages: u64) -> SummarizerRead {
    let status = match messages {
        0 => WrapUpStatus::Running,
        1 => WrapUpStatus::Waiting {
            until_ms: Some(123_456),
        },
        _ => WrapUpStatus::Finished {
            through_message_id: Some("anchor".into()),
        },
    };
    SummarizerRead {
        progress: json!({"wrapup": {"done_messages": messages}, "additional": true}),
        status,
    }
}

#[tokio::test(start_paused = true)]
async fn wrap_up_uses_baseline_even_when_the_watch_is_healthy_and_quiet() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.wrap(WrapUpStart::Scheduled { total_messages: 2 }).await;
    let Call::Watch(watch) = f.call().await else {
        panic!("expected watch before baseline")
    };
    assert!(watch.send(Ok(Box::new(QuietWatch))).is_ok());
    let Call::Read(read) = f.call().await else {
        panic!("expected baseline read")
    };
    assert!(read.send(Ok(read_progress(2))).is_ok());
    f.translate("claude-code").await;
    assert_eq!(f.app().progress, Some(read_progress(2).progress));
    assert!(f.check("claude-code").await.send(Ok(MoveCheck::Ok)).is_ok());
    f.stop_at_move_memory(task).await;
}

#[tokio::test(start_paused = true)]
async fn wrap_up_polls_every_five_seconds_when_watch_is_unavailable() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.wrap(WrapUpStart::Scheduled { total_messages: 2 }).await;
    for messages in 0..=2 {
        let Call::Watch(watch) = f.call().await else {
            panic!("expected watch reopen")
        };
        assert!(watch.send(Err(transport_lost())).is_ok());
        let Call::Read(read) = f.call().await else {
            panic!("expected fallback read")
        };
        let progress = read_progress(messages);
        let expected = progress.progress.clone();
        assert!(read.send(Ok(progress)).is_ok());
        tokio::task::yield_now().await;
        let mut saved = f.app().progress.unwrap();
        let transport = saved.as_object_mut().unwrap().remove("owner_transport");
        assert_eq!(saved, expected);
        assert_eq!(
            transport,
            (messages < 2).then(|| json!({
                "module": "magic-context", "call": "summarizer_watch",
                "code": "closed", "message": "owner connection closed",
            }))
        );
        if messages < 2 {
            assert_eq!(f.app().until_ms, (messages == 1).then_some(123_456));
            advance(4_999).await;
            f.no_call();
            advance(1).await;
        }
    }
    f.translate("claude-code").await;
    assert!(f.check("claude-code").await.send(Ok(MoveCheck::Ok)).is_ok());
    f.stop_at_move_memory(task).await;
}

#[tokio::test(start_paused = true)]
async fn cancel_wakes_a_quiet_wrap_up() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.wrap(WrapUpStart::Scheduled { total_messages: 2 }).await;
    let Call::Watch(watch) = f.call().await else {
        panic!("expected watch")
    };
    assert!(watch.send(Ok(Box::new(QuietWatch))).is_ok());
    let Call::Read(read) = f.call().await else {
        panic!("expected read")
    };
    assert!(read.send(Ok(read_progress(1))).is_ok());
    tokio::task::yield_now().await;
    assert_eq!(f.app().steps[&SwitchStep::WrapUp], SwitchStepState::Waiting);
    assert_eq!(f.cancel(), AppSwitchCancel::Started);
    let cancelled = f.now();
    f.confirm_abort().await;
    assert!(f.now() - cancelled < 10_000);
    assert_eq!(f.cancel(), AppSwitchCancel::Unchanged);
    done(task).await;
    assert_eq!(f.app().stopped.unwrap().code, SwitchStopCode::Cancelled);
    assert!(!f.held());
}

#[tokio::test(start_paused = true)]
async fn cancel_wakes_the_capped_transport_backoff() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    let started = tokio::time::Instant::now();
    let mut seconds = 0;
    for delay in [0, 5, 10, 20, 40, 80, 160] {
        if delay != 0 {
            advance(delay * 1_000 - 1).await;
            f.no_call();
            advance(1).await;
        }
        seconds += delay;
        let Call::Wrap(reply) = f.call().await else {
            panic!("expected wrapup retry")
        };
        assert_eq!(started.elapsed().as_secs(), seconds);
        assert!(reply.send(Err(transport_lost())).is_ok());
        tokio::task::yield_now().await;
    }
    // Cancel just before owner-unreachable would end this last backoff.
    advance(284_999).await;
    f.no_call();
    assert_eq!(f.app().retry_deadline_ms, None);
    assert_eq!(f.cancel(), AppSwitchCancel::Started);
    let cancelled = f.now();
    f.confirm_abort().await;
    assert!(f.now() - cancelled < 10_000);
    done(task).await;
}

#[tokio::test(start_paused = true)]
async fn cancel_waits_for_in_flight_freeze_and_repeats_a_lost_poll_before_abort() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Busy(Some(tool_call_blocker())))).await;
    let Call::Freeze(in_flight) = f.call().await else {
        panic!("expected a busy poll")
    };
    assert_eq!(f.cancel(), AppSwitchCancel::Started);
    assert_eq!(f.app().freeze_blocker, None);
    advance(9_000).await;
    f.no_call();
    assert!(in_flight.send(Err(transport_lost())).is_ok());
    f.freeze(Ok(Freeze::Busy(Some(tool_call_blocker())))).await;
    f.confirm_abort().await;
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert_eq!(f.app().freeze_blocker, None);
}

#[tokio::test(start_paused = true)]
async fn cancel_settles_a_lost_import_before_trying_release() {
    let mut f = Fixture::new();
    let task = f.start("broca");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    f.translate("broca").await;
    let Call::Import(import, lost) = f.call().await else {
        panic!("expected import")
    };
    assert_eq!(import.reader, "magic-context");
    assert_eq!(import.file.source.path, "/export/file");
    assert_eq!(import.file.source_map.path, "/export/source-map");
    assert!(lost.send(Err(transport_lost())).is_ok());
    assert_eq!(f.cancel(), AppSwitchCancel::Started);
    let deadline = f.app().retry_deadline_ms;
    for transport in [true, false] {
        let Call::Import(retry, reply) = f.call().await else {
            panic!("release overtook unsettled import")
        };
        assert_eq!(retry, import);
        assert!(reply
            .send(if transport {
                Err(transport_lost())
            } else {
                Ok(Answer::Accepted(list()))
            })
            .is_ok());
    }
    let Call::Release(destination, reply) = f.call().await else {
        panic!("expected destination release")
    };
    assert_eq!(destination, import.destination);
    assert!(f.app().call_replies.contains_key(&SwitchCall::Import));
    assert!(reply.send(Ok(Answer::Accepted(Release::Absent))).is_ok());
    f.confirm_abort().await;
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert_eq!(f.app().retry_deadline_ms, deadline);
    assert!(!f.held());
}

#[tokio::test(start_paused = true)]
async fn one_driver_resumes_a_refusal_chain_after_abort_unconfirmed() {
    let log = crate::log_capture::LogCapture::default();
    let _guard = tracing::subscriber::set_default(log.clone());
    let committed = || Refused {
        code: "harness_move_committed".into(),
        message: "the move was committed".into(),
    };
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    f.translate("claude-code").await;
    assert!(f
        .check("claude-code")
        .await
        .send(Ok(MoveCheck::LegacyRefused))
        .is_ok());
    let Call::Abort(first) = f.call().await else {
        panic!("expected abort")
    };
    assert_eq!(f.cancel(), AppSwitchCancel::Unchanged);
    assert_eq!(f.app().stopped.unwrap().code, SwitchStopCode::CheckFailed);
    assert!(first.send(Ok(Answer::Refused(committed()))).is_ok());
    tokio::task::yield_now().await;
    advance(3_600_001).await;
    let Call::PersonNotice(key, _, reply) = f.call().await else {
        panic!("expected stuck notice")
    };
    assert_eq!(key, "switch:stuck:1");
    assert!(reply.send(Ok(())).is_ok());
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Stuck);
    assert_eq!(
        f.app().stopped.unwrap().code,
        SwitchStopCode::AbortUnconfirmed
    );
    assert!(f.held());
    assert!(!f.app().call_replies.contains_key(&SwitchCall::AbortSource));
    assert_eq!(
        f.app().retry_refusals,
        vec![json!({"module":"thalamus-harness", "call":"abort_source",
                   "code":"harness_move_committed", "message":"the move was committed"})]
    );
    f.registry.signal(ID);
    tokio::task::yield_now().await;
    f.no_call();

    let a = tokio::spawn({
        let registry = f.registry.clone();
        let store = f.store.clone();
        let source = f.source.clone();
        let now = f.now();
        async move {
            let result = store
                .start_app_runner_head_switch(
                    "a",
                    HEAD,
                    Some(&source),
                    "claude-code",
                    &model(),
                    now,
                )
                .unwrap();
            registry.signal(ID);
            result
        }
    });
    assert_eq!(
        f.start_row("b", "claude-code"),
        StartSwitch::AlreadyHeld(ID.into())
    );
    f.registry.signal(ID);
    assert_eq!(a.await.unwrap(), StartSwitch::AlreadyHeld(ID.into()));
    let Call::Abort(retry) = f.call().await else {
        panic!("expected resumed abort, not a forward call")
    };
    assert!(f.registry.spawn_or_signal(ID).is_none());
    advance(10).await;
    f.no_call();
    assert!(retry.send(Ok(Answer::Refused(committed()))).is_ok());
    tokio::task::yield_now().await;
    advance(5_000).await;
    let Call::Abort(retry) = f.call().await else {
        panic!("a duplicate refusal must not confirm abort")
    };
    assert!(retry
        .send(Ok(Answer::Refused(Refused {
            code: "harness_move_past_no_return".into(),
            message: "past the point of no return".into(),
        })))
        .is_ok());
    tokio::task::yield_now().await;
    advance(10_000).await;
    f.confirm_abort().await;
    tokio::task::yield_now().await;
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert_eq!(f.app().stopped.unwrap().code, SwitchStopCode::CheckFailed);
    assert!(!f.held());
    assert_eq!(f.app().retry_refusals.len(), 2);
    let warnings: Vec<_> = log
        .entries()
        .into_iter()
        .filter(|(level, fields)| {
            *level == tracing::Level::WARN && fields.contains("call=\"abort_source\"")
        })
        .map(|(_, fields)| fields)
        .collect();
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    assert!(warnings[0].contains("refusal_code=\"harness_move_committed\""));
    assert!(warnings[1].contains("refusal_code=\"harness_move_past_no_return\""));
}

#[tokio::test(start_paused = true)]
async fn prepoint_restart_replays_unanswered_translate_and_check_without_repeating_confirmed_calls()
{
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    let Call::Translate(first, lost) = f.call().await else {
        panic!("expected translate")
    };
    assert_eq!(f.app().step, SwitchStep::Translate);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(lost.is_closed());
    let task = f.registry.spawn_or_signal(ID).unwrap();
    assert_eq!(f.translate("claude-code").await, first);
    let Call::Check(first, lost) = f.call().await else {
        panic!("expected check")
    };
    assert!(f.row().scope_staged);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(lost.is_closed());
    let _task = f.registry.spawn_or_signal(ID).unwrap();
    let Call::Check(replay, reply) = f.call().await else {
        panic!("expected check replay")
    };
    assert_eq!(replay, first);
    assert!(reply.send(Ok(MoveCheck::Ok)).is_ok());
    f.finish_code_history().await;
    tokio::task::yield_now().await;
    let deadline = f.app().retry_deadline_ms.unwrap();
    assert!(f.app().point_of_no_return_at_ms.is_some());
    let Call::Run(run, _) = f.call().await else {
        panic!("expected move.run after check replay")
    };
    assert_eq!(run, first);
    advance(2_000).await;
    f.registry.start_existing().unwrap();
    tokio::task::yield_now().await;
    f.no_call();
    assert_eq!(f.app().retry_deadline_ms, Some(deadline));
}

#[tokio::test(start_paused = true)]
async fn prepoint_restart_repeats_freeze_wrap_up_start_and_watch_baseline() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    let Call::Freeze(lost) = f.call().await else {
        panic!("expected freeze")
    };
    let name = f.app().destination_name;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(lost.is_closed());
    let task = f.registry.spawn_or_signal(ID).unwrap();
    f.freeze(Ok(Freeze::Frozen)).await;
    let Call::Wrap(lost) = f.call().await else {
        panic!("expected wrapup.start")
    };
    assert_eq!(f.app().destination_name, name);
    assert_eq!(f.app().step, SwitchStep::WrapUp);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(lost.is_closed());
    let task = f.registry.spawn_or_signal(ID).unwrap();
    f.wrap(WrapUpStart::Scheduled { total_messages: 2 }).await;
    let Call::Watch(watch) = f.call().await else {
        panic!("expected first watch")
    };
    assert!(watch.send(Ok(Box::new(QuietWatch))).is_ok());
    let Call::Read(lost) = f.call().await else {
        panic!("expected first baseline")
    };
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(lost.is_closed());
    let task = f.registry.spawn_or_signal(ID).unwrap();
    let Call::Watch(watch) = f.call().await else {
        panic!("expected a new watch before baseline")
    };
    assert!(watch.send(Ok(Box::new(QuietWatch))).is_ok());
    let Call::Read(read) = f.call().await else {
        panic!("expected baseline after restart")
    };
    assert!(read.send(Ok(read_progress(2))).is_ok());
    assert_eq!(f.translate("claude-code").await.session_name, name);
    assert!(f.check("claude-code").await.send(Ok(MoveCheck::Ok)).is_ok());
    f.stop_at_move_memory(task).await;
}

#[tokio::test(start_paused = true)]
async fn antigravity_move_names_no_session_and_keeps_the_id_thalamus_mints() {
    let mut f = Fixture::new();
    let task = f.start("antigravity");
    f.freeze(Ok(Freeze::Frozen)).await;
    // Thalamus picks the Antigravity conversation id at translate, so the hold
    // pins no name of its own that the minted id would then conflict with.
    assert_eq!(f.app().destination_name, None);
    f.anchor().await;
    let request = f.translate("antigravity").await;
    assert_eq!(request.session_name, None);
    let reply = f.check("antigravity").await;
    assert_eq!(f.app().destination_name.as_deref(), Some(NEW));
    assert_eq!(
        f.row().destination.unwrap().runner_module,
        "thalamus-harness"
    );
    assert!(reply.send(Ok(MoveCheck::Ok)).is_ok());
    crash(task).await;
}

#[tokio::test(start_paused = true)]
async fn prepoint_restart_resumes_abort_after_lost_import_and_confirmed_release() {
    let mut f = Fixture::new();
    let task = f.start("broca");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    f.translate("broca").await;
    let Call::Import(import, lost) = f.call().await else {
        panic!("expected import")
    };
    assert_eq!(f.cancel(), AppSwitchCancel::Started);
    let deadline = f.app().retry_deadline_ms;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(lost.is_closed());
    let task = f.registry.spawn_or_signal(ID).unwrap();
    let Call::Import(retry, reply) = f.call().await else {
        panic!("expected import settlement")
    };
    assert_eq!(retry, import);
    assert!(reply.send(Ok(Answer::Accepted(list()))).is_ok());
    let Call::Release(destination, reply) = f.call().await else {
        panic!("expected release")
    };
    assert_eq!(destination, import.destination);
    assert!(reply.send(Ok(Answer::Accepted(Release::Deleted))).is_ok());
    let Call::Abort(lost) = f.call().await else {
        panic!("expected abort")
    };
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(lost.is_closed());
    assert!(f.held());
    assert_eq!(f.app().retry_deadline_ms, deadline);
    let task = f.registry.spawn_or_signal(ID).unwrap();
    f.confirm_abort().await;
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert_eq!(f.app().retry_deadline_ms, deadline);
    assert!(!f.held());
}

#[tokio::test(start_paused = true)]
async fn cancel_winning_while_check_is_pending_prevents_the_point_of_no_return() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    f.translate("claude-code").await;
    let check = f.check("claude-code").await;
    assert_eq!(f.cancel(), AppSwitchCancel::Started);
    tokio::task::yield_now().await;
    f.no_call();
    assert!(check.send(Ok(MoveCheck::Ok)).is_ok());
    f.confirm_abort().await;
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert_eq!(f.app().point_of_no_return_at_ms, None);
    assert!(f.app().call_replies.contains_key(&SwitchCall::Check));
}

#[tokio::test(start_paused = true)]
async fn a_newer_message_refusal_aborts_without_retrying_wrap_up() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    let Call::Translate(_, reply) = f.call().await else {
        panic!("expected translate")
    };
    assert!(reply
        .send(Ok(Answer::Refused(TranslateRefusal::NewerMessage)))
        .is_ok());
    f.confirm_abort().await;
    f.given_up_notices().await;
    done(task).await;
    assert_eq!(
        f.app().stopped.unwrap().code,
        SwitchStopCode::TranslateRefused
    );
    assert_eq!(f.row().state, SwitchState::Aborted);
}

#[tokio::test(start_paused = true)]
async fn translate_not_frozen_stops_before_check() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    let Call::Translate(_, reply) = f.call().await else {
        panic!("expected translate")
    };
    assert!(reply
        .send(Ok(Answer::Refused(TranslateRefusal::NotFrozen)))
        .is_ok());
    f.confirm_abort().await;
    f.given_up_notices().await;
    done(task).await;
    assert_eq!(
        f.app().stopped.unwrap().code,
        SwitchStopCode::TranslateRefused
    );
    assert!(!f.app().attempted_calls.contains(&SwitchCall::Check));
    assert!(!f.held());
}

/// A chat program that no longer copies chats refuses the repeated call. That
/// settles it, so the undo goes on and the Fonso can be reached again.
#[tokio::test(start_paused = true)]
async fn an_undo_goes_on_when_the_source_no_longer_translates() {
    let mut f = Fixture::new();
    let task = f.start("claude-code");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    let Call::Translate(first, lost) = f.call().await else {
        panic!("expected translate")
    };
    assert_eq!(f.cancel(), AppSwitchCancel::Started);
    assert!(lost.send(Err(transport_lost())).is_ok());
    let Call::Translate(retry, reply) = f.call().await else {
        panic!("the undo overtook the unanswered translate")
    };
    assert_eq!(retry, first);
    assert!(reply
        .send(Ok(Answer::Refused(TranslateRefusal::InvalidParams)))
        .is_ok());
    f.confirm_abort().await;
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert!(!f.held());
}

#[tokio::test(start_paused = true)]
async fn import_refusal_settles_abort_before_absent_release() {
    let mut f = Fixture::new();
    let task = f.start("broca");
    f.freeze(Ok(Freeze::Frozen)).await;
    f.anchor().await;
    f.translate("broca").await;
    let Call::Import(import, lost) = f.call().await else {
        panic!("expected import")
    };
    assert_eq!(f.cancel(), AppSwitchCancel::Started);
    assert!(lost.send(Err(transport_lost())).is_ok());
    let Call::Import(retry, reply) = f.call().await else {
        panic!("release overtook unsettled import")
    };
    assert_eq!(retry, import);
    assert!(reply
        .send(Ok(Answer::Refused(ImportRefusal::SourceMapInvalid)))
        .is_ok());
    let Call::Release(destination, reply) = f.call().await else {
        panic!("import refusal did not settle the import")
    };
    assert_eq!(destination, import.destination);
    assert!(reply.send(Ok(Answer::Accepted(Release::Absent))).is_ok());
    f.confirm_abort().await;
    done(task).await;
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert_eq!(f.app().stopped.unwrap().code, SwitchStopCode::Cancelled);
    assert!(!f.held());
}
