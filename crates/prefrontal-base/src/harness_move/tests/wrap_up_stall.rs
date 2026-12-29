use async_trait::async_trait;
use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core_store::inbox::{
    ActivityObservation, ClaimReply, ClaimTrigger, CoreNotice, CoreNoticeOutcome, InboxClaim,
    InboxTarget,
};

use super::*;

const HOUR: u64 = 3_600_000;
const PERSON_KEY: &str = "switch:wrap_up_stalled:person";
const ALFONSO_KEY: &str = "switch:wrap_up_stalled:alfonso";

struct HintWatch(mpsc::UnboundedReceiver<()>);

#[async_trait]
impl SummarizerWatch for HintWatch {
    async fn next(&mut self) -> CallResult<bool> {
        Ok(self.0.recv().await.is_some())
    }
}

impl Fixture {
    async fn schedule_wrap_up(&mut self) -> JoinHandle<()> {
        let task = self.start("claude-code");
        self.freeze(Ok(Freeze::Frozen)).await;
        self.wrap(WrapUpStart::Scheduled { total_messages: 2 })
            .await;
        task
    }

    async fn watch_wrap_up(&mut self) -> mpsc::UnboundedSender<()> {
        let Call::Watch(watch) = self.call().await else {
            panic!("expected a wrap-up watch");
        };
        let (hint, rx) = mpsc::unbounded_channel();
        assert!(watch.send(Ok(Box::new(HintWatch(rx)))).is_ok());
        hint
    }

    async fn wrap_up_read(&mut self, status: WrapUpStatus, messages: u64) {
        let Call::Read(read) = self.call().await else {
            panic!("expected a wrap-up read");
        };
        assert!(read
            .send(Ok(SummarizerRead {
                progress: json!({"wrapup": {"done_messages": messages}}),
                status,
            }))
            .is_ok());
        tokio::task::yield_now().await;
    }

    async fn wait_until_stall(&mut self, ms: u64) {
        let deadline = self.now() + ms as i64;
        advance(ms - 1).await;
        assert!(self.held());
        self.no_call();
        advance(1).await;
        self.confirm_abort().await;
        assert_eq!(self.now(), deadline);
    }

    fn insert_notice(&self, key: &str) -> String {
        let inserted = self
            .store
            .inbox_insert_core_notice(
                &InboxTarget::Head(HEAD.into()),
                &CoreNotice {
                    family: "test_harness_move",
                    idempotency_key: key.into(),
                    text: "test notice".into(),
                    read_more: String::new(),
                    source: json!({"agent_id": HEAD}),
                    template: None,
                    slots: Default::default(),
                    replace_key: None,
                    attention: Attention::Wake,
                },
                self.now(),
            )
            .unwrap();
        let CoreNoticeOutcome::Inserted { item_id, .. } = inserted else {
            panic!("expected a stored inbox notice: {inserted:?}");
        };
        item_id
    }

    fn claim_notice(&self, item: String) -> ClaimReply {
        let target = InboxTarget::Head(HEAD.into());
        self.store
            .inbox_claim(&InboxClaim {
                expected_residence_epoch: self
                    .store
                    .inbox_target_residence(&target)
                    .unwrap()
                    .unwrap()
                    .epoch,
                target,
                candidate_ids: vec![item],
                trigger: ClaimTrigger::Wake,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: self.now(),
            })
            .unwrap()
    }

    async fn stalled_notices(&mut self) {
        let Call::PersonNotice(key, content, ack) = self.call().await else {
            panic!("expected a person notice");
        };
        assert_eq!(key, PERSON_KEY);
        self.store
            .send_app_runner_head_switch_stalled_notice(ID, AppSwitchStall::WrapUp, content, || {
                self.now()
            })
            .unwrap();
        assert!(ack.send(Ok(())).is_ok());
        let Call::AlfonsoNotice(key, ack) = self.call().await else {
            panic!("expected an Alfonso notice");
        };
        assert_eq!(key, ALFONSO_KEY);
        self.insert_notice(&key);
        assert!(ack.send(Ok(())).is_ok());
    }
}

#[tokio::test(start_paused = true)]
async fn unchanged_scheduled_wrap_up_stops_at_one_hour_and_resumes_delivery() {
    let mut f = Fixture::new();
    let item = f.insert_notice("queued-before-switch");
    let task = f.schedule_wrap_up().await;
    let _hint = f.watch_wrap_up().await;
    let waiting = || WrapUpStatus::Waiting { until_ms: None };
    f.wrap_up_read(waiting(), 0).await;
    assert!(matches!(
        f.claim_notice(item.clone()),
        ClaimReply::NothingClaimable
    ));

    advance(HOUR / 2).await;
    crash(task).await;
    let task = f.registry.spawn_or_signal(ID).unwrap();
    let _hint = f.watch_wrap_up().await;
    f.wrap_up_read(waiting(), 0).await;
    f.wait_until_stall(HOUR / 2).await;
    f.stalled_notices().await;
    done(task).await;

    assert_eq!(f.row().state, SwitchState::Aborted);
    assert_eq!(f.app().stopped.unwrap().code, SwitchStopCode::WrapUpStalled);
    assert!(!f.held());
    assert!(f.app().point_of_no_return_at_ms.is_none());
    assert!(matches!(f.claim_notice(item), ClaimReply::Claimed(_)));
    assert!(f
        .store
        .get_user_notice_by_key("system", "system", PERSON_KEY)
        .unwrap()
        .is_some());
    let inbox_notices: i64 = f
        .conn
        .query_row(
            "SELECT count(*) FROM inbox_item WHERE idempotency_key=?1",
            [ALFONSO_KEY],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(inbox_notices, 1);
    assert!(f
        .store
        .app_runner_head_switches_needing_driver()
        .unwrap()
        .is_empty());
    f.registry.start_existing().unwrap();
    tokio::task::yield_now().await;
    f.no_call();
}

#[tokio::test(start_paused = true)]
async fn scheduled_wrap_up_progress_resets_the_hour() {
    let mut f = Fixture::new();
    let task = f.schedule_wrap_up().await;
    let hint = f.watch_wrap_up().await;
    let waiting = || WrapUpStatus::Waiting { until_ms: None };
    f.wrap_up_read(waiting(), 0).await;
    advance(HOUR - 1).await;
    hint.send(()).unwrap();
    f.wrap_up_read(waiting(), 1).await;
    advance(1).await;
    f.wait_until_stall(HOUR - 1).await;
    f.stalled_notices().await;
    done(task).await;
}

#[tokio::test(start_paused = true)]
async fn scheduled_wrap_up_waits_until_an_hour_after_the_owners_until_ms() {
    let mut f = Fixture::new();
    let task = f.schedule_wrap_up().await;
    let _hint = f.watch_wrap_up().await;
    let until_ms = f.now() + (2 * HOUR) as i64;
    f.wrap_up_read(
        WrapUpStatus::Waiting {
            until_ms: Some(until_ms),
        },
        0,
    )
    .await;
    assert_eq!(f.app().until_ms, Some(until_ms));
    f.wait_until_stall(3 * HOUR).await;
    f.stalled_notices().await;
    done(task).await;
}

#[tokio::test(start_paused = true)]
async fn wrap_up_stops_at_a_reached_spending_limit_without_an_early_reset() {
    for offset in [None, Some(HOUR), Some(9 * HOUR)] {
        let mut f = Fixture::new();
        let task = f.schedule_wrap_up().await;
        let hint = f.watch_wrap_up().await;
        f.wrap_up_read(WrapUpStatus::Running, 0).await;
        let deadline = f.app().wrap_up_stall_deadline_ms.unwrap();
        let now = f.now();
        let until_ms = offset.map(|offset| deadline - HOUR as i64 + offset as i64);
        hint.send(()).unwrap();
        f.wrap_up_read(WrapUpStatus::SpendLimit { until_ms }, 0)
            .await;
        f.confirm_abort().await;
        f.given_up_notices().await;
        done(task).await;

        let row = f.row();
        assert_eq!(
            f.now(),
            now,
            "a reached limit must not wait for another read"
        );
        assert_eq!(row.state, SwitchState::Aborted);
        assert!(row.destination.is_none());
        assert!(!f.held());
        let stopped = row.app.unwrap().stopped.unwrap();
        assert_eq!(stopped.code, SwitchStopCode::SummarySpendLimit);
        let cause = serde_json::to_value(crate::harness_move::stopped_cause(&stopped)).unwrap();
        assert_eq!(cause["code"], "switch_summary_spend_limit");
        assert_eq!(cause["values"]["resets"].as_i64(), until_ms);
    }
}

#[tokio::test(start_paused = true)]
async fn wrap_up_waits_for_a_spending_reset_inside_its_existing_budget() {
    let mut f = Fixture::new();
    let task = f.schedule_wrap_up().await;
    let hint = f.watch_wrap_up().await;
    f.wrap_up_read(WrapUpStatus::Running, 0).await;
    let deadline = f.app().wrap_up_stall_deadline_ms.unwrap();
    let until_ms = Some(deadline - (HOUR / 2) as i64);
    hint.send(()).unwrap();
    f.wrap_up_read(WrapUpStatus::SpendLimit { until_ms }, 0)
        .await;
    assert_eq!(f.app().until_ms, until_ms);
    assert_eq!(f.app().wrap_up_stall_deadline_ms, Some(deadline));

    advance(HOUR / 4).await;
    crash(task).await;
    let task = f.registry.spawn_or_signal(ID).unwrap();
    let hint = f.watch_wrap_up().await;
    f.wrap_up_read(WrapUpStatus::SpendLimit { until_ms }, 0)
        .await;
    assert_eq!(f.app().wrap_up_stall_deadline_ms, Some(deadline));
    assert!(f.held());
    advance(HOUR / 4).await;
    hint.send(()).unwrap();
    f.wrap_up_read(
        WrapUpStatus::Finished {
            through_message_id: Some("anchor".into()),
        },
        2,
    )
    .await;
    f.translate("claude-code").await;
    crash(task).await;
}

#[tokio::test(start_paused = true)]
async fn scheduled_wrap_up_can_finish_while_the_driver_is_down() {
    let mut f = Fixture::new();
    let task = f.schedule_wrap_up().await;
    let _hint = f.watch_wrap_up().await;
    f.wrap_up_read(WrapUpStatus::Waiting { until_ms: None }, 0)
        .await;
    crash(task).await;
    advance(HOUR + 1).await;
    let task = f.registry.spawn_or_signal(ID).unwrap();
    let _hint = f.watch_wrap_up().await;
    f.wrap_up_read(
        WrapUpStatus::Finished {
            through_message_id: Some("anchor".into()),
        },
        2,
    )
    .await;
    f.translate("claude-code").await;
    assert!(f.check("claude-code").await.send(Ok(MoveCheck::Ok)).is_ok());
    f.stop_at_move_memory(task).await;
}
