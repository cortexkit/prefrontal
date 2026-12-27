use super::*;
use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core_store::{
    inbox::{CoreNotice, CoreNoticeOutcome},
    user_notice::NewUserNotice,
};

const FAMILY: &str = "harness_move_done";

impl Fixture {
    fn insert_person_notice(&self, key: &str) -> i64 {
        if let Some(notice) = self
            .store
            .get_user_notice_by_key("system", "system", key)
            .unwrap()
        {
            return notice.id;
        }
        self.store
            .create_user_notice(&NewUserNotice {
                words_json: None,
                sender_kind: "system".into(),
                sender_id: "system".into(),
                subject_agent_id: Some(HEAD.into()),
                key: Some(key.into()),
                requested_severity: "info".into(),
                delivered_severity: "info".into(),
                rate_limit_mark: "none".into(),
                title: "stuck notice".into(),
                body: None,
                attachments: None,
                now: self.now(),
            })
            .unwrap()
            .id
    }

    fn insert_alfonso_notice(&self, session: &str) -> String {
        let notice = CoreNotice {
            family: FAMILY,
            idempotency_key: "switch:done".into(),
            text: "done notice".into(),
            read_more: String::new(),
            source: json!({"module":"prefrontal"}),
            template: None,
            slots: Default::default(),
            replace_key: None,
            attention: Attention::Wake,
        };
        let outcome = self
            .store
            .inbox_insert_core_notice_for_session(session, &notice, self.now())
            .unwrap();
        let CoreNoticeOutcome::Inserted { item_id, .. } = outcome else {
            panic!("expected a stored inbox notice: {outcome:?}")
        };
        item_id
    }

    async fn pass_recheck(&mut self, request: &MoveRequest) {
        let Call::Check(recheck, reply) = self.call().await else {
            panic!("expected recheck")
        };
        assert_eq!(&recheck, request);
        assert!(reply.send(Ok(MoveCheck::Ok)).is_ok());
    }
}

#[tokio::test(start_paused = true)]
async fn stuck_notice_replies_replay_only_while_the_episode_is_current() {
    let mut f = Fixture::new();
    let (task, request) = f.enter_move_memory("claude-code").await;
    assert!(f.move_run(&request).await.send(Ok(move_refusal())).is_ok());
    assert!(f.person(1).await.send(Err(transport_lost())).is_ok());
    tokio::task::yield_now().await;

    f.try_again("claude-code");
    f.pass_recheck(&request).await;
    assert!(f.move_run(&request).await.send(Ok(move_refusal())).is_ok());
    tokio::task::yield_now().await;
    assert_eq!(f.app().stuck_episode, 2);
    advance(5_000).await;
    let lost = f.person(2).await;
    let inserted = f.insert_person_notice("switch:stuck:2");
    assert_eq!(f.app().stuck_notice_sent_through, 1);
    crash(task).await;
    assert!(lost.is_closed());
    let task = f.registry.spawn_or_signal(ID).unwrap();
    let again = f.person(2).await;
    assert_eq!(f.insert_person_notice("switch:stuck:2"), inserted);
    assert!(again.send(Ok(())).is_ok());

    f.try_again("claude-code");
    f.pass_recheck(&request).await;
    assert!(f.move_run(&request).await.send(Ok(moved(false))).is_ok());
    assert!(f
        .view(&request)
        .await
        .send(Ok(Answer::Accepted(())))
        .is_ok());
    let commit = f.commit().await;
    f.apply_thalamus_commit();
    assert!(commit.send(Ok(())).is_ok());
    f.assert_finished("thalamus-harness");

    let lost = f.alfonso().await;
    assert_eq!(f.app().stuck_notice_sent_through, 2);
    let item = f.insert_alfonso_notice(&request.destination.session);
    assert!(!f.app().done_notice_sent);
    crash(task).await;
    assert!(lost.is_closed());
    f.registry.start_existing().unwrap();
    let again = f.alfonso().await;
    assert_eq!(f.insert_alfonso_notice(&request.destination.session), item);
    assert!(again.send(Ok(())).is_ok());
    tokio::task::yield_now().await;
    assert!(f.app().done_notice_sent);
    let people: i64 = f
        .conn
        .query_row(
            "SELECT count(*) FROM user_notice WHERE key IN ('switch:stuck:1','switch:stuck:2')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let alfonso: i64 = f
        .conn
        .query_row(
            "SELECT count(*) FROM inbox_item WHERE idempotency_key='switch:done'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!((people, alfonso), (1, 1));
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
async fn startup_skips_backlogged_aborted_notices_and_ignores_operator_rows() {
    let mut f = Fixture::new();
    assert_eq!(f.start_row(ID, "claude-code"), StartSwitch::Held);
    assert_eq!(
        f.store
            .cancel_app_runner_head_switch(ID, "cancel", f.now())
            .unwrap(),
        AppSwitchCancel::Started
    );
    assert!(f
        .store
        .mark_app_runner_head_switch_stuck(ID, SwitchStopCode::AbortUnconfirmed, "stuck", f.now())
        .unwrap());
    assert_eq!(
        f.start_row("try-again", "claude-code"),
        StartSwitch::AlreadyHeld(ID.into())
    );
    assert!(f.store.abort_runner_head_switch(ID, f.now()).unwrap());
    f.conn
        .execute(
            "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,target_harness,target_model_json,origin,started_at_ms)
             VALUES('operator',?1,?2,1,'claude-code',?3,'operator',?4)",
            rusqlite::params![HEAD, serde_json::to_string(&f.source).unwrap(), model().to_string(), f.now()],
        )
        .unwrap();
    assert_eq!(
        f.store.app_runner_head_switches_needing_driver().unwrap(),
        vec![ID]
    );
    f.registry.start_existing().unwrap();
    tokio::task::yield_now().await;
    assert_eq!(f.row().state, SwitchState::Aborted);
    assert_eq!(f.app().stuck_notice_sent_through, 1);
    assert!(f
        .store
        .app_runner_head_switches_needing_driver()
        .unwrap()
        .is_empty());
    f.no_call();
}
