use super::*;
use prefrontal_core_store::runner_head::RunnerHeadPause;

const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;

fn pause(f: &Fixture, since: i64, next: Option<i64>) {
    let binding = f.store.runner_head_binding("head").unwrap().unwrap();
    let mut reading = f.store.runner_head_observation("head").unwrap();
    reading.observe_pause(
        Some(RunnerHeadPause {
            run_id: reading.current_run.clone().unwrap(),
            reason: "account_limit".into(),
            since_ms: since,
            next_ms: next,
        }),
        since,
    );
    assert!(f
        .store
        .record_runner_head_observation(&binding, &reading)
        .unwrap());
}

#[tokio::test]
async fn paused_head_holds_three_hours_of_ordinary_items_but_sends_an_answer() {
    let f = Fixture::on_runner(true, "broca", "broca");
    let scheduler = f.scheduler();
    pause(&f, 10, Some(3 * HOUR + 10));
    let mut ordinary = Vec::new();
    for n in 0..10 {
        let now = 10 + n * 20 * MINUTE;
        ordinary.push(f.notice_at(&format!("ordinary-{n}"), now));
        assert!(f.send_due(&scheduler, now).await.is_none());
        if n == 4 {
            let answer = f.notice_at("person-answer", now + 1);
            f.conn.execute(
                "UPDATE inbox_item SET family='user_answer',runner_next_step=1 WHERE item_id=?1",
                [&answer],
            ).unwrap();
            let sent = f
                .send_due(&scheduler, now + 1)
                .await
                .expect("the answer bypasses the pause");
            assert_eq!(f.item(&answer).attempt_id, Some(sent.attempt_id));
            assert!(ordinary
                .iter()
                .all(|id| f.item(id).state == ItemState::Pending));
        }
    }
    assert_eq!(f.sender.sends.lock().unwrap().len(), 1);
    let resumed = 3 * HOUR + 10;
    f.activity(true, resumed);
    let bundled = f
        .send_due(&scheduler, resumed)
        .await
        .expect("one batch after resume");
    assert!(ordinary
        .iter()
        .all(|id| f.item(id).attempt_id.as_deref() == Some(&bundled.attempt_id)));
    assert_eq!(f.sender.sends.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn paused_head_probes_queued_sends_every_five_minutes_unless_marked_due() {
    let f = Fixture::on_runner(true, "broca", "broca");
    let queue = Arc::new(crate::inbox::runner_head::RunnerHeadQueueState::default());
    let adapter = f.adapter.clone().with_queue_state(queue.clone());
    f.freeze(&[f.sibling()]);
    pause(&f, 10, None);
    let first = 20;
    adapter.reconcile_queued(first).await.unwrap();
    adapter.reconcile_queued(first + 30_000).await.unwrap();
    assert_eq!(f.sender.status_ids.lock().unwrap().len(), 1);
    assert_eq!(
        adapter.next_action_at(first).unwrap(),
        Some(first + 5 * MINUTE)
    );
    assert!(queue.mark_due("head"));
    adapter.reconcile_queued(first + 30_001).await.unwrap();
    assert_eq!(f.sender.status_ids.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn paused_head_diagnostics_wait_an_hour_past_the_resume_time() {
    use crate::diagnostics_findings::{reply, Inputs};

    let f = Fixture::on_runner(true, "broca", "broca");
    f.freeze(&[f.sibling()]);
    let pending = f.notice("ordinary-waiting-for-reset");
    let resume = 12 * HOUR;
    pause(&f, 10, Some(resume));
    let findings = |now| {
        reply(
            Inputs {
                store: &f.store,
                activity: &crate::session_activity::SessionActivityTracker::default(),
                report: &subc_client_rs::HealthReport::ok(),
                now,
                unshipped_settled_work: &[],
            },
            json!({}),
        )
        .unwrap()["findings"]
            .as_array()
            .unwrap()
            .clone()
    };
    let logs = crate::log_capture::LogCapture::default();
    let _capture = tracing::subscriber::set_default(logs.clone());
    let unsettled_warnings = || {
        logs.entries()
            .iter()
            .filter(|(level, line)| {
                *level == tracing::Level::WARN
                    && line.contains("runner inbox send is still unsettled")
            })
            .count()
    };

    let until = resume + HOUR;
    let early = findings(until - 1);
    assert!(!early.iter().any(|row| matches!(
        row["check"].as_str(),
        Some("overdue_runner_inbox_sends" | "stranded_inbox_items")
    )));
    f.adapter.reconcile_queued(until - 1).await.unwrap();
    assert_eq!(unsettled_warnings(), 0);

    let late = findings(until);
    assert!(late
        .iter()
        .any(|row| row["check"] == "overdue_runner_inbox_sends"));
    assert!(late.iter().any(|row| row["check"] == "stranded_inbox_items"
        && row["samples"]
            .as_array()
            .unwrap()
            .iter()
            .any(|sample| sample["item_id"] == pending)));
    f.adapter.reconcile_queued(until).await.unwrap();
    assert_eq!(unsettled_warnings(), 1);
}
