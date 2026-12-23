use super::*;

#[test]
fn hold_uses_open_phase_wire_markers_current_members_and_newer_idle() {
    let f = Fixture::new(true);
    let item = f.notice("plain");
    let attempt = f.claim(std::slice::from_ref(&item)).attempt;
    let id = &attempt.attempt_id;
    let held = || {
        f.store
            .inbox_runner_head_queue_held(&attempt.target, attempt.residence_epoch, 4)
            .unwrap()
    };
    assert!(held(), "a claim reserves a slot before rendering");
    assert!(!f
        .store
        .inbox_runner_head_queue_held(&attempt.target, attempt.residence_epoch + 1, 4)
        .unwrap());

    let set_attempt = |phase: &str, wire: Value| {
        f.conn
            .execute(
                "UPDATE inbox_attempt SET phase=?2, wire_request_json=?3 WHERE attempt_id=?1",
                rusqlite::params![id, phase, wire.to_string()],
            )
            .unwrap();
    };
    for phase in ["ready", "sending"] {
        for (marker, expected) in [
            (json!({"_core_inbox_delivery":"h"}), false),
            (json!({"_core_inbox_delivery":"r"}), false),
            (json!({"_core_inbox_keep":true}), false),
            (
                json!({"_core_inbox_delivery":"q", "_core_inbox_keep":1}),
                true,
            ),
            (json!({}), true),
        ] {
            set_attempt(phase, marker.clone());
            assert_eq!(held(), expected, "{phase}, {marker}");
        }
    }

    f.conn.execute("UPDATE inbox_item SET family='worker_notice',
        source_json=json_set(source_json,'$.delivered_severity','urgent'),runner_next_step=1 WHERE item_id=?1", [&item]).unwrap();
    assert!(
        !held(),
        "the owned urgent member bypasses an unmarked attempt"
    );
    f.conn.execute(
        "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
         SELECT 'inbox-replacement','replacement',target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,'settled',created_at_ms
         FROM inbox_attempt WHERE attempt_id=?1", [id],
    ).unwrap();
    f.conn
        .execute(
            "UPDATE inbox_item SET attempt_id='inbox-replacement' WHERE item_id=?1",
            [&item],
        )
        .unwrap();
    assert!(
        held(),
        "the former member now belongs to a different attempt"
    );
    f.conn
        .execute(
            "UPDATE inbox_item SET attempt_id=?2,state='landed' WHERE item_id=?1",
            [&item, id],
        )
        .unwrap();
    assert!(held(), "a landed member is no longer in flight");

    f.activity(false, attempt.created_at_ms);
    assert!(
        held(),
        "an idle observation must be strictly newer than the claim"
    );
    f.activity(false, attempt.created_at_ms + 1);
    assert!(!held(), "the newer idle observation releases the hold");
}

#[tokio::test]
async fn overdue_plain_inbox_send_releases_one_ordinary_wake_without_resending() {
    let f = Fixture::on_runner(true, "broca", "broca");
    let scheduler = f.scheduler();
    let original = f.notice("original wake still pending at runner");
    let stuck = f.freeze_unreturned(std::slice::from_ref(&original));
    f.conn
        .execute(
            "UPDATE runner_head_observation SET observation_json='{}' WHERE agent_id='head'",
            [],
        )
        .unwrap();
    let next = f.notice("new wake waiting in inbox");
    f.conn
        .execute(
            "UPDATE inbox_item SET family='worker_notice' WHERE item_id=?1",
            [&next],
        )
        .unwrap();
    let returned_at = 16 * 60_000;
    let deadline = returned_at + 15 * 60_000;

    assert!(f.send_due(&scheduler, returned_at - 1).await.is_none());
    f.store
        .inbox_mark_send_returned(&stuck.attempt_id, returned_at)
        .unwrap();
    *f.sender.status.lock().unwrap() = json!({
        "state":"pending", "submission_id":"submission",
        "delivered":{"as":"pending", "ref":"reported-ref", "unrelated":"not logged"},
    });
    let logs = crate::log_capture::LogCapture::default();
    let capture = tracing::subscriber::set_default(logs.clone());
    f.adapter.reconcile_queued(deadline - 1).await.unwrap();
    assert!(f.send_due(&scheduler, deadline - 1).await.is_none());
    assert_eq!(f.item(&next).state, ItemState::Pending);
    assert!(f
        .store
        .inbox_overdue_runner_queue_owners(deadline - 1)
        .unwrap()
        .is_empty());
    f.adapter.reconcile_queued(deadline).await.unwrap();
    f.adapter.reconcile_queued(deadline + 1).await.unwrap();
    drop(capture);

    let sent = f
        .send_due(&scheduler, deadline)
        .await
        .expect("new wake can proceed");
    assert_eq!(sent.send_returned_at_ms, Some(deadline));
    assert_eq!(
        sent.wire_request.as_ref().unwrap()["_core_inbox_delivery"],
        "q"
    );
    assert_eq!(f.item(&next).attempt_id, Some(sent.attempt_id));
    assert_eq!(f.item(&original).state, ItemState::InFlight);
    assert_eq!(
        f.item(&original).attempt_id.as_deref(),
        Some(stuck.attempt_id.as_str())
    );
    let third = f.notice_at("third wake must wait behind the fresh send", deadline + 1);
    assert!(f.send_due(&scheduler, deadline + 61_000).await.is_none());
    assert_eq!(f.item(&third).state, ItemState::Pending);
    let sends = f.sender.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    let prompt = sends[0]["prompt"].as_str().unwrap();
    assert!(prompt.contains("new wake waiting in inbox"));
    assert!(!prompt.contains("original wake still pending at runner"));
    assert!(sends[0].get("delivery").is_none());

    let overdue = f.store.inbox_overdue_runner_queue_owners(deadline).unwrap();
    assert_eq!(overdue.len(), 1);
    assert_eq!(overdue[0].attempt_id, stuck.attempt_id);
    assert_eq!(overdue[0].send_id, stuck.send_id);
    assert_eq!(overdue[0].returned_at_ms, returned_at);

    let warns: Vec<_> = logs
        .entries()
        .into_iter()
        .filter(|(level, line)| {
            *level == tracing::Level::WARN && line.contains("runner inbox send is still unsettled")
        })
        .collect();
    assert_eq!(warns.len(), 1);
    let (_, warning) = &warns[0];
    for field in [
        "agent_id=head",
        &stuck.attempt_id,
        &stuck.send_id,
        "age_ms=900000",
        "last_send_status={",
        r#""state":"pending""#,
        r#""as":"pending""#,
        r#""ref":"reported-ref""#,
    ] {
        assert!(warning.contains(field), "missing {field} in {warning}");
    }
    assert!(!warning.contains("not logged"));
}

#[test]
fn overdue_runner_inbox_finding_clears_after_settlement() {
    use crate::diagnostics_findings::{reply, IdleChecks, Inputs};

    let f = Fixture::on_runner(true, "broca", "broca");
    let stuck = f.freeze(&[f.sibling()]);
    let late = 15 * 60_000 + 6;
    let finding = |now: i64| {
        reply(
            Inputs {
                store: &f.store,
                activity: &crate::session_activity::SessionActivityTracker::default(),
                report: &subc_client_rs::HealthReport::ok(),
                now,
                candidacy: &Default::default(),
                unshipped_settled_work: &[],
            },
            json!({}),
            &IdleChecks {
                awaiting: &|_| false,
                paused: &|_| false,
            },
        )
        .unwrap()["findings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["check"] == "overdue_runner_inbox_sends")
            .cloned()
    };
    let open = finding(late).expect("overdue inbox send is reported");
    assert_eq!(open["count"], 1);
    assert_eq!(
        open["samples"][0],
        json!({
            "agent_id": "head", "attempt_id": stuck.attempt_id,
            "send_id": stuck.send_id, "age_ms": 900_000,
        })
    );
    // The agent still works in its turn, and the runner says that it holds the send.
    assert!(f
        .store
        .inbox_report_progress(&stuck.attempt_id, late)
        .unwrap());
    let minute = 60_000;
    assert!(finding(late).is_none());
    assert!(finding(late + 5 * minute - 1).is_none());
    assert!(finding(late + 5 * minute).is_some(), "the runner is silent");
    let much_later = 6 * 60 * minute + 6;
    assert!(f
        .store
        .inbox_report_progress(&stuck.attempt_id, much_later - 1)
        .unwrap());
    assert!(finding(much_later - 1).is_none());
    assert!(finding(much_later).is_some(), "no turn is that long");
    f.store
        .inbox_receipt(&stuck.attempt_id, &ReceiptOutcome::Landed, much_later)
        .unwrap();
    assert!(finding(much_later).is_none());
}
