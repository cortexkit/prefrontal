use super::*;
use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

#[test]
fn entorhinal_remote_head_stays_pending_without_failure_or_notice_and_resumes_on_return() {
    let f = Fixture::new();
    let item = f.post("remote-head", Attention::Wake);
    let mut claim = EntorhinalResidence {
        agent_id: HEAD.into(),
        status: "held_elsewhere".into(),
        holder: Some("other".into()),
        holder_box: None,
        holder_name: None,
        epoch: 1,
        observed_at_ms: 10,
    };
    f.store.record_entorhinal_residence(&claim).unwrap();
    let request = InboxClaim {
        target: head(),
        candidate_ids: vec![item.clone()],
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: 1,
        observation: ActivityObservation {
            boot_id: "boot".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        ride_only_ids: vec![],
        now_ms: 10,
    };
    assert_eq!(
        f.store.inbox_claim(&request).unwrap(),
        ClaimReply::Unavailable
    );
    let notices_before: i64 = f
        .conn
        .query_row("SELECT count(*) FROM user_notice", [], |r| r.get(0))
        .unwrap();
    let report = f.scheduler().run_pass(10).unwrap();
    assert_eq!(report.failures, 0);
    assert_eq!(report.claimed, 0);
    assert_eq!(report.sent, 0);
    assert_eq!(f.item(&item).state, ItemState::Pending);
    assert_eq!(f.attempts(), 0);
    assert!(f.adapter.sent.lock().unwrap().is_empty());
    assert_eq!(busy_notes(&f), 0);
    let notices_after: i64 = f
        .conn
        .query_row("SELECT count(*) FROM user_notice", [], |r| r.get(0))
        .unwrap();
    assert_eq!(notices_after, notices_before);
    claim.status = "held_here".into();
    claim.epoch = 2;
    f.store.record_entorhinal_residence(&claim).unwrap();
    let report = f.scheduler().run_pass(70_000).unwrap();
    assert_eq!(report.failures, 0);
    assert_eq!(report.sent, 1);
    assert_eq!(f.attempts(), 1);
}

#[test]
fn entorhinal_archived_head_stays_queued_without_local_delivery_or_handoff() {
    let f = Fixture::new();
    let item = f.post("archived-head", Attention::Wake);
    let mut claim = EntorhinalResidence {
        agent_id: HEAD.into(),
        status: "held_elsewhere".into(),
        holder: Some("other".into()),
        holder_box: Some("22222222222222222222222222222222".into()),
        holder_name: None,
        epoch: 1,
        observed_at_ms: 10,
    };
    f.store.record_entorhinal_residence(&claim).unwrap();
    assert_eq!(f.store.fed_candidates(0, 10).unwrap().len(), 1);
    claim.status = "archived".into();
    claim.holder = None;
    claim.holder_box = None;
    claim.epoch = 2;
    f.store.record_entorhinal_residence(&claim).unwrap();

    for now in [10, 70_000] {
        let report = f.scheduler().run_pass(now).unwrap();
        assert_eq!((report.claimed, report.sent, report.failures), (0, 0, 0));
        assert!(f.store.fed_candidates(0, now).unwrap().is_empty());
        assert_eq!(f.item(&item).state, ItemState::Pending);
    }
    assert_eq!(f.attempts(), 0);
    assert!(f.adapter.sent.lock().unwrap().is_empty());
}
