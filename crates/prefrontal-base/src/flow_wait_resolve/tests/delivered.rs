use super::*;
use crate::flow_sinks::{dispatch_test, DIGEST_OP, STATUS_OP};
use crate::status_line::StatusLineHolder;
use prefrontal_core_store::inbox::{
    ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, InboxClaim,
    InboxTarget, ReceiptOutcome, RenderedMember,
};

const FLOW: &str = "installed-directly";
const REFERENCE: &str = "flow:installed-directly";

fn digest(store: &AlfonsoCoreStore, agent: &str, run: &str, now: i64) -> String {
    let reply = dispatch_test(
        store,
        &StatusLineHolder::default(),
        Some("reserved:basal"),
        DIGEST_OP,
        json!({
            "flow_id": FLOW, "flow_version": 1, "run_id": run, "call_position": 0,
            "agent": agent, "action": "wake", "due_at": now, "created_at": now,
            "item": {"title": "Digest", "body": "Scheduled result", "data": {}, "links": []},
        }),
        now as u64,
    )
    .unwrap();
    assert_eq!(reply["disposition"], "stored");
    reply["fire_id"].as_str().unwrap().to_owned()
}

fn land(store: &AlfonsoCoreStore, agent: &str, item: String, now: i64) -> String {
    let ClaimReply::Claimed(claim) = store
        .inbox_claim(&InboxClaim {
            target: InboxTarget::Head(agent.into()),
            candidate_ids: vec![item.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 1,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: now,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: now - 2,
        })
        .unwrap()
    else {
        panic!("expected a digest claim");
    };
    let attempt = claim.attempt.attempt_id;
    assert_eq!(
        store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: attempt.clone(),
                members: vec![RenderedMember {
                    item_id: item,
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                }],
                bytes: b"digest".to_vec(),
                bytes_hash: "hash".into(),
                wire_request: json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: now - 1,
            })
            .unwrap(),
        BytesReply::Ready
    );
    assert!(store.inbox_mark_sending(&attempt, now - 1).unwrap());
    assert_eq!(
        store
            .inbox_receipt(&attempt, &ReceiptOutcome::Landed, now)
            .unwrap()
            .changed_items,
        1
    );
    attempt
}

#[test]
fn flow_wait_accepts_an_external_flow_targeting_the_owner() {
    let (_dir, store, _conn) = fixture();
    digest(&store, "ag_wait", "first", 5);
    wait_lane(&store, &owner(), "Daily flow", REFERENCE).unwrap();
    assert_eq!(waits(&state(&store))[0]["ref_state"], "pending");
}

#[test]
fn flow_wait_refuses_an_external_flow_targeting_someone_else() {
    let (_dir, store, _conn) = fixture();
    digest(&store, "ag_other", "first", 5);
    let error = wait_lane(&store, &owner(), "Other head's flow", REFERENCE).unwrap_err();
    assert!(error.contains("board_wait_flow_not_owned"), "{error}");
    assert!(error.contains("timer or watch flow you started"), "{error}");
    assert!(error.contains("catalog flow copies"), "{error}");
    assert!(
        error.contains("a flow that has already delivered to you"),
        "{error}"
    );
}

#[test]
fn flow_wait_resolves_on_the_owners_next_confirmed_digest_landing() {
    let (_dir, store, _conn) = fixture();
    let initial = digest(&store, "ag_wait", "first", 4);
    let old_attempt = land(&store, "ag_wait", initial, 8);
    wait_lane(&store, &owner(), "Wait for next digest", REFERENCE).unwrap();
    store
        .inbox_receipt(&old_attempt, &ReceiptOutcome::Landed, 11)
        .unwrap();
    let other = digest(&store, "ag_other", "second", 12);
    land(&store, "ag_other", other, 16);
    let next = digest(&store, "ag_wait", "third", 18);
    assert_eq!(waits(&state(&store))[0]["ref_state"], "pending");
    land(&store, "ag_wait", next, 22);
    let result = &waits(&state(&store))[0];
    assert_eq!(result["ref_terminal_at_ms"], 22);
    assert_eq!(result["resolution"], "met");
}

#[test]
fn flow_wait_survives_finished_digest_retention() {
    let (_dir, store, conn) = fixture();
    let item = digest(&store, "ag_wait", "first", 4);
    let landed_at = 8;
    land(&store, "ag_wait", item.clone(), landed_at);
    wait_lane(&store, &owner(), "Daily flow", REFERENCE).unwrap();
    let before = state(&store);
    let lane = &before["laneBlocks"][0]["id"];
    assert_eq!(waits(&before)[0]["ref_state"], "pending");

    let now = landed_at + 30 * 24 * 60 * 60 * 1000 + 1;
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    // The retention pass has a time budget and may defer the deletion.
    for _ in 0..8 {
        if store.prune_inbox_finished_items(now).unwrap() > 0 {
            break;
        }
    }
    let remaining: i64 = conn
        .query_row(
            "SELECT count(*) FROM inbox_item WHERE item_id=?1",
            [&item],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(remaining, 0, "the landed digest must be pruned");

    let reply = store.board_owner_update(&owner(), &BoardUpdateInput {
        ops: vec![json!({"op":"lane","lane":{"id":lane,"title":"Daily flow","status":"Still waiting","items":[{"text":"Ship it","state":"blocked","wait":{"ref":REFERENCE}}]}})],
        now: Some(now),
    }).unwrap();
    assert_eq!(reply.refused_count, 0, "{:?}", reply.results);
    assert_eq!(waits(&state(&store))[0]["ref_state"], "pending");
}

#[test]
fn flow_wait_accepts_and_resolves_on_new_status_publications() {
    let (_dir, store, _conn) = fixture();
    let holder = StatusLineHolder::default();
    let status = |revision, now| {
        dispatch_test(
            &store,
            &holder,
            Some("reserved:basal"),
            STATUS_OP,
            json!({"flow_id": FLOW, "flow_version": 1, "agent": "ag_wait",
                   "text": "Daily result", "ttl_ms": 60000, "revision": revision}),
            now,
        )
        .unwrap()
    };
    assert_eq!(status(2, 5)["disposition"], "published");
    wait_lane(&store, &owner(), "Wait for next status", REFERENCE).unwrap();
    assert_eq!(status(2, 11)["replayed"], true);
    assert_eq!(status(1, 12)["accepted_revision"], 2);
    assert_eq!(waits(&state(&store))[0]["ref_state"], "pending");
    status(3, 13);
    let result = &waits(&state(&store))[0];
    assert_eq!(result["ref_terminal_at_ms"], 13);
    assert_eq!(result["resolution"], "met");
}
