use super::tests::{Rig, SHA_2, T0};
use super::*;

#[test]
fn list_cursor_stays_stable_when_a_new_review_arrives_between_pages() {
    let rig = Rig::new("review-list-keyset");
    for (id, at) in [("rv_a", T0), ("rv_b", T0), ("rv_c", T0 + 1)] {
        dispatch_with_id(OP_CREATE, &rig.create_params(id), &rig.store, at, || {
            id.into()
        })
        .unwrap();
    }
    let filter = json!({"agent": "head-a", "open": true, "limit": 1});
    let first = rig.op(OP_LIST, filter.clone(), T0).unwrap();
    assert_eq!(first["reviews"][0]["id"], "rv_c");
    dispatch_with_id(
        OP_CREATE,
        &rig.create_params("new"),
        &rig.store,
        T0 + 2,
        || "rv_new".into(),
    )
    .unwrap();
    let mut next = filter.clone();
    next["cursor"] = first["nextCursor"].clone();
    let second = rig.op(OP_LIST, next.clone(), T0).unwrap();
    assert_eq!(second["reviews"][0]["id"], "rv_b");
    next["cursor"] = second["nextCursor"].clone();
    let third = rig.op(OP_LIST, next, T0).unwrap();
    assert_eq!(third["reviews"][0]["id"], "rv_a");
    assert_eq!(third["nextCursor"], Value::Null);
    assert_eq!(
        rig.op(OP_LIST, filter, T0).unwrap()["reviews"][0]["id"],
        "rv_new"
    );
}

#[test]
fn list_cursor_refuses_changed_filters_and_malformed_values() {
    let rig = Rig::new("review-list-cursor-refusal");
    for id in ["rv_a", "rv_b"] {
        dispatch_with_id(OP_CREATE, &rig.create_params(id), &rig.store, T0, || {
            id.into()
        })
        .unwrap();
    }
    let filter = json!({"agent": "head-a", "open": true,
        "subject": {"kind": "file", "path": rig.plan_path()}, "limit": 1});
    let first = rig.op(OP_LIST, filter.clone(), T0).unwrap();
    for (key, value) in [
        ("agent", json!("head-b")),
        ("open", json!(false)),
        ("subject", json!({"kind": "diff"})),
        ("subject", json!({"kind": "file", "path": "/other.md"})),
        (
            "subject",
            json!({"kind": "file", "path": rig.plan_path(), "computer": "other"}),
        ),
    ] {
        let mut changed = filter.clone();
        changed["cursor"] = first["nextCursor"].clone();
        changed[key] = value;
        let error = rig.op(OP_LIST, changed, T0).unwrap_err();
        assert_eq!(error.code, "invalid_cursor");
        assert_eq!(error.detail.unwrap()["reason"], "filter_mismatch");
    }
    for cursor in [json!(12), json!(""), json!("not-a-cursor"), json!("e30")] {
        let error = rig.op(OP_LIST, json!({"cursor": cursor}), T0).unwrap_err();
        assert_eq!(error.code, "invalid_cursor");
        assert_eq!(error.detail.unwrap()["reason"], "malformed");
    }
}

#[test]
fn list_reports_agent_reply_facts_across_rounds_and_file_title() {
    let rig = Rig::new("review-list-facts");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    let empty = rig.op(OP_LIST, json!({}), T0).unwrap();
    assert_eq!(empty["reviews"][0]["title"], "plan.md");
    assert_eq!(empty["reviews"][0]["agentReplies"], 0);
    assert_eq!(empty["reviews"][0]["lastAgentReplyAtMs"], Value::Null);
    rig.tool(
        "ses-a",
        json!({"action": "reply", "review": "rv_t1", "note": "n1", "text": "Agent one"}),
        T0 + 1,
    )
    .unwrap();
    rig.op(
        OP_ROUND,
        json!({"review": "rv_t1", "version": SHA_2, "sendId": "round2",
        "notes": [{"clientNoteId": "new", "kind": "comment", "text": "Round two"}]}),
        T0 + 2,
    )
    .unwrap();
    rig.tool(
        "ses-a",
        json!({"action": "reply", "review": "rv_t1", "note": "n4", "text": "Agent two"}),
        T0 + 3,
    )
    .unwrap();
    rig.op(
        OP_RESPOND,
        json!({"review": "rv_t1", "note": "n4", "text": "User reply", "sendId": "u1"}),
        T0 + 4,
    )
    .unwrap();
    let list = rig.op(OP_LIST, json!({}), T0).unwrap();
    assert_eq!(list["reviews"][0]["agentReplies"], 2);
    assert_eq!(list["reviews"][0]["lastAgentReplyAtMs"], T0 + 3);
}

#[test]
fn list_diff_title_names_the_repository_and_short_commit_range() {
    let rig = Rig::new("review-list-diff-title");
    let repository = rig.dir.join("my-repository");
    let (base, head) = super::tests::fixture_repository(&repository);
    let params = super::tests::diff_create_params(&repository, &base, &head);
    rig.op(OP_CREATE, params, T0).unwrap();
    let list = rig.op(OP_LIST, json!({}), T0).unwrap();
    assert_eq!(
        list["reviews"][0]["title"],
        format!("my-repository {}..{}", &base[..7], &head[..7])
    );
}
