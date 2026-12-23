use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::inbox::{InboxTarget, ReceiptOutcome};

const CLARIFICATION_SESSION: &str = "session-placeholder";
const CLARIFICATION_HEAD: &str = "head-placeholder";

fn record_clarification_ask(state: &CoreState, id: &str) {
    state
        .store
        .register_inbox_test_head(CLARIFICATION_HEAD, "opencode", CLARIFICATION_SESSION)
        .unwrap();
    crate::dispatch::dispatch(
        "ask.record",
        json!({"requestID":id,"recipientKind":"user","askerSessionID":CLARIFICATION_SESSION,
            "question":"Placeholder question?","askedAt":1000}),
        &state.store,
        None,
    )
    .unwrap();
}

fn send_thread_clarification(
    state: &CoreState,
    id: &str,
    index: usize,
    counted_only: bool,
) -> (String, String) {
    use prefrontal_core_store::inbox::{
        ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, InboxClaim,
        RenderedMember,
    };

    let store = &state.store;
    let key = format!("user_clarification:{id}:{index}");
    let item_id: String = store
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT item_id FROM inbox_item WHERE idempotency_key=?1",
                [&key],
                |row| row.get(0),
            )
        })
        .unwrap();
    let target = InboxTarget::Head(CLARIFICATION_HEAD.to_owned());
    let epoch = store
        .inbox_target_residence(&target)
        .unwrap()
        .unwrap()
        .epoch;
    let claim = store
        .inbox_claim(&InboxClaim {
            target,
            candidate_ids: vec![item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: epoch,
            observation: ActivityObservation {
                boot_id: "placeholder".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: 3000,
        })
        .unwrap();
    let ClaimReply::Claimed(claim) = claim else {
        panic!("clarification {key} not claimable: {claim:?}");
    };
    let attempt = claim.attempt.attempt_id;
    assert_eq!(
        store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: attempt.clone(),
                members: vec![RenderedMember {
                    item_id: item_id.clone(),
                    kept: true,
                    render_failed: false,
                    counted_only,
                }],
                bytes: b"placeholder".to_vec(),
                bytes_hash: "placeholder".into(),
                wire_request: json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: 3000,
            })
            .unwrap(),
        BytesReply::Ready
    );
    assert!(store.inbox_mark_sending(&attempt, 3000).unwrap());
    (item_id, attempt)
}

fn pin_ask_thread_delivered_vectors(files: BTreeMap<&str, Value>) {
    use sha2::{Digest, Sha256};

    let root = std::env::var_os("PREFRONTAL_VECTOR_OUTPUT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors"));
    let dir = root.join("ask-thread-delivered-v1");
    let update = std::env::var_os("UPDATE_ASK_THREAD_DELIVERED_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut sums = String::new();
    for (name, mut value) in files {
        placeholders(&mut value);
        counters_neutral(&mut value);
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
        if update {
            std::fs::write(dir.join(name), &bytes).unwrap();
        }
        assert_eq!(std::fs::read_to_string(dir.join(name)).unwrap(), bytes);
    }
    let manifest = dir.join("SHA256SUMS");
    if update {
        std::fs::write(&manifest, &sums).unwrap();
    }
    assert_eq!(std::fs::read_to_string(manifest).unwrap(), sums);
}

#[tokio::test]
async fn ask_thread_delivered_vectors_capture_landing_and_late_receipts() {
    use prefrontal_core_store::presence_delivery::AskPresenceTarget;

    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    let id = "ask:thread-delivered-placeholder";
    record_clarification_ask(&state, id);
    let edit = crate::dispatch::dispatch(
        "ask.update_user_ask",
        json!({"requestID":id,"askerSessionID":CLARIFICATION_SESSION,"question":"Placeholder question, revised?",
            "at":1500}),
        store,
        None,
    )
    .unwrap();
    assert_eq!(edit["status"], "updated");
    store
        .record_presence_delivery(
            "ask",
            id,
            "",
            "desktop",
            1600,
            Some(&AskPresenceTarget::Revision(2)),
        )
        .unwrap();
    store
        .request_ask_clarification(id, "Placeholder words from the person.", 2000)
        .unwrap();
    store
        .append_ask_context_with_artifacts(id, "Placeholder reply from the agent.", &[], &[], 0, 2000)
        .unwrap();

    let phone = rig.phone(29).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    // The same words a second later are a new entry; with the same time they
    // would be the first one sent again.
    store
        .request_ask_clarification(id, "Placeholder words from the person.", 3000)
        .unwrap();
    let pending = ask_thread_capture(&mut rig, phone, corr, id).await;
    let pending_row = served_row(&pending["get"]);
    assert_eq!(pending_row["thread"][0]["text"], pending_row["thread"][2]["text"]);
    assert_eq!(pending_row["thread"][1]["who"], "agent");
    assert!(pending_row["thread"][0].get("deliveredMs").is_none());
    assert_eq!(pending_row["revision"], 2);
    assert_eq!(pending_row["updatedAtMs"], 1500);
    assert_eq!(
        pending_row["revisionDeliver"],
        json!({"revision": 2, "deliver": "desktop"})
    );

    let (item, attempt) = send_thread_clarification(&state, id, 2, false);
    store
        .inbox_receipt(&attempt, &ReceiptOutcome::Landed, 4000)
        .unwrap();
    assert_eq!(
        store.inbox_get(&item).unwrap().unwrap().state,
        ItemState::Landed
    );
    let landed = ask_thread_capture(&mut rig, phone, corr, id).await;
    assert!(
        cursor_seq(&landed["watch_pending_for_user"])
            > cursor_seq(&pending["watch_pending_for_user"])
    );
    let mut expected = pending_row;
    expected["thread"][2]["deliveredMs"] = json!(4000);
    assert_eq!(served_row(&landed["get"]), expected);

    let (item, attempt) = send_thread_clarification(&state, id, 0, false);
    store
        .inbox_receipt(&attempt, &ReceiptOutcome::Unknown, 4100)
        .unwrap();
    assert_eq!(
        store.inbox_get(&item).unwrap().unwrap().state,
        ItemState::Unconfirmed
    );
    // Appending context gives the watch a change frame while the older entry is unconfirmed.
    store
        .append_ask_context_with_artifacts(id, "Placeholder reply from the agent.", &[], &[], 0, 4200)
        .unwrap();
    let unconfirmed = ask_thread_capture(&mut rig, phone, corr, id).await;
    assert!(unconfirmed["get"]["thread"][0].get("deliveredMs").is_none());

    store
        .inbox_receipt(&attempt, &ReceiptOutcome::Landed, 1999)
        .unwrap();
    assert_eq!(
        store.inbox_get(&item).unwrap().unwrap().state,
        ItemState::Landed
    );
    let resolved = ask_thread_capture(&mut rig, phone, corr, id).await;
    let mut expected = served_row(&unconfirmed["get"]);
    expected["thread"][0]["deliveredMs"] = json!(2000);
    assert_eq!(served_row(&resolved["get"]), expected);
    store
        .inbox_receipt(&attempt, &ReceiptOutcome::Landed, 5000)
        .unwrap();
    let repeated = rig
        .read(phone, "ask.get", json!({"requestID":id}))
        .await
        .unwrap();
    assert_eq!(served_row(&repeated), expected);

    rig.module.shutdown().await;
    pin_ask_thread_delivered_vectors(BTreeMap::from([
        ("mixed-thread-not-landed.json", pending),
        ("watch-change-landed.json", landed),
        ("unconfirmed.json", unconfirmed),
    ]));
}

#[tokio::test]
async fn ask_thread_delivered_ms_is_omitted_for_summary_and_retirement() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    let id = "ask-summary-placeholder";
    record_clarification_ask(&state, id);
    store
        .request_ask_clarification(id, "Placeholder words from the person.", 2000)
        .unwrap();
    let (item, attempt) = send_thread_clarification(&state, id, 0, true);
    store
        .inbox_receipt(&attempt, &ReceiptOutcome::Landed, 4000)
        .unwrap();
    let summary = store.inbox_get(&item).unwrap().unwrap();
    assert_eq!(summary.state, ItemState::Landed);
    assert_eq!(summary.landing_kind.as_deref(), Some("summary"));

    store
        .request_ask_clarification(id, "Placeholder words from the person.", 3000)
        .unwrap();
    let (item, attempt) = send_thread_clarification(&state, id, 1, false);
    assert_eq!(
        store
            .inbox_retire_attempt_undeliverable(&attempt, "placeholder", "placeholder", 4000)
            .unwrap(),
        1
    );
    assert_eq!(
        store.inbox_get(&item).unwrap().unwrap().state,
        ItemState::Retired
    );

    let phone = rig.phone(30).await;
    let get = rig
        .read(phone, "ask.get", json!({"requestID":id}))
        .await
        .unwrap();
    let thread = get["thread"].as_array().unwrap();
    assert_eq!(thread.len(), 2);
    assert!(thread
        .iter()
        .all(|entry| entry.get("deliveredMs").is_none()));
    rig.module.shutdown().await;
}
