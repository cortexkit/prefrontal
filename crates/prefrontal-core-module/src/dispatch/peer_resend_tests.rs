// A `peer_send` whose result was lost is sent again. An identical send from
// the same sender to the same recipient, with the same reply link, within ten
// minutes answers with the original pmid and stores nothing new; any change to
// those, or an original older than ten minutes, sends a new message.

fn resend_rows(path: &std::path::Path, body: &str) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM peer_messages WHERE body=?1",
            [body],
            |row| row.get(0),
        )
        .unwrap()
}

fn resend(store: &SharedStore, from: &str, session: &str, target: Value, body: &str) -> Value {
    let mut send = json!({"fromName": from, "fromSessionID": session,
        "fromHarness": "opencode", "body": body});
    for (field, value) in target.as_object().unwrap() {
        send[field] = value.clone();
    }
    let reply = dispatch("enqueue_message", send, store, None).unwrap();
    assert_ne!(reply["outcome"], "refused", "{reply}");
    reply
}

#[test]
fn identical_peer_resend_within_ten_minutes_returns_the_original_pmid() {
    let (store, path) = fresh_store_at("peer-resend-identical");
    let recipient = register_peer_sender(&store, "RIDGE", "ses_ridge");
    register_peer_sender(&store, "CLOVE", "ses_clove");
    // An unregistered sender is matched by its session, a registered one by
    // its agent id.
    for (from, session) in [("MEADOW", "ses_meadow"), ("CLOVE", "ses_clove")] {
        let body = format!("did this arrive from {from}?");
        let first = resend(&store, from, session, json!({"agent": "RIDGE", "send_id": "first"}), &body);
        assert!(first.get("duplicate_of_recent").is_none(), "{first}");
        // A new send id, as a retried tool call has.
        let again = resend(&store, from, session, json!({"agent": "RIDGE", "send_id": "second"}), &body);
        assert_eq!(again["outcome"], "queued", "{again}");
        assert_eq!(again["pmid"], first["pmid"], "{again}");
        assert_eq!(again["duplicate_of_recent"], true, "{again}");
        assert_eq!(again["sent_minutes_ago"], 0, "{again}");
        assert_eq!(resend_rows(&path, &body), 1);
    }
    let queued = store
        .list_agent_deliveries_by_state(Some(&recipient), "accepted_queued")
        .unwrap();
    assert_eq!(queued.len(), 2, "one delivery per sender, none for the resends");
}

#[test]
fn changed_peer_resend_or_an_old_original_sends_a_new_message() {
    let (store, path) = fresh_store_at("peer-resend-changed");
    register_peer_sender(&store, "RIDGE", "ses_ridge");
    register_peer_sender(&store, "OTHER", "ses_other");
    register_peer_sender(&store, "MEADOW", "ses_meadow");
    let send = |target: Value, body: &str| resend(&store, "MEADOW", "ses_meadow", target, body);
    let original = send(json!({"agent": "RIDGE"}), "status?");
    let pmids = [
        send(json!({"agent": "RIDGE"}), "status? again"),
        send(json!({"agent": "OTHER"}), "status?"),
    ];
    for reply in &pmids {
        assert_ne!(reply["pmid"], original["pmid"], "{reply}");
        assert!(reply.get("duplicate_of_recent").is_none(), "{reply}");
    }
    // The same text to the same recipient as a reply is a different message.
    let question = resend(&store, "RIDGE", "ses_ridge", json!({"agent": "MEADOW"}), "question");
    let reply_to = json!({"reply_to_pmid": question["pmid"]});
    let reply = send(reply_to.clone(), "status?");
    assert_ne!(reply["pmid"], original["pmid"], "{reply}");
    assert!(reply.get("duplicate_of_recent").is_none(), "{reply}");
    let reply_again = send(reply_to, "status?");
    assert_eq!(reply_again["pmid"], reply["pmid"], "{reply_again}");
    assert_eq!(reply_again["duplicate_of_recent"], true, "{reply_again}");
    assert_eq!(resend_rows(&path, "status?"), 3);

    // Eleven minutes later the same send is a new message.
    Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE peer_messages SET created_at=created_at-660000 WHERE id=?1",
            [original["pmid"].as_str().unwrap()],
        )
        .unwrap();
    let later = send(json!({"agent": "RIDGE"}), "status?");
    assert_ne!(later["pmid"], original["pmid"], "{later}");
    assert!(later.get("duplicate_of_recent").is_none(), "{later}");
    assert_eq!(resend_rows(&path, "status?"), 4);
}

#[test]
fn identical_peer_resend_to_an_outside_session_returns_the_original_pmid() {
    let (store, path) = fresh_store_at("peer-resend-outside");
    seed_host_session(&store, "ses_outside", "/retained/ses_outside");
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO peer_messages(
                id,from_name,from_session_id,from_harness,to_name,to_session_id,
                to_harness,to_directory,body,urgency,created_at,attempts,
                recipient_origin_dir,recipient_project_id,recipient_project_id_provisional
             ) VALUES ('pm_0000000000ee0002','Outsider','ses_outside','opencode',
                'MEADOW','ses_meadow','opencode','/retained/ses_outside','Hello?',
                'medium',1,0,'/retained/ses_outside','fixture-project',0)",
            [],
        )
        .unwrap();
    let target = json!({"reply_to_pmid": "pm_0000000000ee0002"});
    let first = resend(&store, "MEADOW", "ses_meadow", target.clone(), "Hi, outsider.");
    let again = resend(&store, "MEADOW", "ses_meadow", target, "Hi, outsider.");
    assert_eq!(again["pmid"], first["pmid"], "{again}");
    assert_eq!(again["duplicate_of_recent"], true, "{again}");
    assert_eq!(resend_rows(&path, "Hi, outsider."), 1);
}
