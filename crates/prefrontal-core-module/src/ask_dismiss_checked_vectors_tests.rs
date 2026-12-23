//! Samples for `ask.resolve_user_ask_checked`, the Dismiss that names the
//! question revision the app showed. Every call goes through the real
//! management handler on an attested paired-phone route.

use super::*;
use prefrontal_core::ask::store::AskStore;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const ASKED_AT: i64 = 1_000;
const REVISED_AT: i64 = 1_500;
const CLOSED_AT: i64 = 2_000;

fn ask_input(id: &str, asker: &str, question: &str) -> RecordAskInput {
    RecordAskInput {
        request_id: Some(id.into()),
        recipient_kind: AskRecipientKind::User,
        asker_session_id: asker.into(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: None,
        question: question.into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: None,
        asked_at: Some(ASKED_AT),
    }
}

fn sample(method: &str, params: &Value, reply: &Value) -> Value {
    json!({"request": {"method": method, "params": params}, "reply": reply})
}

#[tokio::test]
async fn ask_dismiss_checked_vectors_match_real_handler() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let store = &state.store;
    let session = &route.session;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 1071, "fed-phone:dismiss-checked").await;
    let mut samples = BTreeMap::new();
    let mut replacements = vec![(session.clone(), "<asking-session>".to_string())];
    let agent = match store.resolve_live_agent_id_by_session_id(session).unwrap() {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("head did not resolve: {other:?}"),
    };
    replacements.push((agent, "<asking-agent>".into()));

    // A question that was never edited is listed and read without a
    // `revision` member, which means revision 1, and dismisses at 1.
    let never = "ask-never-edited";
    store
        .record(&ask_input(
            never,
            session,
            "Should I rerun the nightly build?",
        ))
        .unwrap();
    let params = json!({});
    let listed = wire(&mut module, phone, "ask.list_pending_for_user", &params).await;
    let rows = listed["result"].as_array().expect("pending list");
    assert_eq!(rows.len(), 1, "{listed}");
    assert_eq!(rows[0]["requestID"], never);
    assert!(rows[0].get("revision").is_none(), "{listed}");
    // The phone watch stamps each read with this store's random incarnation.
    if let Some(incarnation) = rows[0]["asOf"]["incarnation"].as_str() {
        replacements.push((incarnation.into(), "<store-incarnation>".into()));
    }
    samples.insert(
        "never-edited-list.json",
        sample("ask.list_pending_for_user", &params, &listed),
    );
    let params = json!({"requestID": never});
    let read = wire(&mut module, phone, "ask.get", &params).await;
    assert!(read["result"].get("revision").is_none(), "{read}");
    samples.insert("never-edited-read.json", sample("ask.get", &params, &read));
    let params = json!({"requestID": never, "expectedRevision": 1,
        "resolution": "Ran it by hand.", "at": CLOSED_AT});
    let reply = wire(&mut module, phone, "ask.resolve_user_ask_checked", &params).await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    assert_eq!(reply["result"]["request"]["canceledAt"], CLOSED_AT);
    samples.insert(
        "dismiss-never-edited-at-1.json",
        sample("ask.resolve_user_ask_checked", &params, &reply),
    );

    // The asking agent revises a question to revision 2.
    let revised = "ask-revised";
    store
        .record(&ask_input(revised, session, "Deploy the release now?"))
        .unwrap();
    let updated = crate::dispatch::dispatch(
        "ask.update_user_ask",
        json!({"requestID": revised, "askerSessionID": session,
            "question": "Deploy the release despite the failing smoke test?", "at": REVISED_AT}),
        store,
        None,
    )
    .unwrap();
    assert_eq!(updated["request"]["revision"], 2, "{updated}");
    let unchanged = store.get(revised).unwrap().unwrap();

    // A missing or malformed revision is refused before the ask is read.
    for (name, revision) in [
        ("refused-missing.json", None),
        ("refused-null.json", Some(Value::Null)),
        ("refused-zero.json", Some(json!(0))),
    ] {
        let mut params =
            json!({"requestID": revised, "resolution": "Not needed.", "at": CLOSED_AT});
        if let Some(revision) = revision {
            params["expectedRevision"] = revision;
        }
        let reply = wire(&mut module, phone, "ask.resolve_user_ask_checked", &params).await;
        assert_eq!(reply["code"], "invalid_request", "{name}: {reply}");
        assert_eq!(store.get(revised).unwrap().unwrap(), unchanged, "{name}");
        samples.insert(
            name,
            sample("ask.resolve_user_ask_checked", &params, &reply),
        );
    }

    // A Dismiss for the revision the app showed before the edit is refused
    // with the current question, and the question stays pending.
    let params = json!({"requestID": revised, "expectedRevision": 1,
        "resolution": "Not needed.", "at": CLOSED_AT});
    let reply = wire(&mut module, phone, "ask.resolve_user_ask_checked", &params).await;
    assert_eq!(reply["result"]["ok"], false, "{reply}");
    assert_eq!(reply["result"]["code"], "ask_revised", "{reply}");
    assert_eq!(reply["result"]["request"]["revision"], 2, "{reply}");
    assert_eq!(store.get(revised).unwrap().unwrap(), unchanged);
    samples.insert(
        "dismiss-stale-refused.json",
        sample("ask.resolve_user_ask_checked", &params, &reply),
    );
    let read_params = json!({"requestID": revised});
    let read = wire(&mut module, phone, "ask.get", &read_params).await;
    let row = &read["result"];
    assert_eq!(row["revision"], 2, "{read}");
    assert!(
        row["answer"].is_null() && row["canceledAt"].is_null(),
        "{read}"
    );
    samples.insert(
        "read-after-stale.json",
        sample("ask.get", &read_params, &read),
    );

    let params = json!({"requestID": revised, "expectedRevision": 2,
        "resolution": "Not needed.", "at": CLOSED_AT});
    let reply = wire(&mut module, phone, "ask.resolve_user_ask_checked", &params).await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    assert_eq!(reply["result"]["request"]["revision"], 2, "{reply}");
    assert_eq!(reply["result"]["request"]["canceledAt"], CLOSED_AT);
    samples.insert(
        "dismiss-revised-at-2.json",
        sample("ask.resolve_user_ask_checked", &params, &reply),
    );

    // An ordinary answer with two ordered photos and an explicit revision,
    // beside the attachment sample set's `answer-two-photos.json`.
    let photos = "ask-photos";
    store
        .record(&ask_input(
            photos,
            session,
            "Does the label print correctly?",
        ))
        .unwrap();
    let first = super::ask_photos::upload(
        &mut module,
        phone,
        "image/png",
        b"\x89PNG first photo",
        true,
    )
    .await;
    let second = super::ask_photos::upload(
        &mut module,
        phone,
        "image/jpeg",
        b"\xff\xd8second photo",
        true,
    )
    .await;
    replacements.push((first.clone(), "<photo-1>".into()));
    replacements.push((second.clone(), "<photo-2>".into()));
    let params = json!({"requestID": photos, "answer": "Here are the photos.",
        "answeredAt": CLOSED_AT, "expectedRevision": 1, "attachments": [
            {"attachment_id": first, "filename": "first.png"},
            {"attachment_id": second, "filename": "second.jpg"}]});
    let reply = wire(&mut module, phone, "ask.persist_answer", &params).await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    let attachments = reply["result"]["request"]["answerAttachments"]
        .as_array()
        .expect("answer attachments");
    assert_eq!(attachments.len(), 2, "{reply}");
    for (index, (part, title)) in attachments
        .iter()
        .zip(["first.png", "second.jpg"])
        .enumerate()
    {
        assert_eq!(part["title"], title, "{reply}");
        replacements.push((
            part["artifactId"].as_str().unwrap().into(),
            format!("<artifact-{}>", index + 1),
        ));
    }
    samples.insert(
        "answer-two-photos-expected-revision.json",
        sample("ask.persist_answer", &params, &reply),
    );

    module.shutdown().await;
    finish(samples, replacements);
}

/// Compare each sample, after replacing generated ids with markers, against
/// the checked-in copy. `UPDATE_ASK_DISMISS_CHECKED_VECTORS` rewrites them
/// instead, into `ASK_DISMISS_CHECKED_VECTOR_OUTPUT` when that is set.
fn finish(samples: BTreeMap<&str, Value>, mut replacements: Vec<(String, String)>) {
    replacements.sort_by_key(|(value, _)| std::cmp::Reverse(value.len()));
    let root = std::env::var_os("ASK_DISMISS_CHECKED_VECTOR_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/ask-dismiss-checked-v1")
        });
    let update = std::env::var_os("UPDATE_ASK_DISMISS_CHECKED_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in samples {
        let mut bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        for (from, to) in &replacements {
            bytes = bytes.replace(from, to);
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
        if update {
            std::fs::write(root.join(name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join(name)).unwrap_or_default(),
            bytes,
            "sample drifted: {name}"
        );
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap_or_default(),
        sums
    );
}
