fn ask_thread_plan(
    state: &CoreState,
    method: &str,
    params: Value,
) -> prefrontal_core_module::push_sender::PlannedAskPush {
    let result = crate::dispatch::dispatch(method, params.clone(), &state.store, None).unwrap();
    let plans = crate::plan_ask_transition_pushes(&state.store, method, &params, &result).unwrap();
    assert_eq!(plans.len(), 1, "{result}");
    plans.into_iter().next().unwrap()
}

async fn ask_thread_capture(rig: &mut Rig, phone: RouteHandle, corr: u64, id: &str) -> Value {
    let notice = rig.next(phone, corr).await.notice();
    assert_eq!(notice["kind"], "changes");
    assert_eq!(changed_ids(&notice), vec![id.to_owned()]);
    let get = rig
        .read(phone, "ask.get", json!({"requestID":id}))
        .await
        .unwrap();
    let mut expected = served_row(&get);
    pending_ask_row(&mut expected);
    assert_eq!(expected, notice["changed"][0]["row"]);
    json!({"get":get,"watch_pending_for_user":notice})
}

fn ask_thread_pin_vectors(files: BTreeMap<&str, Value>) {
    use sha2::{Digest, Sha256};
    let dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/ask-thread-deliver-v1");
    let print = std::env::var_os("PRINT_ASK_THREAD_DELIVER_VECTORS").is_some();
    let update = std::env::var_os("UPDATE_ASK_THREAD_DELIVER_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut sums = String::new();
    for (name, mut value) in files {
        placeholders(&mut value);
        counters_neutral(&mut value);
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
        if print {
            println!(
                "ASK_THREAD_DELIVER_VECTOR {name} {}",
                serde_json::to_string(&value).unwrap()
            );
        } else {
            if update {
                std::fs::write(dir.join(name), &bytes).unwrap();
            }
            assert_eq!(std::fs::read_to_string(dir.join(name)).unwrap(), bytes);
        }
    }
    if !print {
        if update {
            std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

fn ask_thread_decide(
    state: &CoreState,
    plan: &prefrontal_core_module::push_sender::PlannedAskPush,
    deliver: &str,
) {
    state
        .store
        .record_presence_delivery(
            "ask",
            &plan.ask.request_id,
            "",
            deliver,
            5000,
            plan.presence_target.as_ref(),
        )
        .unwrap();
}

#[tokio::test]
async fn ask_thread_deliver_vectors_capture_entry_and_revision_decisions() {
    use prefrontal_core_store::presence_delivery::AskPresenceTarget;
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(19).await;
    let id = "ask-thread-placeholder";
    record_user_ask(&state, id, "session-placeholder");
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    state
        .store
        .request_ask_clarification(id, "placeholder-user-entry", 2000)
        .unwrap();
    rig.next(phone, corr).await.notice();
    let append = |text: &str| {
        ask_thread_plan(
            &state,
            "ask.append_context",
            json!({"requestID":id,"callerSession":"session-placeholder","text":text,"atMs":3000}),
        )
    };
    let first = append("placeholder-agent-entry-one");
    rig.next(phone, corr).await.notice();
    let second = append("placeholder-agent-entry-two");
    assert_eq!(
        first.presence_target,
        Some(AskPresenceTarget::ThreadEntry(1))
    );
    assert_eq!(
        second.presence_target,
        Some(AskPresenceTarget::ThreadEntry(2))
    );
    let mut files = BTreeMap::new();
    let absent = ask_thread_capture(&mut rig, phone, corr, id).await;
    assert!(absent["get"]["thread"][1].get("deliver").is_none());
    assert!(absent["get"]["thread"][2].get("deliver").is_none());
    let legacy =
        serde_json::from_value::<prefrontal_core::ask::types::AskRequest>(absent["get"].clone())
            .unwrap();
    let absent_cursor = cursor_seq(&absent["watch_pending_for_user"]);
    files.insert("reply-undecided.json", absent);
    ask_thread_decide(&state, &second, "phone");
    let phone_decided = ask_thread_capture(&mut rig, phone, corr, id).await;
    let phone_cursor = cursor_seq(&phone_decided["watch_pending_for_user"]);
    assert!(phone_cursor > absent_cursor);
    assert_eq!(phone_decided["get"]["deliver"], "phone");
    assert!(phone_decided["get"]["thread"][1].get("deliver").is_none());
    assert_eq!(phone_decided["get"]["thread"][2]["deliver"], "phone");
    assert_eq!(
        serde_json::from_value::<prefrontal_core::ask::types::AskRequest>(
            phone_decided["get"].clone()
        )
        .unwrap(),
        legacy
    );
    files.insert("reply-phone.json", phone_decided);
    ask_thread_decide(&state, &first, "desktop");
    let desktop_decided = ask_thread_capture(&mut rig, phone, corr, id).await;
    assert!(cursor_seq(&desktop_decided["watch_pending_for_user"]) > phone_cursor);
    assert_eq!(desktop_decided["get"]["deliver"], "desktop");
    assert_eq!(desktop_decided["get"]["thread"][1]["deliver"], "desktop");
    assert_eq!(desktop_decided["get"]["thread"][2]["deliver"], "phone");
    assert!(desktop_decided["get"].get("revisionDeliver").is_none());
    assert!(desktop_decided["get"]["thread"][0].get("deliver").is_none());
    files.insert("reply-desktop.json", desktop_decided);
    state
        .store
        .record_presence_delivery(
            "ask",
            id,
            "",
            "desktop",
            5000,
            Some(&AskPresenceTarget::ThreadEntry(0)),
        )
        .unwrap();
    let user = rig
        .read(phone, "ask.get", json!({"requestID":id}))
        .await
        .unwrap();
    assert!(user["thread"][0].get("deliver").is_none());
    rig.cancel(phone, corr).await;
    assert!(matches!(rig.next(phone, corr).await, Reply::End));
    let form_id = "ask-revision-placeholder";
    let input = serde_json::from_value(json!({"requestID":form_id,"recipientKind":"user",
        "askerSessionID":"session-placeholder","question":"placeholder-form-title","askedAt":1000}))
    .unwrap();
    let form = state.store.record_form_with_attachments_and_artifacts(&input,
        &json!("placeholder-form-title"),
        &json!([{"id":"first","kind":"text","title":"placeholder-first-question","recommended":"placeholder-answer"}]),
        &[], &[], 0).unwrap();
    let initial = crate::plan_ask_transition_pushes(
        &state.store,
        "ask.record",
        &json!({}),
        &json!({"request":state.store.ask_wire_projection(&form).unwrap()}),
    )
    .unwrap()
    .remove(0);
    assert_eq!(
        initial.presence_target,
        Some(AskPresenceTarget::Revision(1))
    );
    ask_thread_decide(&state, &initial, "desktop");
    assert_eq!(
        state.store.ask_wire_projection(&form).unwrap()["revisionDeliver"],
        json!({"revision":1,"deliver":"desktop"})
    );
    state
        .store
        .persist_form_answers_by_at_revision(
            form_id,
            &json!({"first":"placeholder-answer"}),
            2000,
            None,
            Some(1),
        )
        .unwrap();
    let follow_up = ask_thread_plan(
        &state,
        "ask.update_user_ask",
        json!({
        "requestID":form_id,"askerSessionID":"session-placeholder","followUp":true,
        "questions":[{"id":"second","kind":"text","title":"placeholder-second-question","recommended":"placeholder-answer"}],
        "expectedRevision":1,"at":3000}),
    );
    assert_eq!(
        follow_up.presence_target,
        Some(AskPresenceTarget::Revision(2))
    );
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    ask_thread_decide(&state, &follow_up, "desktop");
    let revision_decided = ask_thread_capture(&mut rig, phone, corr, form_id).await;
    let revision_cursor = cursor_seq(&revision_decided["watch_pending_for_user"]);
    assert_eq!(revision_decided["get"]["revision"], 2);
    assert_eq!(
        revision_decided["get"]["revisionDeliver"],
        json!({"revision":2,"deliver":"desktop"})
    );
    files.insert("revision-desktop.json", revision_decided);
    let edit_params = json!({"requestID":form_id,"askerSessionID":"session-placeholder",
        "title":"placeholder-later-title","expectedRevision":2,"at":4000});
    let edit = crate::dispatch::dispatch(
        "ask.update_user_ask",
        edit_params.clone(),
        &state.store,
        None,
    )
    .unwrap();
    assert_eq!(edit["status"], "updated");
    assert!(crate::plan_ask_transition_pushes(
        &state.store,
        "ask.update_user_ask",
        &edit_params,
        &edit
    )
    .unwrap()
    .is_empty());
    let revision_undecided = ask_thread_capture(&mut rig, phone, corr, form_id).await;
    assert!(cursor_seq(&revision_undecided["watch_pending_for_user"]) > revision_cursor);
    assert_eq!(revision_undecided["get"]["revision"], 3);
    assert_eq!(
        revision_undecided["get"]["revisionDeliver"],
        json!({"revision":2,"deliver":"desktop"})
    );
    assert_eq!(revision_undecided["get"]["thread"], Value::Null);
    files.insert("revision-undecided.json", revision_undecided);
    ask_thread_decide(&state, &follow_up, "phone");
    let late = ask_thread_capture(&mut rig, phone, corr, form_id).await;
    assert_eq!(
        late["get"]["revisionDeliver"],
        json!({"revision":2,"deliver":"phone"})
    );
    assert_eq!(late["get"]["revision"], 3);
    ask_thread_decide(&state, &initial, "phone");
    let get = rig
        .read(phone, "ask.get", json!({"requestID":form_id}))
        .await
        .unwrap();
    assert_eq!(
        get["revisionDeliver"],
        json!({"revision":2,"deliver":"phone"})
    );
    rig.module.shutdown().await;
    ask_thread_pin_vectors(files);
}

include!("ask_thread_delivered_vectors_tests.rs");
