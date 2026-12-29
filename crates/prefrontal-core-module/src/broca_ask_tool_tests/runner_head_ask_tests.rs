use super::*;

#[path = "supervisor_ask_tests.rs"]
mod supervisor_ask_tests;

#[tokio::test]
async fn runner_head_keeps_own_ask_across_harness_switch() {
    use crate::runner_head_tool_runtime::execute;
    use prefrontal_core_module::artifacts_v2::{self, ArtifactCaller};
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    use subc_protocol::Principal;

    const HEAD: &str = "switch-head";
    const OTHER: &str = "other-head";
    const OLD: &str = "ses_switch_source";
    const NEW: &str = "ses_switch_destination";
    let (state, sqlite_path) = state_with_running_broca_task_with_database();
    let machine = state.store.ensure_local_machine_binding().unwrap();
    let db = rusqlite::Connection::open(sqlite_path).unwrap();
    for (agent, session) in [(HEAD, OLD), (OTHER, "ses_foreign")] {
        db.execute(
            "INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES (?1,?1,?1,'assistant',?2,'opencode',?3,1,'live',1,1)",
            rusqlite::params![agent, machine.machine_id, json!({"session":session,"server":"srv","version":1}).to_string()],
        ).unwrap();
    }
    state.store.reconcile_session_scopes(1_000, 60_000).unwrap();
    let route_for = |agent: &str, harness: &str, session: &str| {
        let head = state.store.session_scope_for_agent(agent).unwrap().unwrap();
        assert_eq!(head.native_session(), Some(session));
        RouteContext {
            harness: harness.into(),
            scope: Some(
                ScopeStamp::new(
                    Principal::Reserved {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    head.scope_ref,
                    head.scope_epoch,
                    ScopeKind::Head,
                )
                .with_attributes(ScopeAttributes::new().with_agent_id(Some(agent.into())))
                .with_owner_authorized(true),
            ),
            ..route(session)
        }
    };
    let old = route_for(HEAD, "opencode", OLD);
    let at = now_ms() as i64;
    let drafts = prefrontal_core_store::ScratchDir::new("ask-file-after-switch");
    for id in ["ask-stored", "ask-legacy"] {
        let mut params = json!({"requestID":id, "recipientKind":"user", "askerSessionID":OLD, "question":"Which brand should we shortlist?", "askedAt":at});
        stamp_plain_ask_head(&mut params, Some(&old), &state).await;
        let filed = dispatch::dispatch("ask.record", params, &state.store, None).unwrap();
        assert_eq!(filed["request"]["askerAgentID"], HEAD, "{filed}");
        dispatch::dispatch("ask.request_clarification", json!({"requestID":id, "requestText":"Which market is this for?", "callerOperatorAuthenticated":true}), &state.store, None).unwrap();
        let draft = drafts.join(format!("{id}.md"));
        std::fs::write(&draft, b"First draft").unwrap();
        let artifact = artifacts_v2::create_from_read_path(
            json!({"kind":"file", "title":"Shortlist", "mime":"text/markdown", "bytes_b64":"Rmlyc3QgZHJhZnQ="}),
            &state.store,
            &ArtifactCaller {
                agent_id: HEAD.into(),
                project_id: Some("pj-test".into()),
            },
            &draft,
        )
        .unwrap();
        state
            .store
            .append_ask_context_with_associations(
                id,
                "The shortlist is attached.",
                &[],
                &[prefrontal_core_store::ArtifactAssociation::Existing(
                    artifact["artifact_id"].as_str().unwrap().into(),
                )],
                prefrontal_core_store::ASK_ATTACHMENTS_MAX_BYTES,
                at,
                &prefrontal_core_store::CountdownClock::PLAIN,
            )
            .unwrap();
    }
    db.execute(
        "UPDATE ask_requests SET asker_agent_id=NULL WHERE request_id='ask-legacy'",
        [],
    )
    .unwrap();
    // Stand in for a completed switch: the live binding moves to the new
    // harness and session, while the flip remembers the creator session.
    db.execute(
        "INSERT INTO residence_flip(agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,started_at_ms,updated_at_ms)
         VALUES(?1,'ask-switch',printf('%064d',0),1,?2,'opencode',?3,?2,'claude-code',?4,'graceful','completed',1,2)",
        rusqlite::params![HEAD, machine.machine_id, json!({"session":OLD}).to_string(), json!({"session":NEW}).to_string()],
    ).unwrap();
    db.execute(
        "UPDATE agent SET residence_harness='claude-code',residence_address_json=?2,residence_epoch=2 WHERE agent_id=?1",
        rusqlite::params![HEAD, json!({"session":NEW,"project_root":"/tmp/route-origin"}).to_string()],
    ).unwrap();
    state.store.reconcile_session_scopes(2_000, 60_000).unwrap();
    let new = route_for(HEAD, "claude-code", NEW);
    let foreign = route_for(OTHER, "opencode", "ses_foreign");
    for state_filter in ["open", "all"] {
        let list = json!({"action":"list", "state":state_filter});
        let own = execute(&state, &new, "ask", &list, at).await.unwrap();
        for id in ["ask-stored", "ask-legacy"] {
            assert!(own.text.contains(id), "{state_filter}: {}", own.text);
        }
        let others = execute(&state, &foreign, "ask", &list, at).await.unwrap();
        for id in ["ask-stored", "ask-legacy"] {
            assert!(!others.text.contains(id), "{state_filter}: {}", others.text);
        }
        assert_eq!(
            state
                .store
                .count_ask_list(
                    prefrontal_core_store::AskListScope::HeadUser {
                        session: NEW,
                        agent: HEAD
                    },
                    state_filter,
                )
                .unwrap(),
            2
        );
    }
    assert_eq!(
        crate::ask_route_identity::ask_owner_on_route("ask.get", Some(&foreign), &state)
            .await
            .as_deref(),
        Some(OTHER)
    );

    db.execute(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,asker_agent_id,question,asked_at)
         VALUES('worker-ask','user',?1,?2,?3,'What should the worker do?',?4)",
        rusqlite::params![SESSION, TASK_ID, HEAD, at],
    ).unwrap();
    db.execute(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,supervisor_agent_id,question,asked_at)
         VALUES('routed-ask','supervisor',?1,?2,?3,'What should the hire do?',?4)",
        rusqlite::params![OLD, HEAD, OTHER, at],
    ).unwrap();
    for state_filter in ["open", "all"] {
        let list = json!({"action":"list", "state":state_filter});
        let own = execute(&state, &new, "ask", &list, at).await.unwrap();
        for id in ["worker-ask", "routed-ask"] {
            assert!(!own.text.contains(id), "{state_filter}: {}", own.text);
        }
    }
    for id in ["worker-ask", "routed-ask"] {
        let append =
            json!({"action":"append", "id":id, "text":"Do not replace the original context."});
        let read = json!({"action":"read", "id":id, "entries":"all"});
        assert_eq!(
            execute(&state, &new, "ask", &append, at)
                .await
                .unwrap_err()
                .code,
            "ask_not_owner"
        );
        assert_eq!(
            execute(&state, &new, "ask", &read, at)
                .await
                .unwrap_err()
                .code,
            "not_found"
        );
    }

    for id in ["ask-stored", "ask-legacy"] {
        let append = json!({"action":"append", "id":id, "text":"We only need names for Canada."});
        let read = json!({"action":"read", "id":id, "entries":"all"});
        let draft = drafts.join(format!("{id}.md"));
        let attached = || {
            let pointers = state.store.ask_artifact_pointers(id).unwrap();
            assert_eq!(pointers.len(), 1);
            artifacts_v2::read_core_file(&state.store, &pointers[0].artifact_id).unwrap()
        };
        std::fs::write(&draft, b"Second draft").unwrap();
        assert_eq!(
            execute(&state, &foreign, "ask", &append, at)
                .await
                .unwrap_err()
                .code,
            "ask_not_owner"
        );
        assert_eq!(
            execute(&state, &foreign, "ask", &read, at)
                .await
                .unwrap_err()
                .code,
            "not_found"
        );

        assert_eq!(attached(), b"First draft");
        execute(&state, &new, "ask", &append, at).await.unwrap();
        assert_eq!(
            attached(),
            b"Second draft",
            "a write from the head's new session must attach the file's current version"
        );
        let reply = execute(&state, &new, "ask", &read, at).await.unwrap();
        assert!(
            reply.text.contains("Which market is this for?"),
            "{}",
            reply.text
        );
        assert!(
            reply.text.contains("We only need names for Canada."),
            "{}",
            reply.text
        );
        let update = json!({"action":"update", "id":id, "question":"Which name should we shortlist for Canada?"});
        std::fs::write(&draft, b"Third draft").unwrap();
        let foreign_update = execute(&state, &foreign, "ask", &update, at).await.unwrap();
        assert!(
            foreign_update.error_code().is_some(),
            "{}",
            foreign_update.text
        );
        assert_eq!(
            state.store.get(id).unwrap().unwrap().question,
            "Which brand should we shortlist?"
        );
        assert_eq!(attached(), b"Second draft");
        execute(&state, &new, "ask", &update, at).await.unwrap();
        assert_eq!(attached(), b"Third draft");
        let shown = state
            .store
            .ask_wire_projection(&state.store.get(id).unwrap().unwrap())
            .unwrap();
        assert_eq!(
            shown["attachments"][0]["earlier"].as_array().unwrap().len(),
            2,
            "the earlier versions stay in the history: {shown}"
        );
        let dismiss = json!({"action":"dismiss", "id":id});
        let foreign_dismiss = execute(&state, &foreign, "ask", &dismiss, at)
            .await
            .unwrap();
        assert!(
            foreign_dismiss.error_code().is_some(),
            "{}",
            foreign_dismiss.text
        );
        assert!(state.store.get(id).unwrap().unwrap().canceled_at.is_none());
        execute(&state, &new, "ask", &dismiss, at).await.unwrap();
        let settled = state.store.get(id).unwrap().unwrap();
        assert_eq!(
            settled.question,
            "Which name should we shortlist for Canada?"
        );
        assert_eq!(settled.asker_session_id, OLD);
        assert!(settled.canceled_at.is_some());
        execute(&state, &new, "ask", &read, at).await.unwrap();
    }
    let open = execute(
        &state,
        &new,
        "ask",
        &json!({"action":"list", "state":"open"}),
        at,
    )
    .await
    .unwrap();
    let all = execute(
        &state,
        &new,
        "ask",
        &json!({"action":"list", "state":"all"}),
        at,
    )
    .await
    .unwrap();
    for id in ["ask-stored", "ask-legacy"] {
        assert!(!open.text.contains(id), "{}", open.text);
        assert!(all.text.contains(id), "{}", all.text);
    }
}

#[tokio::test]
async fn runner_head_own_ask_gets_placement_and_decision_wait() {
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    use subc_protocol::Principal;

    const HEAD: &str = "agent_runner_head";
    const ASK: &str = "ask_runner_head";
    const DELAY: i64 = 3 * 60 * 60 * 1_000;
    let (state, sqlite_path) = state_with_running_broca_task_with_database();
    let machine = state.store.ensure_local_machine_binding().unwrap();
    let db = rusqlite::Connection::open(&sqlite_path).unwrap();
    db.execute(
        "INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES (?1,'ALF','alf','assistant',?2,'opencode','{\"server\":\"srv\",\"session\":\"ses_parent\",\"version\":1}',0,'live',1,1)",
        rusqlite::params![HEAD, machine.machine_id],
    )
    .unwrap();
    state.store.reconcile_session_scopes(1_000, 60_000).unwrap();
    let head = state.store.session_scope_for_agent(HEAD).unwrap().unwrap();
    assert_eq!(head.bound_session.as_deref(), Some("opencode:ses_parent"));
    let stamp = ScopeStamp::new(
        Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        head.scope_ref,
        head.scope_epoch,
        ScopeKind::Head,
    )
    .with_attributes(ScopeAttributes::new().with_agent_id(Some(HEAD.into())))
    .with_owner_authorized(true);
    assert_eq!(
        state.manager.plain_ask_head_agent(&stamp).await.as_deref(),
        Some(HEAD)
    );
    let mut route = route("ses_parent");
    route.harness = "opencode".into();
    route.scope = Some(stamp);

    let asked_at = now_ms() as i64;
    let mut params = json!({
        "requestID": ASK,
        "recipientKind": "user",
        "askerSessionID": "ses_parent",
        "question": "Should I proceed?",
        "askedAt": asked_at,
    });
    let mut other_session = params.clone();
    other_session["askerSessionID"] = json!("ses_other");
    stamp_plain_ask_head(&mut other_session, Some(&route), &state).await;
    assert!(other_session.get("__ask_head_agent_id").is_none());

    stamp_plain_ask_head(&mut params, Some(&route), &state).await;
    dispatch::dispatch("ask.record", params, &state.store, None).unwrap();
    let get = dispatch::dispatch("ask.get", json!({"requestID": ASK}), &state.store, None).unwrap();
    assert_eq!(get["askerSessionID"], "ses_parent");
    assert!(state
        .store
        .scan_user_notice_decision_wait(asked_at, DELAY, &Default::default())
        .unwrap()
        .is_empty());
    let raised = state
        .store
        .scan_user_notice_decision_wait(asked_at + DELAY + 1, DELAY, &Default::default())
        .unwrap();
    // The decision-wait notice finds the head from the stored attribution,
    // while the wire leaves a head's own ask without a lead.
    assert_eq!((get.get("headAgentId"), raised.len()), (None, 1));

    for (method, mut params) in [
        (
            "ask.update_user_ask",
            json!({"requestID": ASK, "question": "Has anything changed?"}),
        ),
        (
            "ask.append_context",
            json!({"requestID": ASK, "text": "The scope is unchanged."}),
        ),
        (
            "ask.resolve_user_ask",
            json!({"requestID": ASK, "resolution": "Settled in chat."}),
        ),
    ] {
        stamp_ask_mutation_caller_identity(method, &mut params, Some(&route));
        let reply = dispatch::dispatch(method, params, &state.store, None).unwrap();
        match method {
            "ask.update_user_ask" => assert_eq!(reply["status"], "updated", "{reply}"),
            "ask.append_context" => assert!(
                reply["thread"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|entry| entry["text"] == "The scope is unchanged."),
                "{reply}"
            ),
            "ask.resolve_user_ask" => assert_eq!(reply["ok"], true, "{reply}"),
            _ => unreachable!(),
        }
    }
    let settled = state.store.get(ASK).unwrap().unwrap();
    assert_eq!(settled.question, "Has anything changed?");
    assert!(settled.canceled_at.is_some());
}

#[tokio::test]
async fn runner_head_ask_list_read_and_create_show_kept_for_later() {
    use crate::runner_head_tool_runtime::execute;
    use prefrontal_core_store::{CountdownClock, KeepForLaterChange};
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    use subc_protocol::Principal;

    const HEAD: &str = "agent_kept_for_later_head";
    let (state, sqlite_path) = state_with_running_broca_task_with_database();
    let machine = state.store.ensure_local_machine_binding().unwrap();
    let db = rusqlite::Connection::open(&sqlite_path).unwrap();
    db.execute(
        "INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES (?1,'ALF','alf','assistant',?2,'opencode','{\"server\":\"srv\",\"session\":\"ses_kept_parent\",\"version\":1}',0,'live',1,1)",
        rusqlite::params![HEAD, machine.machine_id],
    )
    .unwrap();
    state.store.reconcile_session_scopes(1_000, 60_000).unwrap();
    let head = state.store.session_scope_for_agent(HEAD).unwrap().unwrap();
    let stamp = ScopeStamp::new(
        Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        head.scope_ref,
        head.scope_epoch,
        ScopeKind::Head,
    )
    .with_attributes(ScopeAttributes::new().with_agent_id(Some(HEAD.into())))
    .with_owner_authorized(true);
    let mut route = route("ses_kept_parent");
    route.harness = "opencode".into();
    route.scope = Some(stamp);

    let now = now_ms() as i64;
    let empty = execute(&state, &route, "ask", &json!({"action": "list"}), now)
        .await
        .unwrap();
    assert_eq!(empty.text, "No open questions.", "{}", empty.text);

    let id_of = |question: &str| -> String {
        db.query_row(
            "SELECT request_id FROM ask_requests WHERE question=?1 AND asker_session_id='ses_kept_parent'",
            [question],
            |r| r.get(0),
        )
        .unwrap()
    };

    let first_create = execute(
        &state,
        &route,
        "ask",
        &json!({"action": "create", "question": "Which colour for the banner?"}),
        now,
    )
    .await
    .unwrap();
    assert!(first_create.error_code().is_none(), "{}", first_create.text);
    assert!(
        !first_create.text.contains("already keeps"),
        "{}",
        first_create.text
    );
    let q1 = id_of("Which colour for the banner?");

    for question in ["Which font for the banner?", "Deploy preview?"] {
        let created = execute(
            &state,
            &route,
            "ask",
            &json!({"action": "create", "question": question}),
            now,
        )
        .await
        .unwrap();
        assert!(created.error_code().is_none(), "{}", created.text);
    }
    let q2 = id_of("Which font for the banner?");
    let q3 = id_of("Deploy preview?");

    state
        .store
        .set_ask_keep_for_later_at(
            &q1,
            KeepForLaterChange::Keep(Some("After the release")),
            now - 5 * 60_000,
            &CountdownClock::PLAIN,
        )
        .unwrap();
    state
        .store
        .set_ask_keep_for_later_at(
            &q2,
            KeepForLaterChange::Keep(None),
            now - 15 * 60_000,
            &CountdownClock::PLAIN,
        )
        .unwrap();

    let listed = execute(
        &state,
        &route,
        "ask",
        &json!({"action": "list", "state": "open"}),
        now,
    )
    .await
    .unwrap();
    let lines: Vec<&str> = listed.text.lines().collect();
    assert_eq!(
        lines.first().copied(),
        Some("3 open question(s):"),
        "{}",
        listed.text
    );
    assert!(!listed.text.contains("parked"), "{}", listed.text);
    let row = |id: &str| {
        lines
            .iter()
            .copied()
            .find(|line| line.contains(id))
            .unwrap()
    };
    assert!(row(&q1).contains(" · asked "), "{}", row(&q1));
    assert!(
        row(&q1).contains(" · the user kept it for later 5m ago (\"After the release\")"),
        "{}",
        row(&q1)
    );
    assert!(
        row(&q2).contains(" · the user kept it for later 15m ago · on silence:"),
        "{}",
        row(&q2)
    );
    assert!(!row(&q3).contains("keeps it for later"), "{}", row(&q3));
    assert!(row(&q3).contains(" · asked "), "{}", row(&q3));

    let read1 = execute(
        &state,
        &route,
        "ask",
        &json!({"action": "read", "id": q1}),
        now,
    )
    .await
    .unwrap();
    assert!(
        read1.text.starts_with(&format!(
            "{q1} · open, kept for later by the user 5m ago\nTheir note: After the release\nQuestion: Which colour for the banner?"
        )),
        "{}",
        read1.text
    );
    let read2 = execute(
        &state,
        &route,
        "ask",
        &json!({"action": "read", "id": q2}),
        now,
    )
    .await
    .unwrap();
    assert!(
        read2.text.starts_with(&format!(
            "{q2} · open, kept for later by the user 15m ago\nQuestion: Which font for the banner?"
        )),
        "{}",
        read2.text
    );
    let read3 = execute(
        &state,
        &route,
        "ask",
        &json!({"action": "read", "id": q3}),
        now,
    )
    .await
    .unwrap();
    assert!(
        read3
            .text
            .starts_with(&format!("{q3} · open\nQuestion: Deploy preview?")),
        "{}",
        read3.text
    );

    let parked = execute(
        &state,
        &route,
        "ask",
        &json!({"action":"park","id":q3,"note":"After review"}),
        now,
    )
    .await
    .unwrap();
    assert!(parked.error_code().is_none(), "{}", parked.text);
    let mark_author = || {
        db.query_row(
            "SELECT by FROM ask_kept_for_later WHERE request_id=?1",
            [&q3],
            |row| row.get::<_, String>(0),
        )
    };
    assert_eq!(mark_author().unwrap(), "asker");
    let denied = execute(
        &state,
        &route,
        "ask",
        &json!({"action":"unpark","id":q1}),
        now,
    )
    .await;
    assert!(matches!(denied, Err(error) if error.code == "ask_parked_by_person"));

    let second_create = execute(
        &state,
        &route,
        "ask",
        &json!({"action": "create", "question": "Another question?"}),
        now,
    )
    .await
    .unwrap();
    assert!(
        second_create.error_code().is_none(),
        "{}",
        second_create.text
    );
    assert!(
        second_create.text.contains(&format!(
            "\nThe user already keeps this question of yours for later: {q1} \"Which colour for the banner?\". If the new one asks the same, dismiss it."
        )),
        "{}",
        second_create.text
    );
    assert!(
        second_create.text.contains(&format!(
            "\nThe user already keeps this question of yours for later: {q2} \"Which font for the banner?\". If the new one asks the same, dismiss it."
        )),
        "{}",
        second_create.text
    );
    assert!(
        !second_create.text.contains(&format!(
            "The user already keeps this question of yours for later: {q3}"
        )),
        "{}",
        second_create.text
    );
    let unparked = execute(
        &state,
        &route,
        "ask",
        &json!({"action":"unpark","id":q3}),
        now,
    )
    .await
    .unwrap();
    assert!(unparked.error_code().is_none(), "{}", unparked.text);
    assert!(matches!(
        mark_author(),
        Err(rusqlite::Error::QueryReturnedNoRows)
    ));

    db.execute(
        "UPDATE ask_requests SET answer_kind='unreadable' WHERE request_id=?1",
        [&q1],
    )
    .unwrap();
    let question = "Still file this question?";
    let created = execute(
        &state,
        &route,
        "ask",
        &json!({"action": "create", "question": question}),
        now,
    )
    .await;
    let id = id_of(question);
    let created = created.expect("reading a kept question must not fail the new filing");
    assert!(created.error_code().is_none(), "{}", created.text);
    assert!(created.text.starts_with(&id), "{}", created.text);
    assert!(!created.text.contains("already keeps"), "{}", created.text);
    let filed: i64 = db
        .query_row(
            "SELECT count(*) FROM ask_requests WHERE question=?1",
            [question],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(filed, 1);
}
