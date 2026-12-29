use super::*;
use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};

fn seed_head(store: &AlfonsoCoreStore, agent: &str, session: &str) {
    let machine = store.ensure_local_machine_binding().unwrap();
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            VALUES (?1,?1,'head','assistant',?2,'pi',?3,0,'live',1,1)",
            params![agent, machine.machine_id, serde_json::json!({"session":session,"version":1}).to_string()])?;
        Ok(())
    }).unwrap();
}

fn record(store: &AlfonsoCoreStore, id: &str, session: &str, task: Option<&str>) -> AskRequest {
    store
        .record(
            &serde_json::from_value(serde_json::json!({
                "requestID":id,"recipientKind":"user","askerSessionID":session,
                "taskID":task,"question":"Proceed?","askedAt":1000,
                "askerAgentID":"forged-agent"
            }))
            .unwrap(),
        )
        .unwrap()
}

#[test]
fn attest_ask_requires_own_user_answer_and_freezes_the_answer() {
    use prefrontal_core::attestation::{AnswerChannel, VerifiedWords};
    let store = super::tests::fresh_store("attest-ask");
    seed_head(&store, "agent-head", "head-session");
    for id in ["valid", "unanswered", "head-answered", "legacy"] {
        record(&store, id, "head-session", None);
        store.bind_ask_head_agent(id, "agent-head").unwrap();
    }
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE ask_requests SET options_json=?1 WHERE request_id='valid'",
                params![serde_json::to_string(&serde_json::json!([
                    {"label":"Approve","description":"Only the reviewed scope"},
                    {"label":"Decline"}
                ]))
                .unwrap()],
            )
        })
        .unwrap();
    store
        .persist_answer_by_at_revision_with_channel(
            "valid",
            "Approve",
            2_000,
            None,
            None,
            Some(AnswerChannel::Phone),
        )
        .unwrap();
    store
        .persist_answer_by("head-answered", "Approve", 2_000, Some("head-session"))
        .unwrap();
    store
        .persist_answer_by("legacy", "Approve", 2_000, None)
        .unwrap();
    assert_eq!(
        store
            .resolve_ask_attestation("unanswered", &[], "head-session", Some("agent-head"))
            .unwrap(),
        Err("attest_ask_unanswered")
    );
    for id in ["head-answered", "legacy"] {
        assert_eq!(
            store
                .resolve_ask_attestation(id, &[], "head-session", Some("agent-head"))
                .unwrap(),
            Err("attest_ask_not_user_answered")
        );
    }
    assert_eq!(
        store
            .resolve_ask_attestation("valid", &[], "foreign", Some("agent-other"))
            .unwrap(),
        Err("attest_ask_forbidden")
    );
    let frozen = store
        .resolve_ask_attestation("valid", &[], "head-session", Some("agent-head"))
        .unwrap()
        .unwrap();
    let encoded = serde_json::to_value(&frozen).unwrap();
    assert_eq!(
        encoded[0]["options"],
        serde_json::json!([
            {"label":"Approve","description":"Only the reviewed scope"},
            {"label":"Decline"}
        ])
    );
    assert!(encoded[0].get("form_answers").is_none());
    assert!(
        matches!(frozen.as_slice(), [VerifiedWords::Ask { answer, channel: Some(AnswerChannel::Phone), .. }] if answer == "Approve")
    );
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE ask_requests SET answer='Hold' WHERE request_id='valid'",
                [],
            )
        })
        .unwrap();
    let frame = prefrontal_core::attestation::render_verified_words(&frozen);
    assert!(frame.contains("Approve"));
    assert!(frame.contains("Proceed?"));
    assert!(!frame.contains("Hold"));
    // An idempotent repeat from a different route cannot relabel the original answer.
    store
        .persist_answer_by_at_revision_with_channel(
            "valid",
            "Hold",
            3_000,
            None,
            None,
            Some(AnswerChannel::DesktopApp),
        )
        .unwrap();
    let channel = store
        .with_conn(|c| {
            c.query_row(
                "SELECT answer_channel FROM ask_requests WHERE request_id='valid'",
                [],
                |r| r.get::<_, String>(0),
            )
        })
        .unwrap();
    assert_eq!(channel, "phone");
}

#[test]
fn attest_form_answers_freeze_question_text_and_selected_option_details() {
    use prefrontal_core::attestation::AnswerChannel;
    let store = super::tests::fresh_store("attest-form-answers");
    seed_head(&store, "agent-head", "head-session");
    let questions = serde_json::json!([
        {
            "id":"manifest","kind":"single","title":"Approve this exact list",
            "subtitle":"Manifest sha256:abc123",
            "options":[
                {"id":"approve","label":"Approve","detail":"Ship exactly sha256:abc123"},
                {"id":"reject","label":"Reject","detail":"Do not ship"}
            ],
            "recommended":"reject"
        },
        {
            "id":"targets","kind":"multi","title":"Release targets",
            "subtitle":"Choose every target",
            "options":[
                {"id":"mac","label":"macOS"},
                {"id":"linux","label":"Linux","detail":"x86_64"}
            ],
            "recommended":[]
        }
    ]);
    store
        .record_form_with_attachments_and_artifacts(
            &serde_json::from_value(serde_json::json!({
                "requestID":"form-answered","recipientKind":"user",
                "askerSessionID":"head-session","question":"Release approval","askedAt":1000
            }))
            .unwrap(),
            &serde_json::json!("Release approval"),
            &questions,
            &[],
            &[],
            0,
        )
        .unwrap();
    store
        .bind_ask_head_agent("form-answered", "agent-head")
        .unwrap();
    store
        .persist_form_answers_by_at_revision_with_channel(
            "form-answered",
            &serde_json::json!({"manifest":"approve","targets":["linux","mac"]}),
            2_000,
            None,
            Some(1),
            Some(AnswerChannel::Phone),
        )
        .unwrap();
    let expected = serde_json::json!([
        {
            "question_id":"manifest",
            "title":"Approve this exact list",
            "subtitle":"Manifest sha256:abc123",
            "selected_options":[
                {"label":"Approve","detail":"Ship exactly sha256:abc123"}
            ]
        },
        {
            "question_id":"targets",
            "title":"Release targets",
            "subtitle":"Choose every target",
            "selected_options":[
                {"label":"macOS"},
                {"label":"Linux","detail":"x86_64"}
            ]
        }
    ]);
    let resolved = store
        .resolve_ask_attestation("form-answered", &[], "head-session", Some("agent-head"))
        .unwrap()
        .unwrap();
    let encoded = serde_json::to_value(&resolved).unwrap();
    assert_eq!(encoded[0]["form_answers"], expected);
    assert_eq!(encoded[0]["options"], serde_json::json!([]));
    assert!(!encoded.to_string().contains("Do not ship"));
}

#[test]
fn attest_form_answers_use_the_answered_revision_after_a_form_update() {
    use prefrontal_core::attestation::AnswerChannel;
    let store = super::tests::fresh_store("attest-form-answered-revision");
    seed_head(&store, "agent-head", "head-session");
    let questions = serde_json::json!([{
        "id":"manifest","kind":"single","title":"Approve the original list",
        "subtitle":"Original sha256:abc123",
        "options":[
            {"id":"approve","label":"Approve","detail":"Original detail"},
            {"id":"reject","label":"Reject"}
        ],
        "recommended":"reject"
    }]);
    store
        .record_form_with_attachments_and_artifacts(
            &serde_json::from_value(serde_json::json!({
                "requestID":"form-revised","recipientKind":"user",
                "askerSessionID":"head-session","question":"Release approval","askedAt":1000
            }))
            .unwrap(),
            &serde_json::json!("Release approval"),
            &questions,
            &[],
            &[],
            0,
        )
        .unwrap();
    store
        .bind_ask_head_agent("form-revised", "agent-head")
        .unwrap();
    store
        .persist_form_answers_by_at_revision_with_channel(
            "form-revised",
            &serde_json::json!({"manifest":"approve"}),
            2_000,
            None,
            Some(1),
            Some(AnswerChannel::Phone),
        )
        .unwrap();

    // Restored and historical rows can have a newer form definition alongside an
    // answer stamped at an earlier revision. Use the revision the person answered.
    let answered = store.get_ask_form("form-revised").unwrap().unwrap();
    let revision = AskRevision {
        revision: 1,
        question: "Release approval".into(),
        options: None,
        default_decision: None,
        superseded_at_ms: 3_000,
        title: Some("Release approval".into()),
        questions: Some(answered.rounds[0].questions.clone()),
        previous: None,
    };
    let mut updated = answered;
    updated.rounds[0].questions[0].0["title"] = serde_json::json!("A different question");
    updated.rounds[0].questions[0].0["subtitle"] = serde_json::json!("A different manifest");
    updated.rounds[0].questions[0].0["options"][0]["detail"] =
        serde_json::json!("A different hash");
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE ask_requests SET revision=2,revisions_json=?1,form_rounds_json=?2 WHERE request_id='form-revised'",
                params![
                    serde_json::to_string(&vec![revision]).unwrap(),
                    serde_json::to_string(&updated.rounds).unwrap()
                ],
            )
        })
        .unwrap();
    let resolved = store
        .resolve_ask_attestation("form-revised", &[], "head-session", Some("agent-head"))
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&resolved).unwrap()[0]["form_answers"],
        serde_json::json!([{
            "question_id":"manifest",
            "title":"Approve the original list",
            "subtitle":"Original sha256:abc123",
            "selected_options":[{"label":"Approve","detail":"Original detail"}]
        }])
    );
}

#[test]
fn attest_ask_quotes_only_selected_user_clarifications_by_thread_number() {
    use prefrontal_core::attestation::{render_verified_words, AnswerChannel, VerifiedWords};
    let store = super::tests::fresh_store("attest-clarifications");
    seed_head(&store, "agent-head", "head-session");
    record(&store, "clarifying", "head-session", None);
    store
        .bind_ask_head_agent("clarifying", "agent-head")
        .unwrap();
    store
        .append_ask_context_with_artifacts(
            "clarifying",
            "Agent context is not user words.",
            &[],
            &[],
            0,
            1_500,
        )
        .unwrap();
    store
        .request_ask_clarification(
            "clarifying",
            "Keep <scope> narrow.\nExactly these words.",
            2_000,
        )
        .unwrap();
    store
        .append_ask_context_with_artifacts(
            "clarifying",
            "Agent explanation is not user words either.",
            &[],
            &[],
            0,
            3_000,
        )
        .unwrap();
    store
        .request_ask_clarification("clarifying", "Which environment? Café & production?", 4_000)
        .unwrap();
    for (number, now) in (0..4).zip((4_100..).step_by(200)) {
        store
            .append_ask_context_with_artifacts("clarifying", "Agent explanation.", &[], &[], 0, now)
            .unwrap();
        store
            .request_ask_clarification(
                "clarifying",
                &format!("Unselected clarification {number}"),
                now + 100,
            )
            .unwrap();
    }
    store.with_board_write_for_test(|conn| conn.execute("UPDATE ask_requests SET question='Current question?' WHERE request_id='clarifying'", [])).unwrap();

    let resolve = |entries: &[usize]| {
        store
            .resolve_ask_attestation("clarifying", entries, "head-session", Some("agent-head"))
            .unwrap()
    };
    let selected = VerifiedWords::AskClarification {
        ask_id: "clarifying".into(),
        entry_number: Some(4),
        question: "Current question?".into(),
        text: "Which environment? Café & production?".into(),
        clarified_at: 4_000,
        channel: None,
    };
    assert_eq!(resolve(&[]), Err("attest_ask_unanswered"));
    assert_eq!(resolve(&[4]).unwrap(), vec![selected.clone()]);
    assert_eq!(resolve(&[4, 3]), Err("attest_ask_invalid_entry"));
    assert_eq!(resolve(&[4, 13]), Err("attest_ask_invalid_entry"));
    for (session, agent) in [("foreign", Some("agent-other")), ("head-session", None)] {
        assert_eq!(
            store
                .resolve_ask_attestation("clarifying", &[4], session, agent)
                .unwrap(),
            Err("attest_ask_forbidden")
        );
    }
    store
        .persist_answer_by_at_revision_with_channel(
            "clarifying",
            "Approve",
            5_000,
            None,
            None,
            Some(AnswerChannel::Phone),
        )
        .unwrap();
    let default = resolve(&[]).unwrap();
    assert!(matches!(
        default.as_slice(),
        [VerifiedWords::Ask {
            clarification_count: Some(6),
            ..
        }]
    ));
    let rendered = render_verified_words(&default);
    assert!(rendered.contains("Question: Current question?"));
    assert!(rendered.contains("Answer: «Approve»"));
    let notice = rendered
        .lines()
        .find(|line| line.contains("ask(action=\"read\", id=\"clarifying\")"))
        .unwrap();
    assert!(notice
        .split(|c: char| !c.is_ascii_digit())
        .any(|n| n == "6"));
    assert!(!rendered.contains("<ask-clarification"));

    let explicit = resolve(&[4]).unwrap();
    assert_eq!(explicit, vec![default[0].clone(), selected]);
    let rendered = render_verified_words(&explicit);
    assert_eq!(rendered.matches("<ask-clarification").count(), 1);
    assert!(rendered.contains("entry=\"4\""));
    assert!(rendered.contains("«Which environment? Café &amp; production?»"));
    assert!(!rendered.contains("Exactly these words"));
    // The agent can still reply to the clarification the user wrote before
    // answering, once; after that reply the answered ask takes no more context.
    store
        .append_ask_context_with_artifacts("clarifying", "Production only.", &[], &[], 0, 6_000)
        .unwrap();
    let refused = store
        .append_ask_context_with_artifacts("clarifying", "One more thing.", &[], &[], 0, 7_000)
        .unwrap_err();
    assert!(refused.to_string().starts_with("ask_not_open"), "{refused}");
}

#[test]
fn asker_agent_is_stored_for_head_and_worker_after_sessions_end() {
    let store = super::tests::fresh_store("asker-agent");
    seed_head(&store, "agent-head", "head-session");
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "worker-task".into(),
                parent_session_id: Some("head-session".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let task = store.get_task("worker-task").unwrap().unwrap();
    store
        .set_task_session("worker-task", "worker-session", task.row_version, 2)
        .unwrap();
    let head = record(&store, "head-ask", "head-session", None);
    let worker = record(&store, "worker-ask", "worker-session", Some("worker-task"));
    store.with_board_write_for_test(|c| c.execute("UPDATE ask_requests SET asker_agent_id='stale-agent' WHERE request_id='worker-ask'", [])).unwrap();
    store
        .bind_ask_head_agent("worker-ask", "agent-head")
        .unwrap();
    for ask in [&head, &worker] {
        assert_eq!(
            store.ask_wire_projection(ask).unwrap()["askerAgentID"],
            "agent-head"
        );
    }
    store.with_board_write_for_test(|c| {
        c.execute_batch("UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL;
            DELETE FROM session_scope; DELETE FROM manager_task;")
    }).unwrap();
    for ask in store.list_pending_for_user(None).unwrap() {
        assert_eq!(
            store.ask_wire_projection(&ask).unwrap()["askerAgentID"],
            "agent-head"
        );
    }
    assert_eq!(
        store.ask_wire_projection(&worker).unwrap()["headAgentId"],
        "agent-head"
    );
    let unknown = record(&store, "unknown-ask", "unknown-session", None);
    assert!(store
        .ask_wire_projection(&unknown)
        .unwrap()
        .get("askerAgentID")
        .is_none());
}

#[test]
fn asker_agent_follows_saved_registration_for_new_historical_worker_asks() {
    let store = super::tests::fresh_store("historical-worker-asker");
    store
        .record_entorhinal_head_registration(
            &crate::entorhinal_head_registration::HeadRegistration {
                agent_id: "agent-historical-head".into(),
                harness: "pi".into(),
                native_session: "historical-head-session".into(),
                project_root: "/project".into(),
                runner: None,
                residence_epoch: 0,
                attempts: 0,
            },
            1,
            None,
        )
        .unwrap();
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "historical-task".into(),
                parent_session_id: Some("historical-head-session".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    store
        .set_task_session(
            "historical-task",
            "historical-worker-session",
            task.row_version,
            2,
        )
        .unwrap();
    let ask = record(
        &store,
        "historical-worker-ask",
        "alfonso:historical-worker-session",
        None,
    );
    assert_eq!(
        store.ask_wire_projection(&ask).unwrap()["askerAgentID"],
        "agent-historical-head"
    );
}

#[test]
fn ask_attribution_seeks_sessions_instead_of_scanning_history() {
    let store = super::tests::fresh_store("ask-attribution-seeks");
    seed_head(&store, "history-head", "head-session");
    store.with_board_write_for_test(|conn| {
        conn.execute_batch(
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<2000)
             INSERT INTO manager_task(background_task_id,session_id,parent_session_id,status_snapshot,time_created,time_updated)
             SELECT 'history-task-'||x,'history-session-'||x,'head-session','completed',1,1 FROM n;
             INSERT OR IGNORE INTO work_owner(kind,id,agent_id,created_at)
             SELECT 'task',background_task_id,'history-head',1 FROM manager_task;
             WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<2000)
             INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms,session_id)
             SELECT 'history-sidekick-'||x,'history-head','History','answered',1,'sidekick-session-'||x FROM n;"
        )?;
        let plan = conn.prepare(
            "EXPLAIN QUERY PLAN SELECT MIN(agent_id) FROM ask_session_agent
             WHERE session IN ('missing-session','head-session') AND agent_id != ''
             HAVING COUNT(DISTINCT agent_id)=1"
        )?.query_map([], |r| r.get::<_, String>(3))?.collect::<rusqlite::Result<Vec<_>>>()?.join("\n");
        assert!(plan.contains("ask_sidekick_session_agent"), "{plan}");
        assert!(!plan.contains("SCAN agent_sidekick_work"), "{plan}");

        // An unbound worker session must resolve through its task's ancestors.
        // Count the actual INSERT, including its triggers, not a parallel query.
        let mut stmt = conn.prepare(
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,question,asked_at)
             VALUES ('bounded-ask','user','unbound-worker','history-task-1','Proceed?',1000)"
        )?;
        stmt.execute([])?;
        let scans = stmt.get_status(rusqlite::StatementStatus::FullscanStep);
        let steps = stmt.get_status(rusqlite::StatementStatus::VmStep);
        assert!(scans < 500, "attribution scanned history: {scans} fullscan steps");
        assert!(steps < 20_000, "attribution visited historical owners: {steps} VM steps");
        let agent: String = conn.query_row(
            "SELECT asker_agent_id FROM ask_requests WHERE request_id='bounded-ask'", [], |r| r.get(0)
        )?;
        assert_eq!(agent, "history-head");
        Ok(())
    }).unwrap();
}
