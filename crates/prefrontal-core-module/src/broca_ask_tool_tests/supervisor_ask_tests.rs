use super::*;
use crate::runner_head_tool_runtime::execute;
use prefrontal_core::ask::types::AskPurpose;
use prefrontal_core_store::agent_identity_replica::{
    IdentityAgent, IdentityEntry, IdentityPage, IdentitySnapshot,
};
use prefrontal_core_store::entorhinal_residence::{EntorhinalResidence, RemoteHeadEnd};
use prefrontal_core_store::inbox::InboxItem;
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
use subc_protocol::Principal;

#[path = "supervisor_ask_tests/recipient_vectors.rs"]
mod recipient_vectors;

const HIRE: &str = "agent_aaaaaaaa";
const SUPERVISOR: &str = "agent_bbbbbbbb";
const INCARNATION: &str = "0123456789abcdef";
const ASK: &str = "ask_hire";
const ORIGIN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const DESTINATION: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct Rig {
    state: Arc<CoreState>,
    sqlite_path: PathBuf,
    epoch: i64,
    supervisor: IdentityAgent,
}

impl Rig {
    fn new(reporting: bool) -> Self {
        Self::new_on_box(reporting, None)
    }

    fn new_on_box(reporting: bool, box_id: Option<&str>) -> Self {
        Self::with_names(reporting, box_id, ["Supervisor", "Hire"])
    }

    fn with_names(reporting: bool, box_id: Option<&str>, names: [&str; 2]) -> Self {
        let (state, sqlite_path) = state_with_running_broca_task_with_database();
        let store = &state.store;
        if let Some(box_id) = box_id {
            store.adopt_daemon_machine_id(box_id, 1).unwrap();
        }
        let machine = store.ensure_local_machine_binding().unwrap();
        let db = rusqlite::Connection::open(&sqlite_path).unwrap();
        let mut agents = Vec::new();
        for (id, tag, role, session, supervisor) in [
            (SUPERVISOR, names[0], "assistant", "ses_supervisor", None),
            (
                HIRE,
                names[1],
                "hiree",
                "ses_parent",
                reporting.then_some(SUPERVISOR),
            ),
        ] {
            let project_id = (id == HIRE).then_some("project_fixture");
            db.execute(
                "INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms,project_id) VALUES (?1,?2,?2,?3,?4,'opencode',?5,0,'live',1,1,?6)",
                rusqlite::params![id, tag, role, machine.machine_id, json!({"server":"srv","session":session,"version":1}).to_string(), project_id],
            ).unwrap();
            agents.push(serde_json::from_value::<IdentityAgent>(json!({
                "agent_id":id,"name":tag,"name_version":1,"name_normalization_version":1,"tag":tag,"labels":[],"role":role,"project_id":project_id,"workspace_id":null,"avatar":null,"github_identity":null,"status":"live","merged_into":null,"supervisor_agent_id":supervisor,"request_key":null,"created_at_ms":1,"updated_at_ms":1,"terminal_at_ms":null,"agent_generation":1
            })).unwrap());
        }
        let epoch = store.begin_agent_identity_sync("test").unwrap();
        let supervisor = agents[0].clone();
        store
            .replace_agent_identity_snapshot(
                &IdentitySnapshot {
                    incarnation: INCARNATION.into(),
                    generation: 1,
                    agents,
                    claims: vec![],
                },
                epoch,
                1_000,
            )
            .unwrap();
        store.activate_agent_identity_replica(1_000).unwrap();
        store.reconcile_session_scopes(1_000, 60_000).unwrap();
        Self {
            state,
            sqlite_path,
            epoch,
            supervisor,
        }
    }

    fn route(&self, agent: &str) -> RouteContext {
        let scope = self
            .state
            .store
            .session_scope_for_agent(agent)
            .unwrap()
            .unwrap();
        let session = scope.native_session().unwrap().to_owned();
        let stamp = ScopeStamp::new(
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            scope.scope_ref,
            scope.scope_epoch,
            ScopeKind::Head,
        )
        .with_attributes(ScopeAttributes::new().with_agent_id(Some(agent.into())))
        .with_owner_authorized(true);
        RouteContext {
            harness: "opencode".into(),
            scope: Some(stamp),
            ..route(&session)
        }
    }

    async fn file(&self, id: &str, extra: Value) -> Value {
        let route = self.route(HIRE);
        let mut params = json!({ "requestID":id, "recipientKind":"user", "askerSessionID":route.session, "askedAt":1_001 });
        params
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        stamp_plain_ask_head(&mut params, Some(&route), &self.state).await;
        let result = self.dispatch("ask.record", params);
        assert_eq!(result["request"]["askerAgentID"], HIRE, "{result}");
        result
    }

    fn dispatch(&self, method: &str, args: Value) -> Value {
        dispatch::dispatch(method, args, &self.state.store, None).unwrap()
    }

    fn pending(&self) -> Value {
        self.dispatch("ask.list_pending_for_user", json!({}))
    }

    fn inbox(&self, id: &str) -> Vec<InboxItem> {
        self.state
            .store
            .inbox_listing(id, now_ms() as i64)
            .unwrap()
            .entries
            .into_iter()
            .map(|entry| entry.item)
            .collect()
    }

    fn retire(&self, at: i64) {
        let mut retired = self.supervisor.clone();
        retired.status = "retired".into();
        retired.terminal_at_ms = Some(at);
        retired.updated_at_ms = at;
        retired.agent_generation = 2;
        self.state
            .store
            .apply_agent_identity_page(
                &IdentityPage {
                    incarnation: INCARNATION.into(),
                    generation: 2,
                    cursor: 2,
                    entries: vec![IdentityEntry {
                        seq: 2,
                        op: "agent.dispose".into(),
                        agent_id: SUPERVISOR.into(),
                        agent_generation: 2,
                        row: retired,
                        claims: vec![],
                        old_display_name: None,
                        new_display_name: None,
                        status: None,
                        merged_into: None,
                    }],
                },
                self.epoch,
                at,
            )
            .unwrap();
    }
}

fn question() -> Value {
    json!({"question":"Should I continue?","context":"Checks are green.","options":["Continue","Wait"],"recommended":"Continue"})
}

fn observe_remote_supervisor(origin: &Rig, destination: &Rig) {
    for (rig, status) in [(origin, "held_elsewhere"), (destination, "held_here")] {
        assert!(rig
            .state
            .store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: SUPERVISOR.into(),
                status: status.into(),
                holder: Some("fixture-holder".into()),
                holder_box: Some(DESTINATION.into()),
                holder_name: None,
                epoch: 2,
                observed_at_ms: 2_000,
            })
            .unwrap());
    }
}

#[tokio::test]
async fn hire_ask_with_live_supervisor_is_not_in_the_persons_pending_list() {
    let rig = Rig::new(true);
    let recorded = rig.file(ASK, question()).await;
    let pending = rig.pending();
    assert_eq!(pending, json!([]));
    assert_eq!(recorded["request"]["recipientKind"], "supervisor");
    assert_eq!(recorded["request"]["recipientAgentID"], SUPERVISOR);
    assert!(
        plan_ask_transition_pushes(&rig.state.store, "ask.record", &json!({}), &recorded)
            .unwrap()
            .is_empty()
    );
    assert!(rig
        .state
        .store
        .pending_ask_watch_page(
            prefrontal_core_store::AppAskScope::PendingUser {
                asker_session: None
            },
            &Default::default(),
            &Default::default(),
            false,
        )
        .unwrap()
        .is_empty());
    assert_eq!(
        rig.dispatch(
            "ask.get",
            json!({"requestID":ASK,"callerOperatorAuthenticated":true})
        ),
        Value::Null
    );
}

#[tokio::test]
async fn hire_ask_without_a_live_supervisor_files_to_the_person() {
    for (reporting, retire) in [(false, false), (true, true)] {
        let rig = Rig::new(reporting);
        if retire {
            rig.retire(1_000);
        }
        let recorded = rig.file(ASK, question()).await;
        assert_eq!(recorded["request"]["recipientKind"], "user");
        assert_eq!(rig.pending()[0]["requestID"], ASK);
        assert!(rig.inbox(SUPERVISOR).is_empty());
    }
}

#[tokio::test]
async fn hire_ask_falls_back_while_remote_supervisors_local_residence_is_settling() {
    let origin = Rig::new_on_box(true, Some(ORIGIN));
    let destination = Rig::new_on_box(true, Some(DESTINATION));
    observe_remote_supervisor(&origin, &destination);

    let store = &origin.state.store;
    let candidates = store.remote_head_retirements().unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].agent_id, SUPERVISOR);
    assert_eq!(candidates[0].holder_box.as_deref(), Some(DESTINATION));
    let recorded = origin.file(ASK, question()).await;
    assert_eq!(recorded["request"]["recipientKind"], "user");
    assert_eq!(origin.pending()[0]["requestID"], ASK);
    assert!(store.fed_candidates(0, 3_000).unwrap().is_empty());

    let recorded_here = destination.file("ask_at_holder", question()).await;
    assert_eq!(recorded_here["request"]["recipientKind"], "supervisor");
    assert_eq!(recorded_here["request"]["recipientAgentID"], SUPERVISOR);
}

#[tokio::test]
async fn hire_ask_routes_to_the_remote_supervisor_after_local_residence_retires() {
    let origin = Rig::new_on_box(true, Some(ORIGIN));
    let destination = Rig::new_on_box(true, Some(DESTINATION));
    observe_remote_supervisor(&origin, &destination);

    let store = &origin.state.store;
    let candidates = store.remote_head_retirements().unwrap();
    assert_eq!(candidates.len(), 1);
    assert!(store
        .finish_remote_head_retirement(&candidates[0], Some(RemoteHeadEnd::NotFound), 3_000)
        .unwrap());

    let mut filed = question();
    filed["askedAt"] = json!(3_001);
    let recorded = origin.file(ASK, filed).await;
    assert_eq!(recorded["request"]["recipientKind"], "supervisor");
    assert_eq!(recorded["request"]["recipientAgentID"], SUPERVISOR);
    assert_eq!(origin.pending(), json!([]));
    recipient_vectors::file_for_display(&origin, "remote-head").await;
}

#[tokio::test]
async fn takeover_retirement_escalates_open_supervisor_ask_on_its_origin() {
    let origin = Rig::new_on_box(true, Some(ORIGIN));
    let destination = Rig::new_on_box(true, Some(DESTINATION));
    let recorded = origin.file(ASK, question()).await;
    assert_eq!(recorded["request"]["recipientKind"], "supervisor");
    assert_eq!(origin.pending(), json!([]));
    observe_remote_supervisor(&origin, &destination);

    let remote_answer = execute(
        &destination.state,
        &destination.route(SUPERVISOR),
        "ask",
        &json!({"action":"answer","id":ASK,"answer":"Continue"}),
        2_500,
    )
    .await
    .unwrap_err();
    assert_eq!(remote_answer.code, "ask_not_routed");

    let store = &origin.state.store;
    let candidates = store.remote_head_retirements().unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].holder_box.as_deref(), Some(DESTINATION));
    assert!(store
        .finish_remote_head_retirement(&candidates[0], Some(RemoteHeadEnd::NotFound), 3_000)
        .unwrap());

    let pending = origin.pending();
    assert_eq!(pending[0]["requestID"], ASK);
    assert_eq!(pending[0]["context"], recorded["request"]["context"]);
    assert!(store.fed_candidates(0, 3_000).unwrap().is_empty());
}

#[tokio::test]
async fn hire_ask_audience_changes_when_a_routed_supervisor_retires() {
    let rig = Rig::new(true);
    rig.file(ASK, question()).await;
    assert_eq!(rig.pending(), json!([]));
    rig.retire(2_000);
    let pending = rig.pending();
    assert_eq!(pending[0]["requestID"], ASK);
    assert_eq!(pending[0]["context"], "Checks are green.");
    assert!(rig.inbox(SUPERVISOR).is_empty());
    let read = rig.dispatch(
        "ask.get",
        json!({"requestID":ASK,"callerOperatorAuthenticated":true,"with_recipient":true}),
    );
    assert_eq!(read["recipientKind"], "user");
    assert!(read.get("recipient").is_none());
}

#[tokio::test]
async fn hire_ask_silence_timer_begins_at_retirement_fallback() {
    let rig = Rig::new(true);
    let input = serde_json::from_value(json!({
        "requestID":ASK,"recipientKind":"user","askerSessionID":"ses_parent","question":"Proceed?",
        "askedAt":1_000,"silencePolicy":{"mode":"veto_window","waitUntil":1_400,"effectiveAutonomy":0.8},
    })).unwrap();
    let store = &rig.state.store;
    store
        .record_with_head_routing(
            AskPurpose::General,
            &input,
            &[],
            &[],
            0,
            None,
            Some(HIRE),
            &prefrontal_core_store::FilingHead::Inherited,
        )
        .unwrap();
    assert!(store
        .due_user_veto_request_ids(5_000, 10)
        .unwrap()
        .is_empty());
    assert!(!store.mark_auto_proceeded(ASK, 5_000).unwrap());
    rig.retire(5_000);
    assert_eq!(rig.pending()[0]["silencePolicy"]["waitUntil"], 5_400);
    assert!(store
        .due_user_veto_request_ids(5_399, 10)
        .unwrap()
        .is_empty());
    assert_eq!(store.due_user_veto_request_ids(5_400, 10).unwrap(), [ASK]);
}

#[tokio::test]
async fn hire_ask_can_be_dismissed_by_its_hire_but_not_clarified_or_dismissed_by_the_person() {
    let rig = Rig::new(true);
    rig.file(ASK, question()).await;
    let error = dispatch::dispatch(
        "ask.request_clarification",
        json!({"requestID":ASK,"requestText":"Why?","callerOperatorAuthenticated":true}),
        &rig.state.store,
        None,
    )
    .unwrap_err();
    assert_eq!(error.code, "ask_not_user_ask");
    let result = rig.dispatch(
        "ask.resolve_user_ask",
        json!({"requestID":ASK,"askerSessionID":"ses_parent","callerOperatorAuthenticated":true}),
    );
    assert_eq!(result["ok"], false);
    let reply = execute(
        &rig.state,
        &rig.route(HIRE),
        "ask",
        &json!({"action":"dismiss","id":ASK}),
        2_000,
    )
    .await
    .unwrap();
    assert!(
        reply
            .text
            .contains("no longer waiting on the Fonso you report to"),
        "{reply:?}"
    );
    assert!(rig
        .state
        .store
        .get(ASK)
        .unwrap()
        .unwrap()
        .canceled_at
        .is_some());
    assert!(rig.inbox(SUPERVISOR).is_empty());
}

#[tokio::test]
async fn hire_ask_supervisor_actions_admit_only_the_routed_recipient() {
    let rig = Rig::new(true);
    rig.file(ASK, question()).await;
    let mut args = json!({"requestID":ASK,"answer":"Continue","__ask_supervisor_actor":SUPERVISOR});
    stamp_supervisor_ask_actor(&mut args, None, &rig.state).await;
    let error =
        dispatch::dispatch("ask.supervisor_answer", args, &rig.state.store, None).unwrap_err();
    assert_eq!(error.code, "ask_not_supervisor");
    for args in [
        json!({"action":"answer","id":ASK,"answer":"Continue"}),
        json!({"action":"escalate","id":ASK,"note":"Needs approval"}),
    ] {
        let error = execute(&rig.state, &rig.route(HIRE), "ask", &args, 2_000)
            .await
            .unwrap_err();
        assert_eq!(error.code, "ask_not_supervisor");
    }
    let error = execute(
        &rig.state,
        &rig.route(SUPERVISOR),
        "ask",
        &json!({"action":"answer","id":"ask_other","answer":"Continue"}),
        2_000,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "ask_not_routed");
    let denied = dispatch::dispatch(
        "ask.persist_answer",
        json!({"requestID":ASK,"answer":"Continue","callerOperatorAuthenticated":true}),
        &rig.state.store,
        None,
    )
    .unwrap_err();
    assert_eq!(denied.code, "ask_not_supervisor");
    assert!(rig
        .state
        .store
        .get(ASK)
        .unwrap()
        .unwrap()
        .answered_at
        .is_none());
    let reply = execute(
        &rig.state,
        &rig.route(SUPERVISOR),
        "ask",
        &json!({"action":"escalate","id":ASK,"note":" "}),
        2_000,
    )
    .await
    .unwrap_err();
    assert_eq!(reply.code, "invalid_escalation_note");
    assert_eq!(rig.pending(), json!([]));
}

/// The head that decides must see what it decides about, also after it passed the
/// question on. Its asker hasn't seen anything by that.
#[tokio::test]
async fn hire_ask_and_its_file_are_read_by_the_head_it_was_routed_to() {
    let rig = Rig::new(true);
    let store = &rig.state.store;
    let plan = prefrontal_core_module::artifacts_v2::create_artifact(
        json!({"kind":"file","title":"Plan","mime":"text/markdown","size":10,"bytes_b64":"IyBUaGUgcGxhbg=="}),
        store,
        &prefrontal_core_module::artifacts_v2::ArtifactCaller {
            agent_id: HIRE.into(),
            project_id: Some("project_fixture".into()),
        },
    )
    .unwrap();
    let plan = plan["artifact_id"].as_str().unwrap();
    let input = json!({
        "requestID":ASK,"recipientKind":"user","askerSessionID":"ses_parent",
        "question":"Should I continue?","askedAt":1_001,
    });
    store
        .record_with_head_routing(
            AskPurpose::General,
            &serde_json::from_value(input).unwrap(),
            &[],
            &[plan.into()],
            4,
            None,
            Some(HIRE),
            &prefrontal_core_store::FilingHead::Inherited,
        )
        .unwrap();
    let read = |agent: &str, extra: Value| {
        let mut args = json!({"action":"read","id":ASK});
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let (state, route) = (rig.state.clone(), rig.route(agent));
        async move { execute(&state, &route, "ask", &args, 2_000).await }
    };
    let file = json!({"attachment": plan});
    let list = |agent: &str, state: &str| {
        let args = json!({"action":"list","state":state});
        let (state, route) = (rig.state.clone(), rig.route(agent));
        async move {
            execute(&state, &route, "ask", &args, 2_000)
                .await
                .unwrap()
                .text
        }
    };
    let waiting = list(SUPERVISOR, "open").await;
    assert!(
        waiting.contains("Should I continue?") && waiting.contains(" asked you: answer it with"),
        "{waiting}"
    );
    let own = list(HIRE, "open").await;
    assert!(
        own.contains("Should I continue?") && !own.contains("asked you"),
        "{own}"
    );

    let whole = read(SUPERVISOR, json!({})).await.unwrap();
    assert!(whole.text.contains("Should I continue?"), "{whole:?}");
    let opened = read(SUPERVISOR, file.clone()).await.unwrap();
    assert!(opened.text.contains("# The plan"), "{opened:?}");
    let seen: Option<i64> = rusqlite::Connection::open(&rig.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT owner_seen_at_ms FROM ask_requests WHERE request_id=?1",
            [ASK],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(seen, None);

    let escalate = json!({"action":"escalate","id":ASK,"note":"Needs approval"});
    execute(&rig.state, &rig.route(SUPERVISOR), "ask", &escalate, 2_000)
        .await
        .unwrap();
    read(SUPERVISOR, file.clone()).await.unwrap();
    assert_eq!(list(SUPERVISOR, "open").await, "No open questions.");

    // Without the tie between the two, neither the question nor the file opens.
    let apart = Rig::new(false);
    apart.file(ASK, question()).await;
    let refused = execute(
        &apart.state,
        &apart.route(SUPERVISOR),
        "ask",
        &json!({"action":"read","id":ASK}),
        2_000,
    )
    .await;
    assert!(
        !format!("{refused:?}").contains("Should I continue?"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn hire_ask_form_can_be_updated_then_answered_by_its_supervisor() {
    let rig = Rig::new(true);
    let record = rig.file(ASK, json!({"title":"Pick the next step", "questions":[{
        "id":"next","title":"Where should work continue?","kind":"single","recommended":"left",
        "options":[{"id":"left","label":"Start left"},{"id":"right","label":"Start right"}]
    }]})).await;
    assert_eq!(record["request"]["recipientAgentID"], SUPERVISOR);
    let updated = rig.dispatch(
        "ask.update_user_ask",
        json!({"requestID":ASK,"askerSessionID":"ses_parent","context":"New context"}),
    );
    assert_eq!(updated["status"], "updated", "{updated}");
    assert_eq!(rig.pending(), json!([]));
    let items = rig.inbox(SUPERVISOR);
    assert!(items.iter().any(|item| item.family == "ask_wake"
        && item.source["revision"] == 2
        && item.source["full_text"]
            .as_str()
            .unwrap()
            .contains("New context")));
    let reply = execute(
        &rig.state,
        &rig.route(SUPERVISOR),
        "ask",
        &json!({"action":"answer","id":ASK,"answers":{"next":"right"}}),
        2_000,
    )
    .await
    .unwrap();
    let answered = &reply.structured.unwrap()["request"];
    assert_eq!(answered["answeredBy"], SUPERVISOR);
    assert!(answered["answer"].as_str().unwrap().contains("Start right"));
}

#[tokio::test]
async fn hire_ask_supervisor_route_vector_pins_the_real_handlers() {
    let rig = Rig::new(true);
    let recorded = rig.file(ASK, question()).await["request"].clone();
    let item = rig
        .inbox(SUPERVISOR)
        .into_iter()
        .find(|item| item.family == "ask_wake")
        .unwrap();
    let inbox = json!({"family":item.family,"target":item.target,"notice":item.notice,"source":item.source});
    let pending = rig.pending();
    assert_eq!(pending, json!([]));

    let route = rig.route(SUPERVISOR);
    let answer = execute(
        &rig.state,
        &route,
        "ask",
        &json!({"action":"answer","id":ASK,"answer":"Continue"}),
        2_000,
    )
    .await
    .unwrap();
    let mut answer_result = answer.structured.unwrap();
    assert_eq!(answer_result["request"]["answeredBy"], SUPERVISOR);
    assert!(rig
        .inbox(HIRE)
        .iter()
        .any(|item| item.family == "user_answer"
            && item.source["full_text"]
                .as_str()
                .unwrap()
                .contains(SUPERVISOR)));
    assert_eq!(rig.pending(), json!([]));
    assert!(answer_result["request"]["answeredAt"].as_i64().is_some());
    assert_eq!(
        answer_result["request"]["answeredAtMs"],
        answer_result["request"]["answeredAt"]
    );
    answer_result["request"]["answeredAt"] = json!(2_000);
    answer_result["request"]["answeredAtMs"] = json!(2_000);

    const ESCALATED: &str = "ask_escalated";
    rig.file(ESCALATED, question()).await;
    let note = "Please choose before the next change.";
    let result = execute(
        &rig.state,
        &route,
        "ask",
        &json!({"action":"escalate","id":ESCALATED,"note":note}),
        2_000,
    )
    .await
    .unwrap();
    let mut escalate_result = result.structured.unwrap();
    assert_eq!(escalate_result["request"]["requestID"], ESCALATED);
    assert_eq!(escalate_result["request"]["recipientKind"], "user");
    assert_eq!(
        escalate_result["request"]["context"],
        format!("Checks are green.\n\nNote from the Fonso it reports to:\n{note}")
    );
    assert_eq!(rig.pending()[0], escalate_result["request"]);
    assert_eq!(
        plan_ask_transition_pushes(
            &rig.state.store,
            "ask.supervisor_escalate",
            &json!({"requestID":ESCALATED}),
            &escalate_result
        )
        .unwrap()
        .len(),
        1
    );
    assert!(escalate_result["escalatedAtMs"].as_i64().is_some());
    escalate_result["escalatedAtMs"] = json!(2_000);
    let user_answer = rig.dispatch(
        "ask.persist_answer",
        json!({"requestID":ESCALATED,"answer":"Wait","callerOperatorAuthenticated":true}),
    );
    assert_eq!(user_answer["ok"], true, "{user_answer}");
    assert!(rig
        .inbox(SUPERVISOR)
        .iter()
        .any(|item| item.source["supervisor_answer_for"] == ESCALATED));

    let actual = json!({"tag":"ask-head-agent-v1","recorded":recorded,"supervisor_inbox_item":inbox,
        "answer":answer_result,"escalate":escalate_result,"list_pending_for_user":pending});
    let bytes = format!("{}\n", serde_json::to_string_pretty(&actual).unwrap());
    let path = std::env::var_os("ASK_SUPERVISOR_VECTOR_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/ask-head-agent-v1/supervisor.json")
        });
    if std::env::var_os("UPDATE_ASK_SUPERVISOR_VECTOR").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(std::fs::read(&path).unwrap(), bytes.as_bytes());
}

/// The decision-wait alert ("{agent} has waited 3 hours for your answer")
/// counts from the escalation that first put a supervisor-held ask in front of
/// the person, as the silence timer and the resend of a missed first phone
/// push already do, not from the hire's first filing.
#[tokio::test]
async fn escalated_hire_ask_decision_wait_counts_from_the_escalation() {
    const HOUR: i64 = 60 * 60_000;
    const DELAY: i64 = 3 * HOUR;
    let rig = Rig::new(true);
    let store = &rig.state.store;
    let now = now_ms() as i64;
    let asked_at = now - 4 * HOUR;
    // The decision-wait clock started before the hire asked, as on a store
    // that has been running for a while.
    store
        .scan_user_notice_decision_wait(asked_at - HOUR, DELAY, &Default::default())
        .unwrap();
    let mut filed = question();
    filed["askedAt"] = json!(asked_at);
    let recorded = rig.file(ASK, filed).await;
    assert_eq!(recorded["request"]["recipientKind"], "supervisor");
    // The supervisor held the ask for four hours and now passes it on.
    execute(
        &rig.state,
        &rig.route(SUPERVISOR),
        "ask",
        &json!({"action":"escalate","id":ASK,"note":"Only the person can decide this."}),
        now,
    )
    .await
    .unwrap();
    let escalated = store.get(ASK).unwrap().unwrap();
    assert_eq!(escalated.recipient_kind.as_str(), "user");
    let raised = store
        .scan_user_notice_decision_wait(now + 60_000, DELAY, &Default::default())
        .unwrap();
    assert!(
        raised.is_empty(),
        "the person received ask {ASK} one minute ago, yet the decision-wait scan raised {:?}",
        raised
            .iter()
            .map(|id| store.get_user_notice(*id).unwrap().unwrap().key)
            .collect::<Vec<_>>()
    );
    // Once the person has had it for the whole delay, the alert is due.
    let raised = store
        .scan_user_notice_decision_wait(now + 60_000 + DELAY, DELAY, &Default::default())
        .unwrap();
    assert_eq!(raised.len(), 1);
}
