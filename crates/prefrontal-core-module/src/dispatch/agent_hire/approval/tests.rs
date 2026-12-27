use super::*;
use prefrontal_base::agent_hire::{HireCheckFailure, HireChecks, HireHarness};
use prefrontal_base::runner_head::ModelRef;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::{AskRequest, PersistAnswerResult, ResolveUserAskResult};
use prefrontal_core_store::agent_identity_replica::{
    IdentityAgent, IdentitySnapshot, Placement, PlacementSnapshot,
};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::hire_request::{
    HireLaunch, HirePlacement, HireStep, RegisterHireRequest,
};
use prefrontal_test_support::ScratchDir;
use serde_json::Value;

mod retire;
mod runner;

const HEAD: &str = "agent_aaaaaaaa";
const HIREE: &str = "agent_bbbbbbbb";
const WORKSPACE_HEAD: &str = "agent_cccccccc";
const PROJECT: &str = "hire-proposal-project";
const WORKSPACE: &str = "hire-proposal-workspace";
const AT: i64 = 10;

fn open(dir: &ScratchDir) -> AlfonsoCoreStore {
    let path = dir.path().join("core.db");
    let descriptor =
        prefrontal_core_store::dev_descriptor("hire-decision-test", path.to_string_lossy());
    if path.exists() {
        // The fixture switches from a local registry to an identity replica
        // before testing. Reopen with the production migration chain for replicas.
        prefrontal_core_store::open_cut_migrated_for_tests(&descriptor).unwrap()
    } else {
        prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap()
    }
}

fn identity(id: &str, role: AgentRole) -> IdentityAgent {
    IdentityAgent {
        agent_id: id.into(),
        name: id.into(),
        name_version: 1,
        name_normalization_version: 1,
        tag: id.into(),
        role,
        labels: vec![],
        project_id: (role != AgentRole::WorkspaceHead).then(|| PROJECT.into()),
        workspace_id: (role == AgentRole::WorkspaceHead).then(|| WORKSPACE.into()),
        avatar: None,
        github_identity: None,
        status: "live".into(),
        merged_into: None,
        supervisor_agent_id: (role == AgentRole::Hiree).then(|| HEAD.into()),
        request_key: None,
        created_at_ms: 1,
        updated_at_ms: 1,
        terminal_at_ms: None,
        agent_generation: 1,
    }
}

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("hire-decision");
    let store = open(&dir);
    let epoch = store.begin_agent_identity_sync("hire-decision").unwrap();
    store
        .replace_agent_identity_snapshot(
            &IdentitySnapshot {
                incarnation: "0123456789abcdef".into(),
                generation: 1,
                agents: vec![
                    identity(HEAD, AgentRole::Head),
                    identity(HIREE, AgentRole::Hiree),
                    identity(WORKSPACE_HEAD, AgentRole::WorkspaceHead),
                ],
                claims: vec![],
            },
            epoch,
            3,
        )
        .unwrap();
    store.activate_agent_identity_replica(4).unwrap();
    store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "hire-decision".into(),
            last_success_ms: 4,
            lag_ms: 0,
            projects: vec![Placement {
                rootless: false,
                project_id: PROJECT.into(),
                workspace_id: Some(WORKSPACE.into()),
                roots: vec![dir.path().to_string_lossy().into_owned()],
            }],
        })
        .unwrap();
    (dir, store)
}

fn params() -> Value {
    json!({"name":"New hire", "tag":"new-hire", "persona":"swe-head", "purpose":"Track regressions",
        "placement":{"project_id":PROJECT,"hire":true}, "harness":"broca",
        "model":{"provider":"anthropic","model":"claude-opus-4-7"}})
}

fn record(
    store: &AlfonsoCoreStore,
    proposer: &str,
    action: &HireDecisionAction,
) -> Result<AskRequest, &'static str> {
    store
        .record_hire_decision(
            proposer,
            &serde_json::from_value(json!({
                "recipientKind":"user", "askerSessionID":"ses_proposer", "question":"Hire?",
                "options":[{"label":"Approve"},{"label":"Decline"}], "askedAt":AT - 1,
            }))
            .unwrap(),
            action,
        )
        .unwrap()
}

fn proposal(store: &AlfonsoCoreStore) -> AskRequest {
    record(store, HEAD, &HireDecisionAction::Hire { params: params() }).unwrap()
}

fn answer(store: &AlfonsoCoreStore, ask: &AskRequest, answer: &str) -> PersistAnswerResult {
    store
        .persist_answer_by(&ask.request_id, answer, AT, Some("person"))
        .unwrap()
}

fn wire(store: &AlfonsoCoreStore, ask: &AskRequest) -> Value {
    let current = AskStore::get(store, &ask.request_id).unwrap().unwrap();
    store.ask_wire_projection(&current).unwrap()
}

fn due(store: &AlfonsoCoreStore, now: i64) -> HireDecision {
    let mut due = store.due_hire_decisions(now).unwrap();
    assert_eq!(due.len(), 1);
    due.pop().unwrap()
}

fn notices(store: &AlfonsoCoreStore, family: &str) -> Vec<String> {
    store
        .with_board_write_for_test(|conn| {
            let mut query = conn.prepare(
                "SELECT source_json FROM inbox_item WHERE delegated_source=?1 AND target_id=?2",
            )?;
            let rows = query.query_map(rusqlite::params![family, HEAD], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap()
}

#[tokio::test]
async fn recorded_approve_survives_restart_and_double_answer() {
    let (dir, store) = fixture();
    let ask = proposal(&store);
    assert!(
        ApprovedHire::from_recorded_approval(&store, &ask.request_id)
            .unwrap()
            .is_none()
    );
    for invalid in ["approve", "Approve with a note", "approved_with_changes"] {
        assert!(store
            .persist_answer_by(&ask.request_id, invalid, AT, Some("person"))
            .is_err());
    }
    assert!(matches!(
        answer(&store, &ask, "Approve"),
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    assert!(matches!(
        answer(&store, &ask, "Approve"),
        PersistAnswerResult::Ok {
            already_answered: true,
            ..
        }
    ));
    assert!(matches!(
        answer(&store, &ask, "Decline"),
        PersistAnswerResult::Conflict(_)
    ));
    assert!(!store
        .mark_answer_delivered_at_revision(&ask.request_id, AT, None)
        .unwrap());
    assert!(matches!(
        store
            .resolve_user_ask_by(&ask.request_id, "person", true, None, AT + 1)
            .unwrap(),
        ResolveUserAskResult::AlreadyAnswered(_)
    ));
    let revision = wire(&store, &ask)["revision"].clone();
    drop(store);
    let store = open(&dir);
    assert!(
        ApprovedHire::from_recorded_approval(&store, &ask.request_id)
            .unwrap()
            .is_some()
    );
    let decision = due(&store, AT);
    let result = drive_hire(
        &store,
        &decision,
        || AT,
        async || HireReply::Started {
            agent_id: HIREE.into(),
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result, ("started".into(), Some(HIREE.into())));
    assert!(store
        .finish_hire_decision(&decision, &result.0, result.1.as_deref(), false, AT + 1)
        .unwrap());
    assert!(!store
        .finish_hire_decision(&decision, "declined", None, false, AT + 2)
        .unwrap());
    assert!(store.due_hire_decisions(i64::MAX).unwrap().is_empty());
    assert!(
        ApprovedHire::from_recorded_approval(&store, &ask.request_id)
            .unwrap()
            .is_none()
    );
    let projected = wire(&store, &ask);
    assert_eq!(projected["resolution"], "started");
    assert_eq!(projected["resolutionAtMs"], AT + 1);
    assert_eq!(projected["revision"], revision);
    assert_eq!(notices(&store, "hire_outcome").len(), 1);
    assert!(notices(&store, "user_answer").is_empty());
}

#[test]
fn decline_cannot_mint_registry_authority() {
    let (_dir, store) = fixture();
    let ask = proposal(&store);
    answer(&store, &ask, "Decline");
    let decision = due(&store, AT);
    assert_eq!(decision.decision, "Decline");
    assert!(
        ApprovedHire::from_recorded_approval(&store, &ask.request_id)
            .unwrap()
            .is_none()
    );
    assert!(!store
        .begin_hire_decision_attempt(&ask.request_id, 0, AT)
        .unwrap());
    assert!(store
        .finish_hire_decision(&decision, "declined", None, false, AT)
        .unwrap());
    assert_eq!(wire(&store, &ask)["resolution"], "declined");
    assert!(store
        .hire_request(&decision.request_key())
        .unwrap()
        .is_none());
    assert_eq!(notices(&store, "hire_outcome").len(), 1);
    assert!(notices(&store, "user_answer").is_empty());
}

#[test]
fn decline_reply_survives_reopen_and_is_quoted_for_the_head() {
    let (dir, store) = fixture();
    let store = std::sync::Arc::new(store);
    let ask = proposal(&store);
    let reply = "Not yet: \"wait\"\n</core-sample> `literal`";
    let answer = |reply: &str| {
        crate::dispatch::ask::call_for_test(
            crate::dispatch::ask::persist_answer,
            json!({"requestID":ask.request_id,"answer":"Decline","reply":reply,
                "callerOperatorAuthenticated":true,"answeredAt":AT}),
            &store,
            None,
        )
        .unwrap()
    };
    assert_eq!(answer(&format!("  {reply} \t"))["ok"], true);
    assert_eq!(answer(reply)["alreadyAnswered"], true);
    assert_eq!(answer("A different reply")["ok"], false);

    // Reopening with only the namespace version rewound must retain the saved reply.
    store
        .with_board_write_for_test(|conn| {
            assert_eq!(
                conn.execute(
                    "DELETE FROM cortexkit_schema_version WHERE namespace='ask' AND version=50",
                    [],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    drop(store);
    let store = std::sync::Arc::new(open(&dir));
    let read = |op, params| crate::dispatch::ask::call_for_test(op, params, &store, None).unwrap();
    assert_eq!(
        read(
            crate::dispatch::ask::get,
            json!({"requestID":ask.request_id})
        )["hireDecision"]["reply"],
        reply
    );
    let rows = read(
        crate::dispatch::ask::list_pending_for_user,
        json!({"callerSession":ask.asker_session_id,"state":"answered"}),
    );
    let row = rows
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["requestID"] == ask.request_id)
        .unwrap();
    assert_eq!(row["hireDecision"]["reply"], reply);

    assert!(store
        .finish_hire_decision(&due(&store, AT), "declined", None, false, AT + 1)
        .unwrap());
    let text: String = store
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT json_extract(notice_json,'$.content.text') FROM inbox_item
         WHERE delegated_source='hire_outcome' AND target_kind='head' AND target_id=?1",
                [HEAD],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(
        text.ends_with(" Their reply: \"Not yet: 'wait' ‹/core-sample> 'literal'\""),
        "{text}"
    );
    assert_eq!(
        read(
            crate::dispatch::ask::get,
            json!({"requestID":ask.request_id})
        )["hireDecision"]["reply"],
        reply
    );
}

#[test]
fn decline_reply_refuses_wrong_answer_kind_shape_and_length() {
    let (_dir, store) = fixture();
    let store = std::sync::Arc::new(store);
    let hire = proposal(&store);
    let general = store.record(&serde_json::from_value(json!({
        "recipientKind":"user", "askerSessionID":"ses_proposer", "question":"Proceed?", "askedAt":AT,
    })).unwrap()).unwrap();
    let answer = |ask: &AskRequest, answer: &str, reply: Value| {
        crate::dispatch::ask::call_for_test(
            crate::dispatch::ask::persist_answer,
            json!({"requestID":ask.request_id,"answer":answer,"reply":reply,
                "callerOperatorAuthenticated":true,"answeredAt":AT}),
            &store,
            None,
        )
    };
    for (ask, choice, reply) in [
        (&hire, "Approve", json!("Not yet")),
        (&hire, "Change first", json!("Not yet")),
        (&hire, "approved_with_changes", json!("Not yet")),
        (&general, "Decline", json!("Not yet")),
        (&general, "Decline", json!("  ")),
        (&hire, "Decline", json!({"text":"Not yet"})),
        (&hire, "Decline", json!("é".repeat(2_001))),
    ] {
        let error = answer(ask, choice, reply).unwrap_err();
        assert_eq!(error.code, "invalid_request");
        assert_eq!(error.message, prefrontal_core_store::DECLINE_REPLY_REFUSAL);
        assert!(AskStore::get(store.as_ref(), &ask.request_id)
            .unwrap()
            .unwrap()
            .answer
            .is_none());
    }
    let boundary = "é".repeat(2_000);
    assert_eq!(
        answer(&hire, "Decline", json!(format!(" {boundary} "))).unwrap()["request"]
            ["hireDecision"]["reply"],
        boundary
    );
    let blank = proposal(&store);
    assert!(
        answer(&blank, "Decline", json!(" \n\t ")).unwrap()["request"]["hireDecision"]
            .get("reply")
            .is_none()
    );
}

fn launch(dir: &ScratchDir, params: &Value) -> HireLaunch {
    HireLaunch {
        runner_module: "broca".into(),
        harness: "broca".into(),
        model: params["model"].clone(),
        bound_folder: dir.path().to_string_lossy().into_owned(),
    }
}

async fn exhaust(known: bool, code: &str) {
    let (dir, mut store) = fixture();
    let ask = proposal(&store);
    answer(&store, &ask, "Approve");
    let mut now = AT;
    let key = due(&store, now).request_key();
    let mut raw = params();
    raw["request_key"] = json!(key);
    let placement = HirePlacement::Hiree(PROJECT.into());
    let valid = launch(&dir, &raw);
    let agent = known.then(|| HIREE.to_owned());
    let step = if known { HireStep::C } else { HireStep::B };
    for i in 0..10 {
        let decision = due(&store, now);
        assert_eq!(decision.attempts, i);
        let result = drive_hire(
            &store,
            &decision,
            || now,
            async || {
                if i == 0 {
                    assert!(matches!(
                        store
                            .register_hire_request_for(
                                &key,
                                &raw,
                                &placement,
                                Ok(&valid),
                                now,
                                Some(HEAD),
                                None,
                                None,
                            )
                            .unwrap(),
                        RegisterHireRequest::Present(_)
                    ));
                    if known {
                        store
                            .checkpoint_hire_step(&key, HireStep::B, HIREE, now)
                            .unwrap();
                    }
                }
                let reply = HireReply::failed(step, code, agent.clone());
                store.record_hire_reply(&key, &reply, now).unwrap();
                reply
            },
        )
        .await
        .unwrap();
        if i < 9 {
            assert!(result.is_none());
            assert!(notices(&store, "hire_outcome").is_empty());
            let delay = [
                30_000, 60_000, 120_000, 240_000, 480_000, 960_000, 1_920_000, 3_600_000, 3_600_000,
            ][i as usize];
            assert!(store
                .due_hire_decisions(now + delay - 1)
                .unwrap()
                .is_empty());
            now += delay;
            if i == 4 {
                drop(store);
                store = open(&dir);
            }
        } else {
            assert_eq!(result, Some((code.into(), agent.clone())));
            // Lose the process after the final failed reply, before writing the outcome.
            now += 3_600_000;
        }
    }
    drop(store);
    let store = open(&dir);
    let decision = due(&store, now);
    assert_eq!(decision.attempts, HIRE_DECISION_MAX_ATTEMPTS);
    let recovered = drive_hire(
        &store,
        &decision,
        || now,
        async || panic!("the final attempt already ran"),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(recovered, (code.into(), agent.clone()));
    store
        .finish_hire_decision(&decision, &recovered.0, recovered.1.as_deref(), false, now)
        .unwrap();
    assert!(store.due_hire_decisions(i64::MAX).unwrap().is_empty());
    assert!(
        ApprovedHire::from_recorded_approval(&store, &ask.request_id)
            .unwrap()
            .is_none()
    );
    let current = store.hire_request(&key).unwrap().unwrap();
    assert_eq!(current.agent_id, agent);
    assert_eq!(wire(&store, &ask)["resolution"], code);
    let notice = notices(&store, "hire_outcome");
    assert_eq!(notice.len(), 1);
    if code == "hire_catalog_identity_pending" {
        let body: String = store
            .with_board_write_for_test(|conn| {
                conn.query_row(
                    "SELECT notice_json FROM inbox_item WHERE delegated_source='hire_outcome' AND target_id=?1",
                    [HEAD],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert!(body.contains("may already exist without its approved persona"));
    }
    assert_eq!(
        serde_json::from_str::<Value>(&notice[0]).unwrap()["agent_id"],
        json!(agent)
    );
    if known {
        let list = store.hire_decision_list(HEAD).unwrap();
        assert!(list.iter().any(|entry| entry["agent_id"] == HIREE
            && entry["state"] == "failed"
            && entry["code"] == code));
    } else {
        assert!(store
            .hire_decision_list(HEAD)
            .unwrap()
            .iter()
            .all(|entry| entry["ask_id"].is_null()));
    }
}

#[tokio::test]
async fn attempts_exhausted_with_agent_id() {
    exhaust(true, "persona_failed").await;
}

#[tokio::test]
async fn attempts_exhausted_without_agent_id() {
    exhaust(false, "identity_pending").await;
}

#[tokio::test]
async fn catalog_hire_exhausted_attempts_report_possible_partial_creation() {
    exhaust(false, "hire_catalog_identity_pending").await;
}

#[test]
fn role_and_placement_admission_are_distinct() {
    let (dir, store) = fixture();
    assert!(store.hire_tool_allowed(HEAD).unwrap());
    assert!(!store.hire_tool_allowed(HIREE).unwrap());
    assert!(store.hire_tool_allowed(WORKSPACE_HEAD).unwrap());
    let good = HireDecisionAction::Hire { params: params() };
    let mut wrong = params();
    wrong["placement"]["project_id"] = json!("other");
    assert_eq!(
        record(&store, HEAD, &HireDecisionAction::Hire { params: wrong }),
        Err("placement_not_allowed")
    );
    let proposal = record(&store, WORKSPACE_HEAD, &good).unwrap();
    answer(&store, &proposal, "Approve");
    store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "unplaced".into(),
            last_success_ms: 20,
            lag_ms: 0,
            projects: vec![Placement {
                rootless: false,
                project_id: PROJECT.into(),
                workspace_id: None,
                roots: vec![dir.path().to_string_lossy().into_owned()],
            }],
        })
        .unwrap();
    let decision = due(&store, AT);
    assert!(matches!(
        store
            .register_hire_request_for(
                &decision.request_key(),
                &params(),
                &HirePlacement::Hiree(PROJECT.into()),
                Ok(&launch(&dir, &params())),
                20,
                Some(WORKSPACE_HEAD),
                None,
                None,
            )
            .unwrap(),
        RegisterHireRequest::PlacementNotAllowed
    ));
    assert_eq!(
        record(&store, WORKSPACE_HEAD, &good),
        Err("placement_not_allowed")
    );
    let retire = HireDecisionAction::Retire {
        agent_id: HIREE.into(),
    };
    assert_eq!(
        record(&store, WORKSPACE_HEAD, &retire),
        Err("not_supervisor")
    );
    assert!(record(&store, HEAD, &retire).is_ok());
}

#[test]
fn edited_hire_answers_and_links_atomically_without_approval_authority() {
    let (dir, store) = fixture();
    let original = HireDecisionAction::Hire { params: params() };
    let ask = store.record_hire_decision(HEAD, &serde_json::from_value(json!({
        "requestID":"ask_edited_hire", "recipientKind":"user", "askerSessionID":"ses_proposer",
        "question":"Hire?", "options":[{"label":"Approve"},{"label":"Decline"}], "askedAt":AT - 1,
    })).unwrap(), &original).unwrap().unwrap();
    let sample: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/hire-decision/change-first.json"
    ))
    .unwrap();
    let refusal: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/hire-decision/proposal-not-open.json"
    ))
    .unwrap();
    assert_eq!(sample["method"], "agent.hire");
    let changed = &sample["params"];
    let key = changed["request_key"].as_str().unwrap();
    let register = |raw: &Value| {
        store
            .register_hire_request_for(
                raw["request_key"].as_str().unwrap(),
                raw,
                &HirePlacement::Hiree(PROJECT.into()),
                Ok(&launch(&dir, raw)),
                AT,
                None,
                Some((raw["proposal"].as_str().unwrap(), "person")),
                None,
            )
            .unwrap()
    };
    let RegisterHireRequest::Present(request) = register(changed) else {
        panic!("expected a registered edited hire");
    };
    assert_eq!(request.params, *changed);
    assert_eq!(request.supervisor_agent_id.as_deref(), Some(HEAD));
    assert_eq!(wire(&store, &ask)["answer"], "approved_with_changes");
    assert_eq!(wire(&store, &ask)["answeredBy"], "person");
    assert!(matches!(
        register(&refusal["params"]),
        RegisterHireRequest::ProposalNotOpen
    ));
    assert_eq!(refusal["result"]["code"], "proposal_not_open");
    assert!(store
        .hire_request(refusal["params"]["request_key"].as_str().unwrap())
        .unwrap()
        .is_none());
    assert!(matches!(
        answer(&store, &ask, "Approve"),
        PersistAnswerResult::Conflict(_)
    ));
    let pending = due(&store, AT);
    assert_eq!(pending.ask_id, ask.request_id);
    assert_eq!(pending.decision, "approved_with_changes");
    assert_eq!(pending.edited_request_key.as_deref(), Some(key));
    assert_eq!(pending.attempts, 0);
    assert!(
        ApprovedHire::from_recorded_approval(&store, &ask.request_id)
            .unwrap()
            .is_none()
    );
    assert!(notices(&store, "user_answer").is_empty());

    store
        .checkpoint_hire_step(key, HireStep::B, HIREE, AT + 1)
        .unwrap();
    store
        .record_hire_reply(
            key,
            &HireReply::failed(HireStep::C, "persona_failed", Some(HIREE.into())),
            AT + 2,
        )
        .unwrap();
    assert!(store.ended_edited_hires(None).unwrap().is_empty());
    assert!(wire(&store, &ask)["resolution"].is_null());
    assert!(notices(&store, "hire_outcome").is_empty());
    assert!(store
        .hire_decision_list(HEAD)
        .unwrap()
        .iter()
        .any(|entry| entry["agent_id"] == HIREE && entry["state"] == "failed"));
    for (i, step) in [HireStep::C, HireStep::D, HireStep::E, HireStep::F]
        .into_iter()
        .enumerate()
    {
        store
            .checkpoint_hire_step(key, step, HIREE, AT + 3 + i as i64)
            .unwrap();
    }
    store
        .record_hire_reply(
            key,
            &HireReply::Started {
                agent_id: HIREE.into(),
            },
            AT + 7,
        )
        .unwrap();
    drop(store);
    let store = open(&dir);
    let mut ended = store.ended_edited_hires(None).unwrap();
    let decision = ended.pop().unwrap();
    assert!(ended.is_empty());
    let request = store.hire_request(key).unwrap().unwrap();
    assert_eq!(json!(request.terminal_reply().unwrap()), sample["result"]);
    let (code, agent) = reply_outcome(request.terminal_reply().unwrap());
    assert!(store
        .finish_hire_decision(&decision, code, agent, false, AT + 8)
        .unwrap());
    assert!(store.ended_edited_hires(None).unwrap().is_empty());
    assert_eq!(wire(&store, &ask)["resolution"], "started");
    let notice = notices(&store, "hire_outcome");
    assert_eq!(notice.len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(&notice[0]).unwrap()["changed_fields"],
        json!(["name", "persona", "purpose"])
    );
}

struct NoDispose;

#[subc_client_rs::async_trait]
impl IdentityRelay for NoDispose {
    async fn call(
        &self,
        op: &str,
        _: Value,
    ) -> Result<Value, prefrontal_base::agent_identity_relay::RelayFailure> {
        panic!("a mismatched approval must not reach {op}");
    }
}

struct Checks;

#[subc_client_rs::async_trait]
impl HireChecks for Checks {
    fn installed_packages(&self) -> Arc<prefrontal_base::catalog_install::InstalledPackages> {
        Arc::new(
            prefrontal_base::catalog_install::InstalledPackages::from_test_head_manifest(
                include_str!("../../../agent_configuration/configuration-fixture.md"),
            ),
        )
    }

    async fn model_offered(&self, _: HireHarness, _: &ModelRef) -> Result<bool, String> {
        Ok(true)
    }
    async fn require_project_folder_approval(
        &self,
        _: &str,
        _: &str,
    ) -> Result<(), HireCheckFailure> {
        Ok(())
    }
    async fn approved_workspace_root(&self, _: &str) -> Result<String, HireCheckFailure> {
        panic!("a hiree launches in a project")
    }
    fn activate_persona(&self, _: &str, _: Option<&str>) -> Result<(), subc_protocol::ErrorBody> {
        panic!("create has not succeeded")
    }
}

#[derive(Default)]
struct CaptureCreate(std::sync::Mutex<Vec<Value>>);

#[subc_client_rs::async_trait]
impl IdentityRelay for CaptureCreate {
    async fn call(
        &self,
        op: &str,
        body: Value,
    ) -> Result<Value, prefrontal_base::agent_identity_relay::RelayFailure> {
        assert_eq!(op, "agent.create");
        self.0.lock().unwrap().push(body);
        Err(
            prefrontal_base::agent_identity_relay::RelayFailure::OutcomeUnknown(
                "test dropped reply".into(),
            ),
        )
    }
}

#[tokio::test]
async fn restart_approval_admits_only_the_recorded_create() {
    let (dir, store) = fixture();
    let ask = proposal(&store);
    answer(&store, &ask, "Approve");
    drop(store);
    let store = open(&dir);
    let decision = due(&store, AT);
    let authority = ApprovedHire::from_recorded_approval(&store, &ask.request_id)
        .unwrap()
        .unwrap();
    let relay = CaptureCreate::default();
    let refused = dispatch_hire_retire(
        &store,
        &relay,
        json!({"agent_id":HIREE,"request_key":decision.request_key()}),
        &authority,
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "caller_not_admitted");
    let result = drive_hire(
        &store,
        &decision,
        || AT,
        async || {
            run_approved(&store, &relay, &Checks, &authority, |_| async {
                panic!("create reply was dropped")
            })
            .await
        },
    )
    .await
    .unwrap();
    assert!(result.is_none());
    let request = store
        .hire_request(&decision.request_key())
        .unwrap()
        .unwrap();
    assert_eq!(request.last_completed_step, Some(HireStep::A));
    assert!(
        matches!(request.reply, Some(HireReply::Failed { code, .. }) if code == "identity_pending")
    );
    let sent = relay.0.lock().unwrap();
    assert!(!sent.is_empty());
    for body in sent.iter() {
        assert_eq!(body["role"], "hiree");
        assert_eq!(
            body["request_key"],
            format!("hire:{}", decision.request_key())
        );
        assert_eq!(body["name"], params()["name"]);
        assert_eq!(body["supervisor_agent_id"], HEAD);
    }
}

#[tokio::test]
async fn recorded_retire_cannot_dispose_the_wrong_target() {
    let (_dir, store) = fixture();
    let ask = record(
        &store,
        HEAD,
        &HireDecisionAction::Retire {
            agent_id: HIREE.into(),
        },
    )
    .unwrap();
    answer(&store, &ask, "Approve");
    let decision = due(&store, AT);
    let approval = ApprovedHire::from_recorded_approval(&store, &ask.request_id)
        .unwrap()
        .unwrap();
    let error = dispatch_hire_retire(
        &store,
        &NoDispose,
        json!({"agent_id":HEAD,"request_key":decision.request_key()}),
        &approval,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "caller_not_admitted");
    let error = dispatch_hire_retire(
        &store,
        &NoDispose,
        json!({"agent_id":HIREE,"request_key":"different"}),
        &approval,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "caller_not_admitted");
    assert!(store
        .agent_identity_relay_intent(&decision.request_key())
        .unwrap()
        .is_none());
}

#[test]
fn runner_catalog_accepts_omissions_for_owned_and_direct_head_tools() {
    use prefrontal_base::forwarding_provider::{answer_catalog_offering, ServedTools};
    let served = ServedTools::from_catalog_modules(&[]);
    let catalog = |params| {
        answer_catalog_offering(
            &json!({"preset":"runner_head","params":params}),
            &served,
            None,
            true,
        )
    };
    let names = |answer: Value| {
        answer["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let original = names(catalog(json!({})).unwrap());
    assert!(original.iter().any(|name| name == "hire"));
    assert_eq!(
        names(catalog(json!({"omit_head_tools":["hire"]})).unwrap()),
        original
            .into_iter()
            .filter(|name| name != "hire")
            .collect::<Vec<_>>()
    );
    let direct = ["browser_use", "computer_use", "web_search", "code_search"];
    let omitted = names(catalog(json!({"omit_head_tools":direct})).unwrap());
    let baseline = names(catalog(json!({})).unwrap());
    assert!(baseline.iter().all(|name| !direct.contains(&name.as_str())));
    assert_eq!(omitted, baseline);
    assert!(catalog(json!({"omit_head_tools":["nonexistent"]})).is_err());
}
