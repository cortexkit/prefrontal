use std::path::PathBuf;
use std::sync::Arc;

use prefrontal_base::llm_runner_consumer::{
    deterministic_run_id_for_send, LlmRunnerLineageRunState, LlmRunnerLineageState,
    LlmRunnerReadSnapshot, LlmRunnerRunResult, LlmRunnerStatusSnapshot,
};
use prefrontal_base::routing_cooldown::PanelMember;
use prefrontal_base::structured_output::{RunReport, SEND_FIELD};
use prefrontal_campaign::consult::seat_prompt::SeatPrompt;
use prefrontal_campaign::consult::service_items::ConsultProbeScript;
use prefrontal_campaign::seat_record::SeatRecordTool;
use prefrontal_core::campaign::{
    CampaignPhase, CampaignStore, MutationOutcome, OpenSpecRoundInput,
};
use prefrontal_core::consult::{
    AttemptTrigger, ConsultCasOutcome, ConsultPhase, ConsultStore, CreateConsultInput,
    FenceOutcome, LlmAttemptRecord, PanelRoundInput,
};
use prefrontal_core_store::{
    work_graph_fixtures::spec_test::SpecCampaignFixture, AlfonsoCoreStore, ProjectIdentitySnapshot,
    SeatRecordItem,
};
use serde_json::{json, Value};
use subc_client_rs::test_support::ModuleHarness;

use crate::{bind_identity_tests::initialized_handler_at, CoreHandler, CoreState};

const ID: &str = "ct_seat_record_dispatch";

pub(super) fn now() -> i64 {
    crate::now_ms() as i64
}

pub(super) struct Seats {
    handler: CoreHandler,
    pub(super) state: Arc<CoreState>,
    root: PathBuf,
    tool: SeatRecordTool,
}

impl Seats {
    pub(super) fn new(tool: SeatRecordTool) -> Self {
        let (handler, root) = initialized_handler_at();
        let state = handler.state().unwrap();
        state
            .manager
            .campaign()
            .consult
            .use_manual_drives_for_test();
        let panel = PanelRoundInput {
            consult_id: ID.into(),
            round: 0,
            panel_json: "[]".into(),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "fixture".into(),
            shortfall_json: None,
            selection_meta_json: None,
        };
        let path = root.to_str().unwrap();
        match tool {
            SeatRecordTool::Claim => open_verdict_round(&state.store, path, panel),
            SeatRecordTool::Finding => open_spec_round(&state.store, path, panel),
        }
        Self {
            handler,
            state,
            root,
            tool,
        }
    }

    pub(super) fn prepare(&self, slot: usize, submit: bool) -> LlmAttemptRecord {
        let manager = &self.state.manager;
        let snapshot = self.state.store.get_consult_snapshot(ID).unwrap().unwrap();
        // Fixed material is independent of send-tool assembly; use the same test
        // material for both kinds to exercise the shared fanout preparation.
        let material = manager
            .campaign_ports()
            .resolve_role_material_for_dispatch_with_submit_tool(
                "athena.panel_member",
                "athena",
                "test-provider",
                "test-model",
                None,
                &[],
                &self.root,
                "seat-record-dispatch",
                100,
                90,
                submit,
            )
            .unwrap();
        let member = PanelMember {
            seat_variant: None,
            context_window: None,
            route_key: "test-provider/test-model".into(),
            prompt_params: json!({}),
            family: None,
            temperature: None,
            max_output_tokens: None,
        };
        manager
            .campaign()
            .prepare_panel_seat_attempt(
                manager.owned_campaign_ports(),
                &snapshot,
                &format!("slot{slot}:{}", member.route_key),
                1,
                &member,
                SeatPrompt {
                    text: "Review this fixture".into(),
                    layout: json!({}),
                },
                prefrontal_campaign::campaign::PanelistMaterial {
                    role: material,
                    tools: Vec::new(),
                    grants: Default::default(),
                },
                1_000,
                Err("no_previous_seat"),
                |layout| Some(json!({"prompt_layout": layout}).to_string()),
                (self.tool == SeatRecordTool::Claim).then_some(submit),
            )
            .unwrap()
    }

    /// Prepare the next seat round as a continuation of `previous`'s session, the way
    /// `plan_seat_session` continues an answered seat whose prompt was appended to.
    pub(super) fn continue_after(
        &self,
        previous: &LlmAttemptRecord,
        slot: usize,
    ) -> LlmAttemptRecord {
        use prefrontal_campaign::consult::seat_prompt::{seat_surface, PreviousSeatSession};
        let manager = &self.state.manager;
        let snapshot = self.state.store.get_consult_snapshot(ID).unwrap().unwrap();
        let material = manager
            .campaign_ports()
            .resolve_role_material_for_dispatch_with_submit_tool(
                "athena.panel_member",
                "athena",
                "test-provider",
                "test-model",
                None,
                &[],
                &self.root,
                "seat-record-dispatch",
                100,
                90,
                true,
            )
            .unwrap();
        let member = PanelMember {
            seat_variant: None,
            context_window: None,
            route_key: "test-provider/test-model".into(),
            prompt_params: json!({}),
            family: None,
            temperature: None,
            max_output_tokens: None,
        };
        let payload = self.payload(previous);
        let surface = seat_surface(&payload).unwrap();
        let text = format!("{}\n\nNext round", surface.prompt);
        let previous = PreviousSeatSession {
            attempt_id: previous.attempt_id.clone(),
            session_id: previous.session_id.clone(),
            send_id: previous.send_id.clone(),
            model: payload["model"].clone(),
            conversation_key: payload["conversation_key"]
                .as_str()
                .unwrap_or_default()
                .into(),
            surface,
            reply_tokens: Some(0),
        };
        manager
            .campaign()
            .prepare_panel_seat_attempt(
                manager.owned_campaign_ports(),
                &snapshot,
                &format!("slot{slot}:{}", member.route_key),
                1,
                &member,
                SeatPrompt {
                    text,
                    layout: json!({"mode": "append_only"}),
                },
                prefrontal_campaign::campaign::PanelistMaterial {
                    role: material,
                    tools: Vec::new(),
                    grants: Default::default(),
                },
                1_000,
                Ok(&previous),
                |layout| Some(json!({"prompt_layout": layout}).to_string()),
                (self.tool == SeatRecordTool::Claim).then_some(true),
            )
            .unwrap()
    }

    pub(super) fn assert_offer(&self, attempt: &LlmAttemptRecord, tool: Option<&str>) {
        let context: Value =
            serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
        let payload = self.payload(attempt);
        assert!(context.get("repositorySession").is_none(), "{context}");
        assert_eq!(context["seat_recording"].as_str(), tool, "{context}");
        assert_eq!(
            payload[SEND_FIELD]["mode"].as_str(),
            tool.map(|_| "submit_tool")
        );
        let names = payload["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|decl| decl["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(names, tool.into_iter().collect::<Vec<_>>());
    }

    pub(super) fn sent(&self, attempt: &LlmAttemptRecord) -> LlmAttemptRecord {
        match self
            .state
            .store
            .transition_llm_attempt(&attempt.attempt_id, AttemptTrigger::SendAcknowledged, now())
            .unwrap()
        {
            FenceOutcome::Applied(row) => row,
            FenceOutcome::Lost => panic!("expected a prepared attempt"),
        }
    }

    pub(super) fn reload(&self, attempt: &LlmAttemptRecord) -> LlmAttemptRecord {
        self.state
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
    }

    pub(super) async fn plan_scope(
        &self,
        attempt: &LlmAttemptRecord,
    ) -> subc_protocol::scope::ScopeStamp {
        let manager = &self.state.manager;
        let store = &self.state.store;
        store
            .register_inbox_test_head("seat-owner", "opencode", "seat-owner-session")
            .unwrap();
        rusqlite::Connection::open(&manager.core_ctx.sqlite_path).unwrap().execute(
            "INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('consult',?1,'seat-owner',?2)",
            rusqlite::params![attempt.consult_id, now()],
        ).unwrap();
        store
            .mark_attempt_for_session_scope(&attempt.attempt_id, true)
            .unwrap()
            .unwrap();
        let row = store
            .register_attempt_session_scope_at(
                &attempt.attempt_id,
                self.root.to_str().unwrap(),
                now(),
            )
            .unwrap()
            .unwrap();
        let broca = prefrontal_core_module::test_runtime::consults::repository_scope_broca(false);
        let attempt = self.reload(attempt);
        manager
            .repository_session_payload(
                &self.root,
                &broca.consumer(),
                &attempt,
                &attempt.send_payload_json,
            )
            .await
            .unwrap();
        let record = prefrontal_base::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
        let mut stamp = prefrontal_core_module::outbound_scope::test_stamp(None);
        stamp.kind = record.kind;
        stamp.owner = subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        };
        stamp.attributes = record.attributes;
        stamp.scope_ref = row.scope_ref;
        stamp.scope_epoch = row.scope_epoch;
        stamp.workdir = Some(self.root.to_string_lossy().into_owned());
        stamp
    }

    pub(super) fn payload_bytes(&self, attempt: &LlmAttemptRecord) -> String {
        self.state
            .store
            .get_llm_attempt_payload(&attempt.attempt_id)
            .unwrap()
            .expect("fixture attempt has a frozen payload")
    }

    pub(super) fn payload(&self, attempt: &LlmAttemptRecord) -> Value {
        serde_json::from_str(&self.payload_bytes(attempt)).unwrap()
    }

    pub(super) fn rows(&self, attempt: &LlmAttemptRecord) -> Vec<SeatRecordItem> {
        self.state
            .store
            .list_seat_record_items(&attempt.attempt_id)
            .unwrap()
    }

    pub(super) fn successor(&self, attempt: &LlmAttemptRecord) -> LlmAttemptRecord {
        let store = &self.state.store;
        assert!(matches!(
            store
                .reject_llm_attempt_reply(
                    &attempt.attempt_id,
                    r#"{"code":"session_error"}"#,
                    None,
                    now()
                )
                .unwrap(),
            FenceOutcome::Applied(_)
        ));
        let manager = &self.state.manager;
        manager
            .campaign()
            .create_consult_successor(
                manager.campaign_ports(),
                &store.get_consult(ID).unwrap().unwrap(),
                &self.reload(attempt),
            )
            .unwrap()
            .expect("failed seat accepts a successor")
    }

    pub(super) async fn start(&self) -> ModuleHarness {
        let handler = self.handler.clone();
        ModuleHarness::start(move |_| handler.clone(), std::iter::empty()).await
    }

    pub(super) fn completed_submit_result(&self, attempt: &LlmAttemptRecord) {
        let run =
            deterministic_run_id_for_send(Some(&self.root), &attempt.session_id, &attempt.send_id);
        let state = LlmRunnerLineageRunState::Completed;
        let report = RunReport {
            enforcement: "enforced".into(),
            validation: "passed".into(),
            mode: Some("submit_tool".into()),
            value: Some(json!({
                "based_on": "P0", "verdict_status": "final", "claims": [], "residual_gaps": [],
                "requests": [], "narrative": "Submitted without inline claims",
            })),
            ..Default::default()
        };
        let campaign = self.state.manager.campaign();
        campaign.consult_run_results_script.lock().unwrap().insert(
            run.clone(),
            LlmRunnerRunResult {
                spend_limit: None,
                run_id: run.clone(),
                state,
                reason: None,
                error: None,
                final_message: None,
                usage: None,
                detail: None,
                context_ceiling: None,
                structured_output: Some(json!(report)),
                finish_member: None,
            },
        );
        *campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                run_id: Some(run.clone()),
                state: Some(state),
                final_step_finish_reason: Some("stop".into()),
                structured_output: Some(report),
                ..Default::default()
            },
            read: LlmRunnerReadSnapshot {
                messages: vec![],
                lineage_state: LlmRunnerLineageState {
                    last_run_id: Some(run),
                    state: Some(state),
                    reason: None,
                    pause_reason: None,
                    error: None,
                    usage: None,
                },
            },
        });
    }

    pub(super) fn verdict_claims(&self, attempt: &LlmAttemptRecord) -> Value {
        let verdicts = self
            .state
            .store
            .list_verdicts_by_round(ID, attempt.round)
            .unwrap();
        assert_eq!(verdicts.len(), 1);
        assert_eq!(verdicts[0].attempt_id, attempt.attempt_id);
        serde_json::from_str::<Value>(&verdicts[0].verdict_json).unwrap()["claims"].clone()
    }
}

fn open_verdict_round(store: &AlfonsoCoreStore, root: &str, panel: PanelRoundInput) {
    let start = now();
    store
        .create_consult_with_project_identity(
            &CreateConsultInput {
                consult_id: ID.into(),
                caller_kind: "primary".into(),
                caller_session: None,
                caller_directory: root.into(),
                panel_context: None,
                prompt_json: "{}".into(),
                resolved_scope_json: "{}".into(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: None,
                available_models_json: "[]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: "test-provider".into(),
                evidence_head_sha: String::new(),
                evidence_ref: None,
                evidence_includes_json: "[]".into(),
                spec_draft_snapshot: None,
            },
            &ProjectIdentitySnapshot::new(root, "project", false, None).unwrap(),
            start,
        )
        .unwrap();
    assert!(matches!(
        store
            .enter_fanout(ConsultPhase::Classify, 0, &panel, start)
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
}

fn open_spec_round(store: &AlfonsoCoreStore, root: &str, panel: PanelRoundInput) {
    use CampaignPhase::{Classify, Gather, SpecRoundsPending};
    let start = now();
    let campaign = SpecCampaignFixture {
        campaign_id: ID.into(),
        caller_kind: "primary".into(),
        caller_session: None,
        caller_directory: root.into(),
        prompt_json: "{}".into(),
        resolved_scope_json: "{}".into(),
        roster_json: "[]".into(),
        selection_mode: "roster".into(),
        effective_config_json: None,
        available_models_json: "[]".into(),
        exclude_route_keys_json: "[]".into(),
        subscription_keys_json: "[]".into(),
        caller_provider_id: "test-provider".into(),
        panel_context: None,
        caller_harness: None,
        caller_identity: None,
    }
    .seed(store, start)
    .unwrap();
    let generation = campaign.lease_generation;
    let epoch = campaign.phase_epoch;
    assert_eq!(
        store
            .transition_campaign(ID, generation, Classify, epoch, Gather, -1, start)
            .unwrap(),
        MutationOutcome::Applied
    );
    assert_eq!(
        store
            .mark_campaign_evidence_closed(ID, generation, 0, start)
            .unwrap(),
        MutationOutcome::Applied
    );
    assert_eq!(
        store
            .transition_campaign(
                ID,
                generation,
                Gather,
                epoch + 1,
                SpecRoundsPending,
                -1,
                start
            )
            .unwrap(),
        MutationOutcome::Applied
    );
    assert_eq!(
        store
            .open_spec_round(&OpenSpecRoundInput {
                campaign_id: ID.into(),
                expected_generation: generation,
                expected_phase_epoch: epoch + 2,
                expected_phase: SpecRoundsPending,
                round: 0,
                panel,
                now: start,
            })
            .unwrap(),
        MutationOutcome::Applied
    );
}
