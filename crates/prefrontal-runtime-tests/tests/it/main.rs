mod agent_labels;
mod agent_registry_wire;
mod board_wire_v3;
#[path = "../../../prefrontal-ground/src/broca_send_fixtures_tests.rs"]
mod broca_session_change_fixtures;
mod bus_outbox_foundation;
#[path = "campaign_export_persona/main.rs"]
mod campaign_export_persona;
mod changed_text;
mod delivery_compat;
mod disclaimed_responsibility;
mod fleet_contract_vectors;
mod fleet_status;
mod harness_controls;
mod harness_projection;
mod head_tool_contracts;
mod inbox_broca;
mod inbox_dnd;
mod inbox_follow_up;
mod inbox_gate;
mod inbox_group_a;
mod inbox_group_b;
mod inbox_group_c;
mod inbox_group_d;
mod inbox_group_e;
mod inbox_group_f;
mod inbox_head;
mod inbox_notice;
mod inbox_phone;
mod inbox_release;
mod inbox_scheduler;
mod inbox_store_claim;
mod inbox_store_items;
mod inbox_stranded;
mod inbox_terminal_worker;
mod inbox_tools;
mod mason_material;
mod module_notices;
mod payload_archive;
mod persona_catalog_contract;
#[path = "persona_catalog_grammar/main.rs"]
mod persona_catalog_grammar;
mod persona_compatibility_contract;
mod persona_composition_retention;
mod persona_contract;
mod persona_material_contract;
mod persona_wire_contract;
mod phone_watch;
mod pi_persona_qwen_vector;
mod prefix_gate;
mod render_ask;
mod render_athena;
mod render_board;
mod render_examples;
mod render_peer;
mod render_persona_wake;
mod render_rooms;
mod render_work_list_show;
mod render_work_output;
mod review_persona_plane_three;
mod review_persona_plane_two;
#[path = "role_check/main.rs"]
mod role_check;
#[path = "role_contract/main.rs"]
mod role_contract;
#[path = "role_foundation/main.rs"]
mod role_foundation;
#[path = "role_inventory/main.rs"]
mod role_inventory;
#[path = "role_last_good/main.rs"]
mod role_last_good;
#[path = "role_migration_calls/main.rs"]
mod role_migration_calls;
#[path = "role_migration_host_prompts/main.rs"]
mod role_migration_host_prompts;
#[path = "role_migration_spec/main.rs"]
mod role_migration_spec;
#[path = "role_pinning/main.rs"]
mod role_pinning;
mod routing_wire_shapes;
mod runner_head_provider_contract;
mod sidekick_lanes;
mod state_after_ask;
mod vault_client_contract;
mod workspace_document;

/// Scripted runner transport shared by the inbox integration tests. Sends stay
/// pending until a test records a receipt, so queue acceptance is not mistaken
/// for presentation to the head.
mod runner_head_fixture {
    use prefrontal_core_module::inbox::runner_head::RunnerHeadSender;
    use prefrontal_core_store::{runner_head::RunnerHeadBinding, AlfonsoCoreStore};
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};
    use subc_protocol::ErrorBody;

    pub fn adopt(store: &AlfonsoCoreStore, head: &str, session: &str, root: &str) {
        store.register_inbox_test_head(head, "pi", session).unwrap();
        store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: head.into(),
                    runner_module: "thalamus-harness".into(),
                    harness: "pi".into(),
                    native_session: session.into(),
                    project_root: root.into(),
                    model: json!({"provider":"test","model":"test"}),
                    plan: json!({"items":[]}),
                    plan_identity: format!("plan-{head}"),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                1,
            )
            .unwrap();
        assert!(store
            .mark_runner_head_adopted(head, &format!("plan-{head}"), 1)
            .unwrap());
        store
            .record_runner_head_observation(
                &store.runner_head_binding(head).unwrap().unwrap(),
                &prefrontal_core_store::runner_head::RunnerHeadObservation {
                    busy: Some(true),
                    ..Default::default()
                },
            )
            .unwrap();
    }

    #[derive(Default)]
    pub struct Runner {
        pub sends: Mutex<Vec<(String, Value)>>,
    }

    #[async_trait::async_trait]
    impl RunnerHeadSender for Runner {
        async fn send(&self, agent: &str, request: Value) -> Result<Value, ErrorBody> {
            self.sends.lock().unwrap().push((agent.into(), request));
            Ok(json!({"state":"pending","submission_id":"scripted"}))
        }
        async fn queued_status(&self, _: &str, _: &str) -> Result<Option<Value>, ErrorBody> {
            Ok(Some(json!({"state":"pending","submission_id":"scripted"})))
        }
    }

    pub async fn flush(store: &Arc<AlfonsoCoreStore>, ids: &[String]) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while ids.iter().any(|id| {
                store
                    .inbox_attempt(id)
                    .unwrap()
                    .unwrap()
                    .send_returned_at_ms
                    .is_none()
            }) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the scripted runner received every send");
    }
}

mod state_after_peer;
mod state_after_rooms;
mod state_after_work_wait;
