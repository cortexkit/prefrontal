//! Runtime declarations physically owned by the BROCA/LLM-RUNNER consumer domain.
//!
//! These macros expand only at the composition-root boundary, preserving the
//! declarations' private-name resolution without returning domain state.

#[macro_export]
macro_rules! llm_runner_consumer_runtime_methods {
    () => {
    // Older hosts still use this operation to push the module and project execution settings.
    fn llm_runner_consumer_runtime_set_substrate_config(&self, params: Value) -> Result<Value, ManagerOpError> {
        if params.get("remote_exec_only").and_then(Value::as_bool) == Some(true) {
            let origin = params.get(SUBSTRATE_SCOPE_ORIGIN_PARAM)
                .and_then(Value::as_str).filter(|root| !root.is_empty())
                .ok_or_else(|| ManagerOpError::invalid("remote execution config requires a bound root"))?;
            let config = ModuleConfig::from_value(params.get("module_config"))
                .map_err(ManagerOpError::invalid)?;
            self.store.save_module_config(
                &crate::remote_workspaces::config_key(origin),
                &serde_json::to_string(&config.remote_exec).map_err(|error| ManagerOpError::invalid(error.to_string()))?,
                now_ms(),
            ).map_err(ManagerOpError::store)?;
            return Ok(json!({"ok": true}));
        }
        let project_id = params
            .get(SUBSTRATE_SCOPE_PROJECT_PARAM)
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_string);
        let origin = params
            .get(SUBSTRATE_SCOPE_ORIGIN_PARAM)
            .and_then(Value::as_str)
            .filter(|origin| !origin.is_empty())
            .map(str::to_string);
        let (module_config, supplied_module_config) =
            ModuleConfig::from_value_with_supplied(params.get("module_config"))
                .map_err(ManagerOpError::invalid)?;
        let persisted_module_config = serde_json::to_string(&supplied_module_config)
            .map_err(|error| ManagerOpError::invalid(format!("module config: {error}")))?;

        // The host forwards its merged user/project policy. Key it by the
        // daemon-attested origin, never by the process-global module config.
        if let Some(origin) = origin.as_deref() {
            self.store.save_module_config(
                &crate::remote_workspaces::config_key(origin),
                &serde_json::to_string(&module_config.remote_exec).map_err(|error| ManagerOpError::invalid(error.to_string()))?,
                now_ms(),
            ).map_err(ManagerOpError::store)?;
        }

        *self
            .shared_ctx
            .configuration
            .lock()
            .expect("module config poisoned") = module_config;
        self.store
            .save_module_config("module_config", &persisted_module_config, now_ms())
            .map_err(ManagerOpError::store)?;
        Ok(json!({ "ok": true, "project": project_id }))
    }
    };
}

#[macro_export]
macro_rules! llm_runner_consumer_runtime_items {
    () => {
        pub use $crate::llm_runner_consumer::service_items::abort_llm_oneshot;
        use $crate::llm_runner_consumer::service_items::capacity_from_route_key;
        use $crate::llm_runner_consumer::service_items::json_i64;
        use $crate::llm_runner_consumer::service_items::json_object_without_nulls;
        use $crate::llm_runner_consumer::service_items::json_status_code;
        use $crate::llm_runner_consumer::service_items::json_value_text;
        pub use $crate::llm_runner_consumer::service_items::latest_assistant_reply;
        use $crate::llm_runner_consumer::service_items::latest_assistant_text;
        use $crate::llm_runner_consumer::service_items::llm_finished_send_error;
        use $crate::llm_runner_consumer::service_items::llm_oneshot_cancelled_error;
        pub use $crate::llm_runner_consumer::service_items::llm_oneshot_error_from_consumer;
        use $crate::llm_runner_consumer::service_items::llm_oneshot_error_from_value;
        use $crate::llm_runner_consumer::service_items::llm_oneshot_error_value;
        use $crate::llm_runner_consumer::service_items::llm_oneshot_interrupted_error;
        use $crate::llm_runner_consumer::service_items::llm_oneshot_pause_detail;
        use $crate::llm_runner_consumer::service_items::llm_oneshot_pause_outcome;
        use $crate::llm_runner_consumer::service_items::llm_oneshot_pause_reason_label;
        use $crate::llm_runner_consumer::service_items::llm_oneshot_provider_refused_error;
        use $crate::llm_runner_consumer::service_items::llm_oneshot_scope_owner_mismatch_error;
        pub use $crate::llm_runner_consumer::service_items::llm_oneshot_status_outcome;
        use $crate::llm_runner_consumer::service_items::llm_oneshot_unknown_run_error;
        use $crate::llm_runner_consumer::service_items::llm_send_outcome_unknown;
        use $crate::llm_runner_consumer::service_items::mint_oneshot_session_id;
        use $crate::llm_runner_consumer::service_items::normalize_epoch_ms;
        use $crate::llm_runner_consumer::service_items::oneshot_structured_output_report;
        use $crate::llm_runner_consumer::service_items::rate_limit_error_sources;
        use $crate::llm_runner_consumer::service_items::record_mason_submission;
        use $crate::llm_runner_consumer::service_items::route_identity_for_task;
        pub use $crate::llm_runner_consumer::service_items::route_outcome_for_terminal;
        pub use $crate::llm_runner_consumer::service_items::routing_select_input;
        use $crate::llm_runner_consumer::service_items::runner_tool_call_view;
        use $crate::llm_runner_consumer::service_items::runner_tool_outcomes;
        use $crate::llm_runner_consumer::service_items::runner_tool_result_body;
        use $crate::llm_runner_consumer::service_items::runner_transcript_file_part;
        use $crate::llm_runner_consumer::service_items::runner_transcript_message;
        pub use $crate::llm_runner_consumer::service_items::runner_transcript_page;
        use $crate::llm_runner_consumer::service_items::runner_transcript_part;
        use $crate::llm_runner_consumer::service_items::runner_wire_session;
        pub use $crate::llm_runner_consumer::service_items::selected_model_json;
        use $crate::llm_runner_consumer::service_items::silent_provider_hang_duration_ms;
        use $crate::llm_runner_consumer::service_items::string_array;
        use $crate::llm_runner_consumer::service_items::structured_rate_limit_signal;
        use $crate::llm_runner_consumer::service_items::task_route_completion;
        use $crate::llm_runner_consumer::service_items::transcript_lookup_session;
        use $crate::llm_runner_consumer::service_items::with_provider;
        use $crate::llm_runner_consumer::service_items::zombie_reselect_input;
        use $crate::llm_runner_consumer::service_items::AbandonedSendGuard;
        pub use $crate::llm_runner_consumer::service_items::AssistantReply;
        pub use $crate::llm_runner_consumer::service_items::LlmOneshotError;
        use $crate::llm_runner_consumer::service_items::RunnerToolCallView;
        use $crate::llm_runner_consumer::service_items::RunnerToolOutcome;
        use $crate::llm_runner_consumer::service_items::RunnerTranscriptRoute;
        use $crate::llm_runner_consumer::service_items::TaskRouteIdentity;
        use $crate::llm_runner_consumer::service_items::TranscriptRoute;
        use $crate::llm_runner_consumer::service_items::ONESHOT_STRUCTURED_STATUS_TIMEOUT;
        use $crate::llm_runner_consumer::service_items::RUNNER_TRANSCRIPT_TOOL_ARGUMENT_CAP_BYTES;
        use $crate::llm_runner_consumer::service_items::TRANSCRIPT_ACTIVITY_STATUS_PROBE_TIMEOUT;

        /// Transcript reads may recover boot-empty activity state, but the auxiliary status probe must

        #[cfg(test)]
        mod narrow_routing_tests {
            use super::*;
            use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
            use std::sync::atomic::{AtomicUsize, Ordering};

            #[test]
            fn transcript_routing_uses_projection_and_keeps_wrapped_fallback() {
                static DENIED: AtomicUsize = AtomicUsize::new(0);
                let (_scratch, rt, _) = crate::consent_test_support::runtime();
                for (id, session, substrate, directory) in [
                    ("bg_narrow_route", "route-session", "broca", "/route"),
                    (
                        "bg_narrow_wrapped",
                        "alfonso:wrapped-session",
                        "broca",
                        "/wrapped",
                    ),
                    (
                        "bg_narrow_unsupported",
                        "unsupported-session",
                        "unsupported",
                        "/unsupported",
                    ),
                ] {
                    rt.store
                        .record_task(
                            &RecordTaskInput {
                                background_task_id: id.into(),
                                substrate: Some(substrate.into()),
                                parent_directory: Some(directory.into()),
                                status_snapshot: "running".into(),
                                task_state: Some("running".into()),
                                ..Default::default()
                            },
                            1,
                        )
                        .unwrap();
                    rt.store.set_task_session(id, session, 1, 2).unwrap();
                }
                rt.store
                    .deny_sql_table_read("manager_task_run_heartbeat", &DENIED);
                assert_eq!(
                    rt.work
                        .resolve_transcript_route("alfonso:route-session")
                        .unwrap(),
                    Some(TranscriptRoute::Broca(RunnerTranscriptRoute {
                        project_root: PathBuf::from("/route"),
                        session: "alfonso:route-session".into(),
                    }))
                );
                assert_eq!(
                    rt.work
                        .resolve_transcript_route("alfonso:wrapped-session")
                        .unwrap(),
                    Some(TranscriptRoute::Broca(RunnerTranscriptRoute {
                        project_root: PathBuf::from("/wrapped"),
                        session: "alfonso:wrapped-session".into(),
                    }))
                );
                assert_eq!(
                    rt.work
                        .resolve_transcript_route("unsupported-session")
                        .unwrap(),
                    Some(TranscriptRoute::IdentityUnsupported)
                );
                assert_eq!(DENIED.load(Ordering::SeqCst), 0);
                rt.store.clear_sql_fault();
            }
        }
    };
}

pub use crate::llm_runner_consumer_runtime_items;
pub use crate::llm_runner_consumer_runtime_methods;
