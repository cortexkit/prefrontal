//! Tests that follow one behaviour through several modules.

mod catalog_display;
mod catalog_install_marker;
mod delivery_show;
mod github_skills;
#[cfg(windows)]
mod process_probe_tests;
mod project_launch;
mod quiet_hours;
mod reader_lane;
mod remote_machines;
mod residence_fleet;
mod rich_ui_sync;
mod role_history_scope;
mod room_post_readiness;
mod skill_packages;
mod worktree_declaration;

// Tests of one module that also use the work service. Each stands under the path
// its module has in the crate.
mod broca_plan_notes_samples;
mod codemode_head {
    mod tests;
}
mod entorhinal_session_sync {
    mod tests;
}
mod entorhinal_sessions {
    mod broca_session_retention_tests;
}
mod fetch_plan {
    mod production {
        mod tests;
    }
}
mod flow_reconcile {
    mod tests;
}
mod forwarding_provider {
    mod reader_tools {
        mod tests;
    }
}
mod host_text_tests;
mod inbox {
    mod render {
        mod tests;
    }
    mod wake {
        mod builder {
            mod subject_tests;
        }
    }
}
mod llm_runner_consumer {
    mod broca_contract_0811_tests;
    mod broca_generation_tests;
    mod broca_head_provider_code_tests;
    mod broca_media_tests;
    mod broca_plan_note_writer_tests;
    mod broca_provider_fallback_tests;
    mod broca_reply_tags_tests;
    mod broca_rich_ui_stamp_tests;
    mod broca_role_describe_0_3_261 {
        mod broca_one_harness_1203;
    }
    mod broca_tool_outage_tests;
    mod call_times_v1_tests;
    mod first_send_probe {
        mod queued_refusal_tests;
    }
    mod full_message {
        mod tests;
    }
    mod reader_checks {
        mod broca_reply_method_tests;
        mod thalamus_display_cut_v1_tests;
        mod thalamus_display_cut_v2_tests;
        mod thalamus_server_marker_tests;
        mod tool_result_cut_v1_tests;
    }
    mod short_variant_tests {
        mod thalamus_tool_result_errors;
    }
    mod transcript_page_tests;
}
mod llm_runner_consumer_host_parity_wave1_tests;
mod notify {
    mod file_attachment_tests;
}
mod runner_head_refresh {
    mod tests;
}
mod runner_session_release {
    mod tests {
        mod thalamus_session_retention_tests;
    }
}
mod scope_owner {
    mod awaited_work_carriers {
        mod tests;
    }
    mod tests {
        mod daemon_registration {
            mod workdir;
        }
    }
}
mod structured_output {
    mod tests;
}
