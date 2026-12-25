//! Fixtures under the names of the modules they were written in.
//!
//! The tests that need the whole runtime are the package `prefrontal-runtime-tests`. Their
//! fixtures live in `test_runtime`; that package and this library's own tests reach some of
//! them through these older paths. New code names `test_runtime` directly.
//!
//! The files in this folder test private modules of the program `ck-prefrontal`, which
//! includes them itself.

pub use crate::test_runtime::git::git_before_path_override;

pub mod consult_worktree {
    pub mod consult {
        pub use crate::test_runtime::consults::{
            artifact_child, assert_vault_wait_follows_non_delivery_ladder, create_runtime_consult,
            merge_round_with_slug_identical_subjects_fixture, pause_consult_routing_clock,
            repository_scope_broca, repository_scope_fixture, seed_canceling_attempt_for_sweep,
            verdict_classification_reply,
        };
        pub use crate::test_runtime::evidence::{evidence_test_params, prepare_evidence_test_repo};
        pub use crate::test_runtime::panels::{
            install_paused_panel_run, panel_test_fact, MID_ROSTER,
        };
        pub use crate::test_runtime::route_cooldowns::{
            test_pin_runner, FakeRouteCooldownRecorder,
        };
    }

    pub mod worktree_runtime {
        pub use crate::test_runtime::git::{
            leftover_commit, leftover_fixture, leftover_git, preservation_git, LeftoverFixture,
        };
        pub use crate::test_runtime::worktrees::{
            assert_scratch_reclaim_root, record_guide_launch, wait_for_worktree_removal,
        };
    }
}

pub mod head_switch {
    pub use crate::test_runtime::head_switch::{
        seat_and_switch_head, NEW_SESSION, OLD_SESSION, OTHER_HEAD_SESSION,
    };
}

pub mod lifecycle {
    pub mod task_lifecycle {
        pub use crate::task_lifecycle::work_test_support::BrocaWorkerTest;
        pub use crate::test_runtime::head_notices::{
            acknowledge_inbox_notice, completion_notice, flush_inbox, group_b_count,
            group_b_notice, group_b_text, land_group_b_notice, next_inbox_notice,
            operational_notice, parent_notices, register_parent_head, register_parent_heads,
        };
        pub use crate::test_runtime::runner_heads::{
            enqueue_operation_runtime, set_pi_head_idle, subscribe_runner_head,
        };
        pub use crate::test_runtime::session_errors::{
            mark_session_error_resume_delivered, rearm_pending_error, seed_running_routed_session,
            ACCESS_DENIED_SESSION_ERROR, CAPACITY_SESSION_ERROR, GENERIC_SESSION_ERROR,
            WEBSOCKET_1006_SESSION_ERROR,
        };
        pub use crate::test_runtime::task_retries::{
            launch_standalone_retry, provider_retry_fixture, quota_move_broca_route,
            retry_fixture_git, seed_quota_move_evidence, seed_standalone_retry,
        };
        pub use crate::test_runtime::tasks::{
            broca_mason_first_send_fixture, mason_plan_spec, mason_send_ok,
            poison_manager_task_row_version, record_answered_parent_ask, record_bound_manager_task,
            record_cancel_test_task, record_pending_user_clarification_ask,
            restore_manager_task_row_version, script_broca_masons, seed_admitted_mason_plan,
            seed_finalize_rejection_campaign, seed_running_broca_task, task_with_parent,
            unconditional_sweep_declaration, unconditional_sweep_message, visibility_work_item,
            wait_project_cap_running,
        };
    }
}

pub mod others {
    pub mod inbox_runner_head_queue {
        pub use crate::test_runtime::runner_heads::{
            builtin_head_plan, CapturedSend, CapturedSender,
        };
    }

    pub mod push_auth {
        pub use crate::test_runtime::push::{
            configure_lab_sender, lab_phone, open_v2, test_store, Capture, ClientVaultTarget,
            LabVault, Roster, MAC_SENDER_KEY_ID, PHONE_SK,
        };
        pub use prefrontal_base::test_support::push_auth::{bytes, MAC_SENDER_PK};
    }
}

pub mod runner {
    pub mod llm_runner_consumer {
        pub use crate::test_runtime::broca::consumer::{
            plan_consumer_for_test, BROCA_REQUEST_INVALID_GOLDEN,
        };
        pub use prefrontal_base::test_support::runner::transcript_claim_consumer_for_test;
    }

    pub mod llm_runner_consumer_broca_contract_0085 {
        pub use crate::test_runtime::broca::contract_0085::{
            describe, head, read, refusal, send, worker_plan_refusal,
        };
    }

    pub mod llm_runner_consumer_broca_contract_0821 {
        pub use crate::test_runtime::broca::contract_0821::notice_frames;
    }

    pub mod llm_runner_consumer_broca_describe_step_events {
        pub use crate::test_runtime::broca::describe_step_events::pair;
    }

    pub mod llm_runner_consumer_broca_notice_keep {
        pub use crate::test_runtime::broca::notice_keep::captured_read_consumer;
    }

    pub mod llm_runner_consumer_broca_persistent_reasoning {
        pub use crate::test_runtime::broca::persistent_reasoning::{
            root, API_DEADLINE, CHATGPT, SESSION,
        };
    }

    pub mod llm_runner_consumer_ephemeral_route {
        pub use crate::test_runtime::broca::scripted::{EventBroca, ScriptedBrocaRuntime};
        pub use prefrontal_base::test_support::runner::{
            refuse_scoped_inline_tools, BrocaHandler, ScriptedBroca,
        };
    }

    pub mod llm_runner_consumer_host_parts_0846 {
        pub use prefrontal_base::test_support::host_parts::{
            case, marker, page, quote, reasoning_page, snapshot, CODES,
        };
    }

    pub mod llm_runner_consumer_stream {
        pub use crate::test_runtime::broca::daemon::{
            FakeSubcDaemon, SyncedScopeOwner, FRESH_SESSION_INHERIT_REFUSAL,
        };
    }

    pub mod llm_runner_reader_checks_0_10_40 {
        pub use crate::test_runtime::broca::reader_checks_0_10_40::{
            conditional_release_refusals, send_cases, thalamus_turn_receipts,
        };
    }

    pub mod thalamus_send_awaits_drain {
        pub use crate::test_runtime::thalamus_drain::{
            envelope, expected_wait, DrainTransport, DEADLINE, HARNESS, MODULE, SEND, SINCE,
            STATUS, SUBMISSION,
        };
    }
}

pub mod spec_campaign {
    pub mod campaign_scaffolding {
        pub use crate::test_runtime::broca::scripted::install_cancel_probe_script;
        pub use crate::test_runtime::specs::{
            spec_consult_params, three_phase_invalid_spec_draft, valid_spec_draft,
        };
        pub mod runtime_behavior_tests {
            pub use crate::test_runtime::panels::executable_panel_envelope;
            pub use crate::test_runtime::specs::{
                continuation_valid_reply, create_test_campaign, seed_continuation_merge,
                successful_mason_route,
            };
        }
    }

    pub mod gather_evidence {
        pub use crate::test_runtime::evidence::{assistant_message, snippet_draft};
        pub use crate::test_runtime::git::{ensure_git_repo, init_git_repo};
    }
}

pub mod worker_outage_tests {
    pub use crate::test_runtime::broca::draining_runner::DrainingRunner;
}
