use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::runner_head::RunnerHeadBinding;

use super::*;
use crate::persona_selection_test_support::{activate_revision, catalog_fixture, package_pin};

const OTHER: &str = "@example/persona-notes";
const REFRESH_FAILED: &str =
    "The persona is saved, but the chat didn't get it yet. Choose the persona again to retry.";

pub(crate) fn sent() -> RefreshOutcome {
    RefreshOutcome {
        status: Value::Null,
        owner_notice: None,
        action: RefreshAction::Sent,
    }
}

pub(crate) async fn adopted_head(agent: &str, session: &str) -> Arc<ManagerRuntime> {
    let manager = crate::test_runtime::runtime::runtime();
    let root = manager.data_dir().unwrap().to_path_buf();
    let pin = |name: &str, title: &str| {
        package_pin(
            &root,
            json!({
                "schema":"ck-package/v1", "name":name, "version":"1.0.0", "kind":"persona",
                "title":title, "summary":"Persona fixture.", "license":"MIT",
                "source":"https://example.test/personas", "requires":{"capabilities":[],"packages":{}},
                "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":[]},
            }),
            None,
            "Persona fixture.\n",
            true,
        )
    };
    let default = pin(DEFAULT_HEAD_PERSONA, "SWE head");
    let other = pin(OTHER, "Notes");
    let catalog = catalog_fixture(&manager, &root);
    catalog.publish(1, &[default, other]).await;
    let installed = catalog.consumer.installed_packages();
    let initial = installed.persona(DEFAULT_HEAD_PERSONA).unwrap().revision();

    let store = &manager.store;
    store
        .seed_board_boot_agent_for_tests(agent, session, AgentRole::Head)
        .unwrap();
    activate_revision(store, agent, initial);
    let now = crate::clock::now_ms();
    let binding = RunnerHeadBinding {
        agent_id: agent.into(),
        runner_module: "runner".into(),
        harness: "opencode".into(),
        native_session: session.into(),
        project_root: root.to_string_lossy().into_owned(),
        model: json!({"provider":"example","model":"small"}),
        plan: json!({"items":[]}),
        plan_identity: "initial".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store
        .record_typed_runner_head_plan_mode(&binding, false, now)
        .unwrap();
    assert!(store
        .mark_runner_head_adopted(agent, &binding.plan_identity, now)
        .unwrap());
    manager
}

#[tokio::test]
async fn apply_now_retries_a_changed_refresh_and_marks_refusals_after_storing() {
    let agent = "agent_persona_retry";
    let manager = adopted_head(agent, "ses_persona_retry").await;

    let calls = Cell::new(0);
    let reply = manager
        .agent_set_persona_using(
            json!({"agent_id":agent,"persona":OTHER,"apply":"now"}),
            Some("operator:test"),
            |id, policy| {
                let call = calls.get() + 1;
                calls.set(call);
                assert_eq!(id, agent);
                assert_eq!(policy, Some(Policy::Immediately));
                async move {
                    if call < 3 {
                        Err(ErrorBody::new("runner_head_refresh_changed", "changed"))
                    } else {
                        Ok(sent())
                    }
                }
            },
        )
        .await
        .unwrap();
    assert_eq!(reply["plan_sent"], json!(true));
    assert_eq!(calls.get(), 3);

    calls.set(0);
    let refused = manager
        .agent_set_persona_using(
            json!({"agent_id":agent,"persona":DEFAULT_HEAD_PERSONA,"apply":"now"}),
            Some("operator:test"),
            |_id, _policy| {
                calls.set(calls.get() + 1);
                async move { Err(ErrorBody::new("runner_head_refresh_changed", "changed")) }
            },
        )
        .await
        .unwrap_err();
    assert_eq!(calls.get(), 3);
    assert_eq!(refused.code, "runner_head_refresh_changed");
    assert_eq!(refused.message, REFRESH_FAILED);
    assert_eq!(refused.detail, Some(json!({"stored": true})));
    assert_eq!(
        manager
            .store
            .agent_configuration(agent)
            .unwrap()
            .unwrap()
            .persona_id,
        DEFAULT_HEAD_PERSONA
    );

    calls.set(0);
    let refused = manager
        .agent_set_persona_using(
            json!({"agent_id":agent,"persona":OTHER,"apply":"now"}),
            Some("operator:test"),
            |_id, _policy| {
                calls.set(calls.get() + 1);
                async move { Err(ErrorBody::new("runner_head_scope_mismatch", "moved")) }
            },
        )
        .await
        .unwrap_err();
    assert_eq!(calls.get(), 1);
    assert_eq!(refused.code, "runner_head_scope_mismatch");
    assert_eq!(refused.message, REFRESH_FAILED);
    assert_eq!(refused.detail, Some(json!({"stored": true})));

    let refused = manager
        .agent_set_persona_using(
            json!({"agent_id":agent,"persona":DEFAULT_HEAD_PERSONA,"apply":"now"}),
            Some("operator:test"),
            |_id, _policy| async move {
                Ok(RefreshOutcome {
                    status: Value::Null,
                    owner_notice: None,
                    action: RefreshAction::FixedMemberPending,
                })
            },
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "runner_head_plan_unavailable");
    assert_eq!(
        refused.message,
        "The persona is saved, but the chat hasn't taken it yet. Choose the persona again to retry."
    );
    assert_eq!(refused.detail, Some(json!({"stored": true})));

    static DENIED_BINDING: AtomicUsize = AtomicUsize::new(0);
    calls.set(0);
    manager
        .store
        .deny_sql_table_read("runner_head_binding", &DENIED_BINDING);
    let refused = manager
        .agent_set_persona_using(
            json!({"agent_id":agent,"persona":OTHER,"apply":"now"}),
            Some("operator:test"),
            |_id, _policy| {
                calls.set(calls.get() + 1);
                async move { Ok(sent()) }
            },
        )
        .await
        .unwrap_err();
    manager.store.clear_sql_fault();
    assert_eq!(calls.get(), 0);
    assert!(DENIED_BINDING.load(Ordering::SeqCst) > 0);
    assert_eq!(refused.code, "store_error");
    assert_eq!(
        refused.message,
        "The persona is saved, but the chat couldn't be checked, so it didn't get the new persona yet. Choose the persona again to retry."
    );
    assert_eq!(refused.detail, Some(json!({"stored": true})));
    assert_eq!(
        manager
            .store
            .agent_configuration(agent)
            .unwrap()
            .unwrap()
            .persona_id,
        OTHER
    );

    static DENIED_PENDING: AtomicUsize = AtomicUsize::new(0);
    calls.set(0);
    manager
        .store
        .deny_sql_table_read("catalog_plan_pending", &DENIED_PENDING);
    let refused = manager
        .agent_set_persona_using(
            json!({"agent_id":agent,"persona":OTHER,"apply":"now"}),
            Some("operator:test"),
            |_id, _policy| {
                calls.set(calls.get() + 1);
                async move { Ok(sent()) }
            },
        )
        .await
        .unwrap_err();
    manager.store.clear_sql_fault();
    assert_eq!(calls.get(), 0);
    assert!(DENIED_PENDING.load(Ordering::SeqCst) > 0);
    assert_eq!(refused.code, "store_error");
    assert_eq!(
        refused.message,
        "The configuration couldn't be read or saved. Try again."
    );
    assert_eq!(refused.detail, Some(json!({"stored": true})));
}

#[tokio::test]
async fn refusals_before_storing_carry_no_stored_member() {
    let agent = "agent_persona_unstored";
    let manager = adopted_head(agent, "ses_persona_unstored").await;
    let refresh_calls = Cell::new(0);

    for (operator, params, expected_code) in [
        (
            None,
            json!({"agent_id":agent,"persona":OTHER}),
            "operator_required",
        ),
        (
            Some("operator:test"),
            json!({"agent_id":agent,"persona":OTHER,"apply":"later"}),
            "invalid_request",
        ),
        (
            Some("operator:test"),
            json!({"agent_id":agent,"persona":"@example/not-installed"}),
            "unknown_persona",
        ),
    ] {
        let refused = manager
            .agent_set_persona_using(params, operator, |_id, _policy| {
                refresh_calls.set(refresh_calls.get() + 1);
                async move { Ok(sent()) }
            })
            .await
            .unwrap_err();
        assert_eq!(refused.code, expected_code, "{refused:?}");
        assert!(refused.detail.is_none(), "{refused:?}");
        assert!(manager.store.agent_configuration(agent).unwrap().is_none());
    }

    // An assistant fails inside `record_agent_persona`, before anything is stored.
    let worker = "agent_persona_worker";
    manager
        .store
        .seed_board_boot_agent_for_tests(worker, "ses_persona_worker", AgentRole::Assistant)
        .unwrap();
    let refused = manager
        .agent_set_persona_using(
            json!({"agent_id":worker,"persona":OTHER}),
            Some("operator:test"),
            |_id, _policy| async move { Ok(sent()) },
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "agent_not_head");
    assert!(refused.detail.is_none(), "{refused:?}");

    assert_eq!(refresh_calls.get(), 0);
}
