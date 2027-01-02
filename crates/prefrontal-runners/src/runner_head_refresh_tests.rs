use super::*;
use crate as core_module;
use std::collections::VecDeque;
use std::sync::Mutex;

use async_trait::async_trait;

const SIX_HOURS_MS: i64 = 6 * 60 * 60 * 1000;

#[cfg(test)]
#[path = "runner_head_next_view_tests.rs"]
mod next_view;

#[cfg(test)]
#[path = "runner_head_provider_refresh_tests.rs"]
mod provider_flaps;

#[cfg(test)]
#[path = "runner_head_plexus_call_key_tests.rs"]
mod plexus_call_key;

#[cfg(test)]
#[path = "runner_head_plan_notes_sample_tests.rs"]
mod plan_notes_samples;

#[cfg(test)]
#[path = "runner_head_plan_notes_restore_tests.rs"]
mod plan_notes_restore;

#[cfg(test)]
#[path = "runner_head_thalamus_plan_note_undo_tests.rs"]
mod thalamus_plan_note_undo;

#[cfg(test)]
#[path = "runner_head_thalamus_on_next_view_tests.rs"]
mod thalamus_on_next_view;

#[cfg(test)]
#[path = "runner_head_broca_on_next_view_tests.rs"]
mod broca_on_next_view;

#[cfg(test)]
#[path = "runner_head_broca_head_fallback_tests.rs"]
mod broca_head_fallback;

#[cfg(test)]
#[path = "runner_head_broca_turn_end_word_tests.rs"]
mod broca_turn_end_word;

#[cfg(test)]
#[path = "runner_head_thalamus_turn_end_word_tests.rs"]
mod thalamus_turn_end_word;

#[path = "runner_head_refresh_journal_tests.rs"]
pub mod journal;

#[path = "runner_head_refresh_model_moment_tests.rs"]
mod model_moment_tests;

#[cfg(test)]
#[path = "runner_head_schema_refresh_tests.rs"]
mod schema_refresh;

// Lives here rather than in the shared provider file because it reads crate-private
// app-server state, and that file is also compiled by the `it` integration binary.
#[cfg(test)]
mod app_server_restart {
    use super::provider_flaps::{Probe, Providers};
    use super::*;
    use crate::fetch_plan::plan::{
        build_plan, head_persona_item, FetchPlan, PlanModel, RunnerCapabilities, SessionKind,
    };
    use crate::fetch_plan::preflight::{ManifestCache, Preflighter};
    use crate::fetch_plan::production::compose_session_with_worker_params;
    use std::path::Path;
    use std::sync::Arc;

    async fn composed_app_server(
        modules: &[Value],
        state: core_module::fetch_plan::app_server::State,
    ) -> FetchPlan {
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            Providers(Probe::Ready),
            "machine",
        )
        .with_app_server_state(state);
        let spec = compose_session_with_worker_params(
            "runner",
            &preflighter,
            modules,
            Path::new("/project"),
            SessionKind::Head,
            head_persona_item(&PlanModel {
                provider: "test".into(),
                id: "model".into(),
                variant: None,
            }),
            RunnerCapabilities {
                declares_delivery_order: true,
                declares_app_readers: true,
                declares_sender_succession: true,
                ..Default::default()
            },
            false,
            None,
            true,
            None,
        )
        .await
        .unwrap();
        build_plan(&spec).unwrap()
    }

    #[tokio::test]
    async fn first_composition_after_restart_keeps_registered_occipital() {
        let scratch = prefrontal_core_store::ScratchDir::new("runner-head-app-server-restart");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "head-refresh",
            scratch.path().join("core.sqlite").to_string_lossy(),
        );
        let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
        store
            .register_inbox_test_head("head", "opencode", "session")
            .unwrap();
        let modules = vec![
            json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}}),
            json!({"module_id":"occipital", "capabilities":{"provides":["app-server/v1"]}}),
        ];
        let first = composed_app_server(&modules, Default::default()).await;
        let binding = RunnerHeadBinding {
            agent_id: "head".into(),
            runner_module: "runner".into(),
            harness: "opencode".into(),
            native_session: "session".into(),
            project_root: "/project".into(),
            model: json!({}),
            plan: first.value.clone(),
            plan_identity: first.identity.clone(),
            host_started_at_ms: Some(1),
            adopted_at_ms: Some(1),
        };
        assert!(first.value["senders"]
            .as_array()
            .unwrap()
            .iter()
            .any(|sender| sender["module"] == "occipital"));
        store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        store
            .mark_runner_head_adopted("head", &first.identity, 1)
            .unwrap();
        store
            .record_typed_runner_head_app_server(&binding, &first.app_server_state, 1)
            .unwrap();
        drop(store);

        let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        let state = typed_state(&store, "head");
        let state: core_module::fetch_plan::app_server::State =
            serde_json::from_value(state["app_server"].clone()).unwrap();
        // A registered module can precede its capability metadata in the boot catalog.
        let mut boot_modules = modules.clone();
        boot_modules[1] = json!({"module_id":"occipital", "capabilities":null});
        let kept = composed_app_server(&boot_modules, state.for_plan(&binding.plan)).await;
        assert_eq!(kept.value, first.value);
        let runner = runner(vec![]);
        let outcome = refresh_composed(&store, &binding, &runner, &kept, None, false, 2)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Unchanged);
        assert!(runner.calls.lock().unwrap().is_empty());

        let recovered = composed_app_server(&modules, kept.app_server_state.clone()).await;
        assert_eq!(recovered.value, first.value);

        let mut expired = json!(kept.app_server_state);
        expired["absent_since_ms"] = json!(core_module::clock::now_ms() - 120_000);
        let expired =
            composed_app_server(&boot_modules, serde_json::from_value(expired).unwrap()).await;
        assert!(!expired.value["readers"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|reader| reader == "occipital"));
    }

    #[tokio::test]
    async fn session_notices_use_final_provider_identity_and_merge_context_templates() {
        let mut modules = vec![json!({"module_id":"replacement-repository",
            "capabilities":{"provides":["tool-provider/v1", "session-notices/v1"]}})];
        let repository = composed_app_server(&modules, Default::default()).await;
        assert_eq!(
            repository.value["senders"],
            json!([{"module":"replacement-repository", "idle_start":true}])
        );
        modules[0]["capabilities"]["provides"] = json!(["tool-provider/v1"]);
        let plain = composed_app_server(&modules, Default::default()).await;
        assert!(plain.value.get("senders").is_none());
        assert_eq!(repository.composition_digest, plain.composition_digest);

        modules.push(
            json!({"module_id":"magic-context", "capabilities":{"provides":[
            "tool-provider/v1", "compaction-provider/v2"]}}),
        );
        let plain = composed_app_server(&modules, Default::default()).await;
        modules[1]["capabilities"]["provides"]
            .as_array_mut()
            .unwrap()
            .push(json!("session-notices/v1"));
        let notices = composed_app_server(&modules, Default::default()).await;
        let mut expected = plain.value["senders"].clone();
        assert_eq!(expected.as_array().unwrap().len(), 1);
        assert_eq!(expected[0]["module"], "magic-context");
        assert!(expected[0]["templates"]
            .as_array()
            .is_some_and(|templates| !templates.is_empty()));
        expected[0]["idle_start"] = json!(true);
        assert_eq!(notices.value["senders"], expected);
        assert_eq!(notices.composition_digest, plain.composition_digest);
    }

    #[tokio::test]
    async fn session_notices_survive_missing_provider_metadata_and_retained_head_tools() {
        let modules = vec![
            json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}}),
            json!({"module_id":"magic-context", "capabilities":{"provides":[
                "tool-provider/v1", "compaction-provider/v2", "session-notices/v1"]}}),
        ];
        let first = composed_app_server(&modules, Default::default()).await;
        let (store, mut binding) = setup();
        binding.plan = first.value.clone();
        binding.plan_identity = first.identity.clone();
        store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        store
            .mark_runner_head_adopted("head", &first.identity, 1)
            .unwrap();
        let restored = serde_json::from_value(json!(first.app_server_state)).unwrap();
        let missing = composed_app_server(&modules[..1], restored).await;
        assert!(!missing.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["provider"] == "magic-context"));
        let runner = runner(vec![]);
        let outcome = refresh_composed(&store, &binding, &runner, &missing, None, false, 2)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Unchanged);
        assert!(runner.calls.lock().unwrap().is_empty());
        let final_plan = &store.runner_head_binding("head").unwrap().unwrap().plan;
        assert_eq!(final_plan, &binding.plan);
        assert!(final_plan["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["provider"] == "magic-context"));
        assert!(final_plan["senders"]
            .as_array()
            .unwrap()
            .iter()
            .any(|sender| sender["module"] == "magic-context" && sender["idle_start"] == true));
        let persisted = typed_state(&store, "head");
        assert!(persisted["app_server"]["session_notices"]["providers"]["magic-context"].is_i64());
    }
}

use crate::broca_session_change_fixtures as session_change_samples;

#[tokio::test]
async fn broca_plan_notes_head_refresh_and_relaunch_recovery_accept_baselines() {
    use crate::broca_plan_notes_samples as samples;

    for (name, bytes) in samples::BASELINES {
        let reply = samples::result(bytes);
        for recover in [false, true] {
            let (store, binding) = setup();
            let runner = runner(vec![
                Err(ErrorBody::new("runner_head_outcome_unknown", "lost reply")),
                Ok(reply.clone()),
            ]);
            let new = plan("old", &["a"]);
            refresh(&store, &binding, &runner, &new, None, false, 2)
                .await
                .unwrap_err();
            if recover {
                recover_failed_relaunch(&store, &binding, &runner, 3)
                    .await
                    .unwrap();
            } else {
                let outcome = refresh(&store, &binding, &runner, &new, None, false, 3)
                    .await
                    .unwrap();
                assert_eq!(outcome.action, RefreshAction::Unchanged, "{name}");
            }
            let state = typed_state(&store, "head");
            assert_eq!(state["outcome"], "accepted", "{name}");
            assert_eq!(state["baseline"], reply["baseline"], "{name}");
            assert!(state["pending_failure"].is_null(), "{name}");
            assert!(state["required_generation"].is_null(), "{name}");
            assert_eq!(*runner.accepted_plans.lock().unwrap(), 1, "{name}");
            let calls = runner.calls.lock().unwrap();
            assert_eq!(
                calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
                ["session.refresh", "session.baseline"],
                "{name} recover={recover}"
            );
        }
    }
}

#[tokio::test]
async fn broca_plan_notes_preserves_unknown_pending_policy() {
    use crate::broca_plan_notes_samples as samples;

    let (store, binding) = setup();
    let mut reply = samples::result(samples::PENDING);
    reply["baseline"]["pending"]["policy"] = json!("future_pending_policy");
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild), Ok(reply)]);
    let new = plan("old", &["a"]);
    let initial = refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .unwrap();
    assert_eq!(initial.status["unapplied_since_ms"], 2);
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let observed = reconcile(&store, &binding, &runner, 2 + SIX_HOURS_MS)
        .await
        .unwrap();
    assert_eq!(observed.status["policy"], "future_pending_policy");
    assert_eq!(observed.status["outcome"], "accepted");
    assert!(observed.status["pending_failure"].is_null());
    let calls = runner.calls.lock().unwrap();
    assert_eq!(
        calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
        ["session.refresh", "session.baseline"]
    );
}

#[tokio::test]
async fn broca_session_change_runner_head_baseline_reader() {
    for (name, bytes) in session_change_samples::BASELINES {
        let reply = session_change_samples::result(bytes);
        let runner = runner(vec![Ok(reply.clone())]);
        assert_eq!(
            json!(baseline(&runner).await.unwrap()),
            reply["baseline"],
            "{name}"
        );
        assert_eq!(runner.calls.lock().unwrap()[0].0, "session.baseline");
    }
}

#[tokio::test]
async fn broca_riding_point_apply_reply_readers() {
    use crate::fetch_plan::admission::{baseline_from_baseline_reply, BaselineAnswer};
    use crate::llm_runner_consumer::{
        decode_head_reply, parse_envelope, status_snapshot_from_advertised_envelope,
        RunStatusEnvelope,
    };

    let fixtures =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/riding-point-apply-v1");
    for scenario in ["ttl-lapse", "six-hours", "no-note-form"] {
        for phase in ["before", "after"] {
            for method in ["session.baseline", "session.head", "run.status"] {
                let name = format!("{scenario}.{phase}.{method}.json");
                let bytes = std::fs::read(fixtures.join(&name))
                    .unwrap_or_else(|error| panic!("{name}: {error}"));
                let body: Value = serde_json::from_slice(&bytes)
                    .unwrap_or_else(|error| panic!("{name}: {error}"));
                let envelope = serde_json::to_vec(&json!({"result": body})).unwrap();
                match method {
                    "session.baseline" => {
                        let reply: Value = parse_envelope(method, &envelope)
                            .unwrap_or_else(|error| panic!("{name}: {error}"));
                        assert_eq!(
                            baseline_from_baseline_reply(&reply).unwrap(),
                            BaselineAnswer::Ready(reply["baseline"].clone()),
                            "{name} admission baseline"
                        );
                        let runner = runner(vec![Ok(reply)]);
                        let decoded = baseline(&runner)
                            .await
                            .unwrap_or_else(|error| panic!("{name}: {error:?}"));
                        assert_eq!(decoded.accepted_generation, Some(1), "{name}");
                        let applied = scenario == "ttl-lapse" && phase == "after";
                        assert_eq!(decoded.applied_generation, i64::from(applied), "{name}");
                        if applied {
                            assert!(decoded.pending.is_none(), "{name}");
                            assert_eq!(
                                decoded.extensions["effective"]["applied_by"], "fold",
                                "{name}"
                            );
                        } else {
                            let pending = decoded.pending.as_ref().expect(&name);
                            assert_eq!(pending.generation, 1, "{name}");
                            assert_eq!(pending.policy.as_str(), "notes_until_rebuild", "{name}");
                        }
                        println!("PASS {name}: parse_envelope, baseline_from_baseline_reply, runner_head_refresh::baseline");
                    }
                    "session.head" => {
                        let reply = parse_envelope(method, &envelope)
                            .unwrap_or_else(|error| panic!("{name}: {error}"));
                        let head = decode_head_reply(reply)
                            .unwrap_or_else(|error| panic!("{name}: {error}"));
                        assert_eq!(head["last_run_state"]["state"], "completed", "{name}");
                        assert_eq!(
                            head["last_run_state"]["run_id"],
                            match (scenario, phase) {
                                (_, "before") => "r1",
                                ("no-note-form", "after") => "r2",
                                _ => "r3",
                            },
                            "{name}"
                        );
                        println!("PASS {name}: parse_envelope, decode_head_reply");
                    }
                    "run.status" => {
                        let wire: RunStatusEnvelope = parse_envelope(method, &envelope)
                            .unwrap_or_else(|error| panic!("{name}: {error}"));
                        let status = status_snapshot_from_advertised_envelope(wire, false);
                        assert_eq!(json!(status.state), "completed", "{name}");
                        assert_eq!(
                            status.final_step_finish_reason.as_deref(),
                            Some("stop"),
                            "{name}"
                        );
                        assert_eq!(
                            status.usage.as_ref().unwrap()["input_tokens"],
                            100,
                            "{name}"
                        );
                        println!(
                            "PASS {name}: parse_envelope, status_snapshot_from_advertised_envelope"
                        );
                    }
                    _ => unreachable!(),
                }
            }
        }
    }
}

#[tokio::test]
async fn broca_session_change_runner_head_refresh_and_flush_replies() {
    let (store, binding) = setup();
    let runner = runner(vec![
        Ok(session_change_samples::result(
            session_change_samples::REFRESH,
        )),
        Ok(session_change_samples::result(
            session_change_samples::FLUSH_PREFIX,
        )),
    ]);
    let outcome = refresh(
        &store,
        &binding,
        &runner,
        &binding.plan,
        Some(Policy::Immediately),
        true,
        2,
    )
    .await
    .unwrap();
    assert_eq!(outcome.status["outcome"], "accepted");
    assert_eq!(outcome.status["generation"], 1);
    assert_eq!(outcome.status["flush_complete"], true);
    assert_eq!(outcome.status["flush_outcome"]["pending_generation"], 3);
    let calls = runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, "session.refresh");
    assert_eq!(calls[1].0, "session.flush_prefix");
}

#[test]
fn broca_session_change_runner_head_policy_reply() {
    let reply = session_change_samples::result(session_change_samples::REFRESH_POLICY);
    let decoded: PolicyReply = serde_json::from_value(reply.clone()).unwrap();
    assert_eq!(json!(decoded), reply);
}

#[tokio::test]
async fn broca_session_change_runner_head_model_mismatch_is_not_retried() {
    let (store, binding) = setup();
    let refusal: ErrorBody = serde_json::from_slice(session_change_samples::MISMATCH).unwrap();
    let pending = session_change_samples::result(session_change_samples::BASELINES[1].1);
    let runner = runner(vec![Err(refusal), Ok(pending.clone())]);
    let new = plan("new", &["a", "b"]);
    for now in [2, 3] {
        assert_eq!(
            refresh(&store, &binding, &runner, &new, None, false, now)
                .await
                .unwrap_err()
                .code,
            "plan_model_mismatch"
        );
        assert_eq!(
            store.runner_head_binding("head").unwrap().unwrap().plan,
            binding.plan
        );
        assert_eq!(typed_state(&store, "head")["generation"], 1);
    }
    let state = typed_state(&store, "head");
    assert_eq!(state["outcome"], "refused");
    assert_eq!(*runner.accepted_plans.lock().unwrap(), 0);
    assert_eq!(state["baseline"]["pending"], pending["baseline"]["pending"]);
    assert_eq!(
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["session.refresh", "session.baseline"]
    );
}

#[tokio::test]
async fn recomposition_resends_the_same_plan_after_a_transient_refusal() {
    let (store, binding) = setup();
    let first = composed_with_catalog(&plan("old", &["a", "c"]), "catalog");
    let next = composed_with_catalog(&plan("old", &["a", "d"]), "catalog");
    let policy = Policy::NotesUntilRebuild;
    let mut baseline = baseline_reply(1, 0, Some(1)).unwrap();
    baseline["baseline"]["pending"]["policy"] = json!(policy);
    let runner = notes_runner(vec![
        accepted(1, policy),
        Ok(baseline.clone()),
        Err(ErrorBody::new("fetch_unavailable", "provider is warming")
            .with_detail(json!({"provider":"provider","provider_code":"module_warming"}))),
        Ok(baseline),
        accepted(3, policy),
    ]);
    let outcome = refresh_composed(&store, &binding, &runner, &first, None, false, 2)
        .await
        .unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(binding.plan, first.value);

    let refusal = refresh_composed(&store, &binding, &runner, &next, None, false, 3)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "fetch_unavailable");
    let refused = store.typed_runner_head_journal("head", 2).unwrap().unwrap();
    assert_eq!(refused.outcome, Some(Outcome::Refused));
    assert_eq!(
        refused.plan_identity.as_deref(),
        Some(next.identity.as_str())
    );
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(binding.plan_identity, first.identity);

    let retry = refresh_composed(&store, &binding, &runner, &next, None, false, 4)
        .await
        .unwrap();
    assert_eq!(retry.action, RefreshAction::Sent);
    assert_eq!(retry.status["generation"], 3);
    assert_eq!(retry.status["baseline"]["applied_generation"], 0);
    let calls = runner.runner.calls.lock().unwrap();
    let sent: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "session.refresh")
        .collect();
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[2].1["plan"], sent[1].1["plan"]);
    assert_eq!(sent[2].1["policy"], "notes_until_rebuild");
}

#[tokio::test]
async fn refused_plan_member_is_not_resent_for_the_same_plan() {
    let (store, binding) = setup();
    let mut refusal = ErrorBody::new(
        "invalid_params",
        "this session's storage can't enforce a reader list",
    );
    refusal.detail = Some(json!({"field": "plan.readers"}));
    let pending = session_change_samples::result(session_change_samples::BASELINES[1].1);
    // Each later pass reads the runner's baseline before deciding.
    let runner = runner(vec![Err(refusal), Ok(pending.clone()), Ok(pending)]);
    let mut new = plan("new", &["a", "b"]);
    new["readers"] = json!(["occipital"]);
    for now in [2, 3, 4] {
        let error = refresh(&store, &binding, &runner, &new, None, false, now)
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.detail.unwrap()["field"], "plan.readers");
        assert_eq!(typed_state(&store, "head")["generation"], 1);
    }
    assert_eq!(
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["session.refresh", "session.baseline", "session.baseline"]
    );
    assert_eq!(*runner.accepted_plans.lock().unwrap(), 0);
}

#[tokio::test]
async fn refused_plan_member_is_resent_once_when_the_runner_declares_new_capabilities() {
    let (store, binding) = setup();
    let refusal = || {
        let mut refusal = ErrorBody::new(
            "invalid_params",
            "this session's storage can't enforce a reader list",
        );
        refusal.detail = Some(json!({"field": "plan.readers"}));
        refusal
    };
    let pending = session_change_samples::result(session_change_samples::BASELINES[1].1);
    let runner = runner(vec![
        Err(refusal()),
        Ok(pending.clone()),
        Ok(pending.clone()),
        Err(refusal()),
        Ok(pending),
    ]);
    *runner.capabilities.lock().unwrap() = Some(vec!["plans".into()]);
    let mut new = plan("new", &["a", "b"]);
    new["readers"] = json!(["occipital"]);
    for now in [2, 3] {
        refresh(&store, &binding, &runner, &new, None, false, now)
            .await
            .unwrap_err();
    }
    // The runner upgraded and now declares `app_readers`: the same plan bytes
    // get one more send, and the new refusal is stored against the new runner.
    *runner.capabilities.lock().unwrap() = Some(vec!["app_readers".into(), "plans".into()]);
    for now in [4, 5] {
        let error = refresh(&store, &binding, &runner, &new, None, false, now)
            .await
            .unwrap_err();
        assert_eq!(error.detail.unwrap()["field"], "plan.readers");
    }
    assert_eq!(
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        [
            "session.refresh",
            "session.baseline",
            "session.baseline",
            "session.refresh",
            "session.baseline"
        ]
    );
    assert_eq!(
        typed_state(&store, "head")["refused_runner_capabilities"],
        json!(["app_readers", "plans"])
    );
}

pub struct Runner {
    pub accepted_plans: Mutex<usize>,
    pub calls: Mutex<Vec<(String, Value)>>,
    pub replies: Mutex<VecDeque<Result<Value, ErrorBody>>>,
    pub refresh_relaunch: bool,
    pub capabilities: Mutex<Option<Vec<String>>>,
}

#[async_trait]
impl RunnerHeadPort for Runner {
    fn plan_accepted(&self) {
        *self.accepted_plans.lock().unwrap() += 1;
    }

    fn declares_refresh_relaunch(&self) -> bool {
        self.refresh_relaunch
    }

    fn declared_capabilities(&self) -> Option<Vec<String>> {
        self.capabilities.lock().unwrap().clone()
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.calls.lock().unwrap().push((method.to_owned(), params));
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected runner call")
    }
}

pub fn runner(replies: Vec<Result<Value, ErrorBody>>) -> Runner {
    Runner {
        accepted_plans: Mutex::new(0),
        calls: Mutex::new(vec![]),
        replies: Mutex::new(replies.into()),
        refresh_relaunch: false,
        capabilities: Mutex::new(None),
    }
}

fn required_aft_fetch_refusal(code: &str) -> ErrorBody {
    let mut error = ErrorBody::new(
        "fetch_unavailable",
        "a required plan item could not be fetched",
    );
    error.detail = Some(json!({"provider":"aft", "provider_code":code, "reason":"refused"}));
    error
}

#[tokio::test]
async fn refresh_parks_on_dead_scope_without_more_fetches_or_history_until_next_run() {
    let scratch = prefrontal_core_store::ScratchDir::new("runner-head-dead-scope");
    let path = scratch.path().join("core.sqlite");
    let (store, binding) = setup_with_scratch(scratch);
    let sql = rusqlite::Connection::open(path).unwrap();
    let history_rows = || -> i64 {
        sql.query_row(
            "SELECT COUNT(*) FROM runner_head_journal WHERE archived=1",
            [],
            |row| row.get(0),
        )
        .unwrap()
    };
    let plan = plan("new", &["a"]);
    let runner = runner(vec![
        Err(required_aft_fetch_refusal("scope_not_live")),
        baseline_reply(0, 0, None),
        accepted(2, Policy::OnPrefixRebuild),
    ]);
    let pass = |now| {
        scope_parking::run_automatic(
            &store,
            &binding.agent_id,
            refresh(&store, &binding, &runner, &plan, None, false, now),
        )
    };
    assert_eq!(pass(2).await.unwrap_err().code, "fetch_unavailable");
    let parked_state = typed_state(&store, &binding.agent_id);
    assert_eq!(parked_state["outcome"], "refused");
    assert_eq!(parked_state["generation"], 1);
    let parked_history_rows = history_rows();
    for tick in 1..=144 {
        assert!(pass(tick * 600_000).await.unwrap().is_none());
    }
    // Each session.refresh in this fixture represents a required provider
    // fetch. Even baseline reads must stop for the whole day we're parked.
    assert_eq!(runner.calls.lock().unwrap().len(), 1);
    assert_eq!(history_rows(), parked_history_rows);
    assert_eq!(typed_state(&store, &binding.agent_id), parked_state);

    let mut observation = store.runner_head_observation(&binding.agent_id).unwrap();
    observation.latest_started_run = Some("next-run".into());
    assert!(store
        .record_runner_head_observation(&binding, &observation)
        .unwrap());
    let outcome = pass(86_400_001).await.unwrap().unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    assert_eq!(outcome.status["generation"], 2);
    assert_eq!(outcome.status["outcome"], "accepted");
    assert!(store
        .typed_runner_head(&binding.agent_id)
        .unwrap()
        .unwrap()
        .state
        .details
        .scope_park
        .is_none());
    assert_eq!(history_rows(), parked_history_rows + 1);
    let calls = runner.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["session.refresh", "session.baseline", "session.refresh"]
    );
}

#[tokio::test]
async fn refresh_does_not_park_a_transient_provider_refusal() {
    let (store, binding) = setup();
    let plan = plan("new", &["a"]);
    let runner = runner(vec![
        Err(required_aft_fetch_refusal("scope_not_synced")),
        baseline_reply(0, 0, None),
        accepted(2, Policy::Immediately),
    ]);
    let pass = |now| {
        scope_parking::run_automatic(
            &store,
            &binding.agent_id,
            refresh(
                &store,
                &binding,
                &runner,
                &plan,
                Some(Policy::Immediately),
                false,
                now,
            ),
        )
    };
    assert_eq!(pass(2).await.unwrap_err().code, "fetch_unavailable");
    assert_eq!(pass(3).await.unwrap().unwrap().action, RefreshAction::Sent);
}

#[tokio::test]
async fn refresh_operator_can_probe_a_park_and_clears_it_only_on_success() {
    let (store, binding) = setup();
    let plan = plan("new", &["a"]);
    let runner = runner(vec![
        Err(required_aft_fetch_refusal("scope_changed")),
        baseline_reply(0, 0, None),
        Err(required_aft_fetch_refusal("scope_changed")),
        baseline_reply(0, 0, None),
        accepted(3, Policy::Immediately),
    ]);
    let probe = |now| {
        refresh(
            &store,
            &binding,
            &runner,
            &plan,
            Some(Policy::Immediately),
            false,
            now,
        )
    };
    assert_eq!(probe(2).await.unwrap_err().code, "fetch_unavailable");
    let error = probe(3).await.unwrap_err();
    assert_eq!(error.detail.unwrap()["provider_code"], "scope_changed");
    assert!(scope_parking::parked(&store, &binding.agent_id).unwrap());
    assert_eq!(probe(4).await.unwrap().action, RefreshAction::Sent);
    assert!(store
        .typed_runner_head(&binding.agent_id)
        .unwrap()
        .unwrap()
        .state
        .details
        .scope_park
        .is_none());
}

#[tokio::test]
async fn tool_changed_refetches_an_unchanged_head_plan_only_when_declared() {
    let (store, binding) = setup();
    let runner = runner(vec![accepted(1, Policy::Immediately)]);
    refetch_provider(&store, &binding, &runner, "provider", 2)
        .await
        .unwrap();
    assert!(runner.calls.lock().unwrap().is_empty());

    *runner.capabilities.lock().unwrap() = Some(vec![
        "session_change".into(),
        "live_events".into(),
        "tool_versions".into(),
    ]);
    refetch_provider(&store, &binding, &runner, "provider", 3)
        .await
        .unwrap();
    assert_eq!(
        *runner.calls.lock().unwrap(),
        vec![(
            "session.refresh".into(),
            json!({
                "plan": binding.plan, "generation": 1, "policy": "immediately", "refetch": ["provider"],
            })
        )]
    );
    let state = typed_state(&store, &binding.agent_id);
    assert_eq!(state["outcome"], "accepted");
    assert_eq!(state["refetch"], json!(["provider"]));
}

#[test]
fn tool_changed_refetches_coalesce_until_the_in_flight_refresh_ends() {
    let claim = RefetchClaim::acquire("runner", "harness", "coalesce", "provider").unwrap();
    assert!(RefetchClaim::acquire("runner", "harness", "coalesce", "provider").is_none());
    assert!(RefetchClaim::acquire("runner", "harness", "coalesce", "other-provider").is_some());
    assert!(RefetchClaim::acquire("runner", "harness", "another-session", "provider").is_some());
    drop(claim);
    assert!(RefetchClaim::acquire("runner", "harness", "coalesce", "provider").is_some());
}

pub fn plan(system: &str, names: &[&str]) -> Value {
    json!({
        "tool_items": [{"provider":"provider", "preset":"tools", "params":{}}],
        "system_text_items": [{"provider":"provider", "preset":system, "params":{}}],
        "step_transform_items":[],
        "composition": {"providers":[{"provider":"provider", "tools":names.iter().map(|name|json!({"name":name, "capabilities":[]})).collect::<Vec<_>>()}]},
        "composition_digest": if names.len() == 2 { "both" } else { "one" },
    })
}

pub fn setup() -> (AlfonsoCoreStore, RunnerHeadBinding) {
    setup_with_scratch(prefrontal_core_store::ScratchDir::new(
        "runner-head-refresh",
    ))
}

pub fn typed_state(store: &AlfonsoCoreStore, agent: &str) -> Value {
    let binding = store.runner_head_binding(agent).unwrap().unwrap();
    let mut state = Pass::load(store, &binding).unwrap().status().unwrap();
    state["app_server"] = store
        .typed_runner_head_app_server::<Value>(&binding)
        .unwrap()
        .unwrap_or(Value::Null);
    state
}

fn stored_plan(store: &AlfonsoCoreStore, agent: &str, generation: i64) -> Option<Value> {
    let key = store
        .typed_runner_head_journal(agent, generation)
        .unwrap()?
        .plan_key?;
    store.expand_runner_head_plan(&key).unwrap()
}

fn reserve_test(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    plan: &PreparedPlan,
    row: JournalEntry,
    text: Option<&PreparedText>,
    observed: Option<i64>,
    now: i64,
) -> i64 {
    let head = store.typed_runner_head(&binding.agent_id).unwrap().unwrap();
    let mut next = head.state.clone();
    next.details.observed_generation = observed.or(next.details.observed_generation);
    store
        .reserve_typed_runner_head_refresh(binding, &head, &next, plan, row, text, now)
        .unwrap()
        .unwrap()
}

pub fn setup_with_scratch(
    scratch: prefrontal_core_store::ScratchDir,
) -> (AlfonsoCoreStore, RunnerHeadBinding) {
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "head-refresh",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
    let binding = seed_refresh_head(&store);
    (store, binding)
}

fn seed_refresh_head(store: &AlfonsoCoreStore) -> RunnerHeadBinding {
    seed_refresh_head_with_plan(store, plan("old", &["a", "b"]), None)
}

fn seed_refresh_head_with_plan(
    store: &AlfonsoCoreStore,
    plan: Value,
    tools: Option<&prefrontal_core_store::runner_head_typed::ToolDefinitions>,
) -> RunnerHeadBinding {
    store
        .register_inbox_test_head("head", "opencode", "session")
        .unwrap();
    let binding = RunnerHeadBinding {
        agent_id: "head".into(),
        runner_module: "runner".into(),
        harness: "opencode".into(),
        native_session: "session".into(),
        project_root: "/project".into(),
        model: json!({}),
        plan,
        plan_identity: "old".into(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    if let Some(tools) = tools {
        store
            .seed_runner_head_tool_snapshot(&binding, tools)
            .unwrap();
    }
    store.mark_runner_head_adopted("head", "old", 1).unwrap();
    binding
}

#[test]
fn catalog_rebuild_recovery_rechecks_configuration_after_restart() {
    use prefrontal_core_store::agent_configuration::{ApplyAgentConfiguration, ConfigurationActor};
    use prefrontal_core_store::catalog_plan::{Guard, Signature};

    let scratch = prefrontal_core_store::ScratchDir::new("catalog-rebuild-restart");
    let descriptor = prefrontal_core_store::dev_descriptor(
        "catalog-rebuild",
        scratch.path().join("core.sqlite").to_string_lossy(),
    );
    let open = || prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    let store = open();
    let binding = seed_refresh_head(&store);
    let next = plan("new", &["a"]);
    let plan = PreparedPlan::new(
        &crate::fetch_plan::plan::plan_identity(&next).unwrap(),
        &next,
    )
    .unwrap();
    let guard = Guard {
        inputs: store.catalog_plan_inputs("head").unwrap(),
        projection: None,
        persona: None,
        signature: Signature {
            persona: "alfonso".into(),
            ..Default::default()
        },
    };
    store
        .mark_catalog_plan_pending("head", &guard, &Signature::default())
        .unwrap();
    let head = store.typed_runner_head("head").unwrap().unwrap();
    let generation = store
        .reserve_rechecked_runner_head_refresh(
            &binding,
            &head,
            &head.state,
            &plan,
            JournalEntry {
                request: Some(SavedRequest::default()),
                policy: Some(Policy::OnPrefixRebuild),
                ..Default::default()
            },
            None,
            2,
            Some(&guard),
        )
        .unwrap()
        .unwrap();
    drop(store);

    let store = open();
    assert!(store.catalog_refresh_current("head", generation).unwrap());
    store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: "head",
            expected_revision: 0,
            request_key: "edit",
            persona_id: "alfonso",
            persona_incarnation: None,
            changes: &[],
            updated_at_ms: 3,
            updated_by: ConfigurationActor::Person,
        })
        .unwrap();
    assert!(!store.catalog_refresh_current("head", generation).unwrap());
    assert!(!store
        .acknowledge_typed_runner_head_refresh(
            &binding,
            generation,
            Acknowledgement {
                outcome: Outcome::Accepted,
                reply: None,
                refused_runner_capabilities: None,
                accepted_plan: Some(&plan),
                head_change: None,
            },
            4
        )
        .unwrap());
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        binding.plan
    );
    assert_eq!(
        store
            .typed_runner_head_journal("head", generation)
            .unwrap()
            .unwrap()
            .outcome,
        Some(Outcome::Superseded)
    );
    assert_eq!(store.pending_catalog_plans().unwrap(), ["head"]);

    let version = store.catalog_projection_version();
    let catalog_guard = Guard {
        inputs: store.catalog_plan_inputs("head").unwrap(),
        projection: Some(version.clone()),
        ..guard
    };
    let head = store.typed_runner_head("head").unwrap().unwrap();
    let generation = store
        .reserve_rechecked_runner_head_refresh(
            &binding,
            &head,
            &head.state,
            &plan,
            JournalEntry {
                request: Some(SavedRequest::default()),
                policy: Some(Policy::OnPrefixRebuild),
                ..Default::default()
            },
            None,
            5,
            Some(&catalog_guard),
        )
        .unwrap()
        .unwrap();
    assert!(store.catalog_refresh_current("head", generation).unwrap());
    drop(store);

    let reopened = open();
    assert_eq!(reopened.catalog_projection_version().1, version.1);
    assert!(!reopened
        .catalog_refresh_current("head", generation)
        .unwrap());
}

pub fn accepted(generation: u64, policy: Policy) -> Result<Value, ErrorBody> {
    Ok(
        json!({"accepted_generation":generation, "pending":{"generation":generation, "policy":policy},
        "run_in_progress":false, "applies_from_next_run": policy == Policy::Immediately}),
    )
}

#[tokio::test]
async fn confirmed_compaction_mismatch_delivers_one_person_notice_across_restart() {
    let scratch = prefrontal_core_store::ScratchDir::new("head-fixed-member-notice");
    let db = scratch.path().join("core.sqlite");
    let open = || {
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "head-fixed-member-notice",
            db.to_string_lossy(),
        ))
        .unwrap()
    };
    let store = open();
    let candidate = plan("old", &["read"]);
    let mut previous = candidate.clone();
    previous["compaction_item"] = json!({"provider":"magic-context"});
    let binding = seed_refresh_head_with_plan(&store, previous, None);
    let runner = runner(vec![]);
    let pending = refresh(&store, &binding, &runner, &candidate, None, false, 1)
        .await
        .unwrap();
    assert_eq!(pending.action, RefreshAction::FixedMemberPending);
    assert!(store
        .list_user_notices_for_sender("system", "system", 10)
        .unwrap()
        .is_empty());
    let confirmed = refresh(&store, &binding, &runner, &candidate, None, false, 600_001)
        .await
        .unwrap();
    assert_eq!(confirmed.action, RefreshAction::FixedMemberChanged);
    assert!(confirmed.owner_notice.is_some());
    drop(store);

    let store = open();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let notices = store
        .list_user_notices_for_sender("system", "system", 10)
        .unwrap();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].subject_agent_id.as_deref(), Some("head"));
    refresh(&store, &binding, &runner, &candidate, None, false, 600_002)
        .await
        .unwrap();
    let mut other = binding.plan.clone();
    other["render_tags"] = json!(true);
    for now in [600_003, 1_200_003] {
        assert!(refresh(&store, &binding, &runner, &other, None, false, now)
            .await
            .unwrap()
            .owner_notice
            .is_none());
    }
    assert_eq!(
        store
            .list_user_notices_for_sender("system", "system", 10)
            .unwrap()
            .iter()
            .map(|notice| notice.id)
            .collect::<Vec<_>>(),
        vec![notices[0].id]
    );
    assert!(runner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn backfill_for_a_confirmed_mismatch_waits_for_the_head_to_be_here() {
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
    let (store, binding) = setup();
    let mut candidate = binding.plan.clone();
    candidate["compaction_item"] = json!({"provider":"other-context"});
    let runner = runner(vec![]);
    refresh(&store, &binding, &runner, &candidate, None, false, 1)
        .await
        .unwrap();
    let head = head_for(&store, &binding).unwrap();
    let mut old_state = head.state.clone();
    old_state
        .details
        .fixed_member_changes
        .as_mut()
        .unwrap()
        .get_mut("compaction_item.provider")
        .unwrap()
        .confirmed_at_ms = Some(600_001);
    assert!(store
        .record_typed_runner_head_state(&binding, &head.state, &old_state, None, 600_001)
        .unwrap());

    let mut claim = EntorhinalResidence {
        agent_id: "head".into(),
        status: "held_elsewhere".into(),
        holder: Some("other-machine".into()),
        holder_box: None,
        holder_name: None,
        epoch: 1,
        observed_at_ms: 600_002,
    };
    assert!(store.record_entorhinal_residence(&claim).unwrap());
    let away = refresh(&store, &binding, &runner, &candidate, None, false, 600_002)
        .await
        .unwrap();
    assert_eq!(away.action, RefreshAction::FixedMemberChanged);
    assert!(away.owner_notice.is_none());
    assert!(store
        .list_user_notices_for_sender("system", "system", 10)
        .unwrap()
        .is_empty());

    claim.status = "held_here".into();
    claim.holder = Some("test-machine".into());
    claim.epoch = 2;
    claim.observed_at_ms = 600_003;
    assert!(store.record_entorhinal_residence(&claim).unwrap());
    let here = refresh(&store, &binding, &runner, &candidate, None, false, 600_003)
        .await
        .unwrap();
    assert_eq!(here.action, RefreshAction::FixedMemberChanged);
    assert!(here.owner_notice.is_some());
    assert_eq!(
        store
            .list_user_notices_for_sender("system", "system", 10)
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn refresh_applies_model_and_tool_changes_next_run_but_defers_tools_alone() {
    for (model_changes, policy) in [
        (true, Policy::Immediately),
        (false, Policy::NotesUntilRebuild),
    ] {
        let (store, mut binding) = setup();
        binding.model = json!({"provider":"anthropic","model":"original"});
        store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        let mut next = plan("old", &["a", "c"]);
        if model_changes {
            next["model"] = json!({"provider":"anthropic","model":"replacement"});
        }
        let runner = notes_runner(vec![accepted(1, policy)]);
        let outcome = refresh(&store, &binding, &runner, &next, None, false, 2)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Sent);
        assert_eq!(
            runner.runner.calls.lock().unwrap()[0].1["policy"],
            policy.as_str()
        );
        assert_eq!(runner.runner.calls.lock().unwrap()[0].1["plan"], next);
        assert_eq!(
            outcome.status["reply"]["applies_from_next_run"],
            model_changes
        );
        let binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        let reply = pending_changes(&store, &binding).await.unwrap();
        let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
        assert_eq!(head.state.observed_applied_generation(), 0);
        assert_eq!(reply["pending"], !model_changes);
        if model_changes {
            assert_eq!(reply["tools_added"], json!([]));
            assert_eq!(reply["tools_removed"], json!([]));
        } else {
            assert_eq!(reply["tools_added"], json!(["c"]));
            assert_eq!(reply["tools_removed"], json!(["b"]));
            assert_eq!(reply["applies"], "rebuild");
        }
    }
}

#[tokio::test]
async fn notice_yield_refresh_changes_admission_without_rebuilding_prompt() {
    use cortexkit_role_llm_runner::session_change::admission_plan;

    for enabled in [false, true] {
        let (store, mut binding) = setup();
        binding.plan["senders"] = json!([{"module":"core"}]);
        if !enabled {
            binding.plan["senders"][0]["yields"] = json!(true);
        }
        store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        let mut next = binding.plan.clone();
        next["senders"] = json!([{"module":"core"}]);
        if enabled {
            next["senders"][0]["yields"] = json!(true);
        }
        assert!(!refresh_required(&binding.plan, &next));
        let runner = runner(vec![accepted(1, Policy::Immediately)]);
        let outcome = refresh(&store, &binding, &runner, &next, None, false, 2)
            .await
            .unwrap();
        assert_eq!(outcome.status["policy"], "immediately");
        let calls = runner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "session.refresh");
        for member in [
            "tool_items",
            "system_text_items",
            "composition",
            "composition_digest",
        ] {
            assert_eq!(calls[0].1["plan"][member], binding.plan[member]);
        }
        let admitted = admission_plan(
            binding.plan.as_object().unwrap(),
            Some(outcome.status["plan"].as_object().unwrap()),
        );
        assert_eq!(admitted["senders"], next["senders"]);
    }
}

#[tokio::test]
async fn sender_only_refresh_applies_immediately_without_rewriting_model_input() {
    use cortexkit_role_llm_runner::session_change::admission_plan;
    for removing in [false, true] {
        let (store, mut binding) = setup();
        let sender = json!({"module":"notice-provider", "idle_start":true});
        binding.plan["senders"] = if removing { json!([sender]) } else { json!([]) };
        store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        let mut next = binding.plan.clone();
        next["senders"] = if removing { json!([]) } else { json!([sender]) };
        assert!(!refresh_required(&binding.plan, &next));
        let runner = runner(vec![accepted(1, Policy::Immediately)]);
        let outcome = refresh(&store, &binding, &runner, &next, None, false, 2)
            .await
            .unwrap();
        assert_eq!(outcome.status["policy"], "immediately");
        let calls = runner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "session.refresh");
        assert_eq!(calls[0].1["plan"], next);
        assert_eq!(
            calls[0].1["plan"]["composition"],
            binding.plan["composition"]
        );
        assert_eq!(
            calls[0].1["plan"]["system_text_items"],
            binding.plan["system_text_items"]
        );
        assert_eq!(calls[0].1["plan"]["tool_items"], binding.plan["tool_items"]);
        let admitted = admission_plan(
            binding.plan.as_object().unwrap(),
            Some(outcome.status["plan"].as_object().unwrap()),
        );
        assert_eq!(admitted["senders"], next["senders"]);
    }
}

#[tokio::test]
async fn remote_tool_route_values_refresh_without_rebuilding_the_head_cache() {
    let (store, mut binding) = setup();
    binding.plan["tool_items"][0]["routes"] = json!({
        "argument":"machine", "description":"Use machines.",
        "values":[{"value":"Office", "provider":"fed:11111111111111111111111111111111:provider"}]
    });
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    let mut next = binding.plan.clone();
    next["tool_items"][0]["routes"]["values"] = json!([
        {"value":"Laptop", "provider":"fed:22222222222222222222222222222222:provider"}
    ]);
    assert!(!refresh_required(&binding.plan, &next));
    let runner = runner(vec![accepted(1, Policy::Immediately)]);
    let outcome = refresh(&store, &binding, &runner, &next, None, false, 2)
        .await
        .unwrap();
    assert_eq!(outcome.status["policy"], "immediately");
    let calls = runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "session.refresh");
    assert_eq!(calls[0].1["plan"], next);
    // The wire schema renders the description and an optional string, not the choices.
    let schema = |plan: &Value| json!({"type":"string", "description":plan["tool_items"][0]["routes"]["description"]});
    assert_eq!(
        serde_json::to_vec(&schema(&binding.plan)).unwrap(),
        serde_json::to_vec(&schema(&calls[0].1["plan"])).unwrap()
    );
    assert_eq!(
        calls[0].1["plan"]["composition_digest"],
        binding.plan["composition_digest"]
    );
    let mut without_routes = next.clone();
    without_routes["tool_items"][0]
        .as_object_mut()
        .unwrap()
        .remove("routes");
    assert!(refresh_required(&next, &without_routes));
}

#[tokio::test]
async fn aft_notice_template_changes_wait_for_prefix_rebuild() {
    let catalog: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/aft-notice-templates-v1/head.catalog.json"
    ))
    .unwrap();
    for change in ["add", "edit", "remove", "reorder"] {
        let (store, mut binding) = setup();
        binding.plan["senders"] =
            json!([{"module":"aft", "templates":catalog["notice_templates"]}]);
        if change == "add" {
            binding.plan["senders"][0]
                .as_object_mut()
                .unwrap()
                .remove("templates");
        }
        store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        let mut next = binding.plan.clone();
        match change {
            "add" => next["senders"][0]["templates"] = catalog["notice_templates"].clone(),
            "edit" => next["senders"][0]["templates"][0]["slots"]["shell"]["values"]
                .as_array_mut()
                .unwrap()
                .reverse(),
            "remove" => {
                next["senders"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("templates");
            }
            "reorder" => next["senders"][0]["templates"]
                .as_array_mut()
                .unwrap()
                .reverse(),
            _ => unreachable!(),
        }
        assert_ne!(next, binding.plan, "{change}");
        let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
        let outcome = refresh(&store, &binding, &runner, &next, None, false, 2)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Sent, "{change}");
        assert_eq!(outcome.status["policy"], "on_prefix_rebuild", "{change}");
        assert!(outcome.status["urgency_cause"].is_null(), "{change}");
        let calls = runner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "session.refresh");
        assert_eq!(calls[0].1["policy"], "on_prefix_rebuild");
        assert_eq!(calls[0].1["plan"], next);
    }
}

#[tokio::test]
async fn broca_template_refresh_stays_deferred_past_six_hours() {
    assert_template_refresh_stays_deferred(crate::llm_runner_consumer::MODULE_ID).await;
}

#[tokio::test]
async fn thalamus_template_refresh_stays_deferred_past_six_hours() {
    assert_template_refresh_stays_deferred(crate::llm_runner_consumer::THALAMUS_MODULE_ID).await;
}

async fn assert_template_refresh_stays_deferred(runner_module: &str) {
    let (store, binding, next) = template_change(runner_module);
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        pending_template_refresh(1),
        Ok(json!({"pending":{"generation":1, "policy":"immediately"}})),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;

    let sent = refresh(&store, &binding, &runner, &next, None, false, 2)
        .await
        .unwrap();
    assert_eq!(sent.action, RefreshAction::Sent);
    assert_eq!(sent.status["policy"], "notes_until_rebuild");
    assert_eq!(sent.status["urgency_cause"], "senders_only");

    let reconciled = reconcile(&store, &binding, &runner, 3 + SIX_HOURS_MS)
        .await
        .unwrap();
    assert_eq!(reconciled.status["policy"], "notes_until_rebuild");
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, "session.refresh");
    assert_eq!(calls[0].1["policy"], "notes_until_rebuild");
    assert_eq!(calls[0].1["plan"], next);
    assert!(calls[0].1.get("system_note").is_none());
    assert_eq!(calls[1].0, "session.baseline");
}

#[tokio::test]
async fn broca_mixed_template_refresh_keeps_its_wait_clock() {
    let (store, binding, mut next) = template_change(crate::llm_runner_consumer::MODULE_ID);
    next["cache"] = json!({"keep_warm":"auto"});
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        pending_template_refresh(1),
        accepted(2, Policy::NotesUntilRebuild),
        pending_template_refresh(2),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;

    let sent = refresh(&store, &binding, &runner, &next, None, false, 2)
        .await
        .unwrap();
    assert_eq!(sent.status["policy"], "notes_until_rebuild");
    assert!(sent.status["urgency_cause"].is_null());

    // The successor changes only templates relative to the accepted plan,
    // but the cache change is still pending relative to the applied plan.
    next["senders"][0]["templates"]
        .as_array_mut()
        .unwrap()
        .reverse();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let successor = refresh(&store, &binding, &runner, &next, None, false, 3)
        .await
        .unwrap();
    assert_eq!(successor.status["policy"], "notes_until_rebuild");
    assert!(successor.status["urgency_cause"].is_null());
    assert_eq!(successor.status["unapplied_since_ms"], 2);

    let reconciled = reconcile(&store, &binding, &runner, 3 + SIX_HOURS_MS)
        .await
        .unwrap();
    assert_eq!(reconciled.status["policy"], "notes_until_rebuild");
    assert_eq!(reconciled.status["unapplied_since_ms"], 2);
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4);
    assert_eq!(calls[2].0, "session.refresh");
    assert_eq!(calls[2].1["plan"], next);
    assert_eq!(calls[3].0, "session.baseline");
}

fn template_change(runner_module: &str) -> (AlfonsoCoreStore, RunnerHeadBinding, Value) {
    let (store, mut binding) = setup();
    binding.runner_module = runner_module.into();
    binding.plan["senders"] = json!([{"module":"aft"}]);
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store.mark_runner_head_adopted("head", "old", 1).unwrap();
    let mut next = binding.plan.clone();
    let catalog: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/aft-notice-templates-v1/head.catalog.json"
    ))
    .unwrap();
    next["senders"][0]["templates"] = catalog["notice_templates"].clone();
    (store, binding, next)
}

fn pending_template_refresh(generation: u64) -> Result<Value, ErrorBody> {
    let mut reply = pending(generation)?;
    reply["baseline"]["pending"]["policy"] = json!("notes_until_rebuild");
    Ok(reply)
}

pub fn pending(generation: u64) -> Result<Value, ErrorBody> {
    Ok(json!({"state":"ready", "baseline":{
        "items":[], "tool_names":["a","b"], "accepted_generation":generation, "applied_generation":0,
        "pending":{"generation":generation, "policy":"on_prefix_rebuild"},
        "rungs":{"tools":["immediately","on_prefix_rebuild"],"system_text":["immediately","on_prefix_rebuild"]},
    }}))
}

struct NotesRunner {
    runner: Runner,
    text: Mutex<String>,
    /// The item's `system_text.rich_ui` stamp; null serves none.
    stamp: Mutex<Value>,
    fetches: std::sync::atomic::AtomicUsize,
    fail: std::sync::atomic::AtomicBool,
    failure: Mutex<ErrorBody>,
}

#[async_trait]
impl RunnerHeadPort for NotesRunner {
    fn declares_plan_notes(&self) -> bool {
        true
    }
    fn declares_refresh_relaunch(&self) -> bool {
        self.runner.refresh_relaunch
    }
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.runner.call(method, params).await
    }
    async fn fetch_system_text(
        &self,
        _: &Value,
        _: &Value,
        digest_only: bool,
    ) -> Result<Value, ErrorBody> {
        self.fetches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(self.failure.lock().unwrap().clone());
        }
        let text = self.text.lock().unwrap().clone();
        let stamp = self.stamp.lock().unwrap().clone();
        // Like a real provider's catalog digest, it covers the stamp too.
        let mut reply = json!({"catalog_digest":crate::persona::revision::sha256_hex_bytes(
            format!("{text}{stamp}").as_bytes()
        )});
        if !digest_only {
            reply["system_text"] = json!({"text":text});
            if !stamp.is_null() {
                reply["system_text"]["rich_ui"] = stamp;
            }
        }
        Ok(reply)
    }
}

fn notes_runner(replies: Vec<Result<Value, ErrorBody>>) -> NotesRunner {
    NotesRunner {
        runner: runner(replies),
        text: Mutex::new("Keep this paragraph.\n\nOld paragraph.".into()),
        stamp: Mutex::new(Value::Null),
        fetches: Default::default(),
        fail: Default::default(),
        failure: Mutex::new(ErrorBody::new(
            "unavailable",
            "Test provider is unavailable.",
        )),
    }
}

/// The runner stamps replies with the rich-UI stamp it fetched when it last
/// applied a plan. A provider that changes only the stamp must still produce a
/// change, or live heads keep stamping replies with the old catalog digest.
/// The instructions read the same, so no note is written.
#[tokio::test]
async fn plan_notes_stamp_only_change_is_a_change_without_a_note() {
    let (_store, binding) = setup();
    let runner = notes_runner(vec![]);
    let old = json!({"dialect":"1.0","catalog_digest":"beb0904e"});
    *runner.stamp.lock().unwrap() = old.clone();
    let first = plan_notes::prepare(
        &runner,
        &binding.plan,
        &Value::Null,
        &Value::Null,
        &BTreeSet::new(),
    )
    .await
    .unwrap();
    assert_eq!(first.items[0]["rich_ui"], old);
    let state = json!({"system_text": first.items, "applied_system_text": first.items});

    let unchanged = plan_notes::prepare(
        &runner,
        &binding.plan,
        &state["applied_system_text"],
        &state["system_text"],
        &BTreeSet::new(),
    )
    .await
    .unwrap();
    assert!(!unchanged.changed);

    *runner.stamp.lock().unwrap() = json!({"dialect":"1.0","catalog_digest":"4e256f56"});
    let restamped = plan_notes::prepare(
        &runner,
        &binding.plan,
        &state["applied_system_text"],
        &state["system_text"],
        &BTreeSet::new(),
    )
    .await
    .unwrap();
    assert!(
        restamped.changed,
        "a stamp-only change must reach the runner"
    );
    assert_eq!(
        restamped.note, None,
        "the text is unchanged, so there is no note"
    );
    assert_eq!(restamped.items[0]["sha256"], first.items[0]["sha256"]);

    // An entry stored before core kept the stamp has no `rich_ui` key. Core
    // fetches it again rather than trusting the unchanged catalog digest, and
    // a stamped item then counts as changed.
    let mut untracked = state.clone();
    for list in ["system_text", "applied_system_text"] {
        untracked[list][0]
            .as_object_mut()
            .unwrap()
            .remove("rich_ui");
        untracked[list][0]["catalog_digest"] = restamped.items[0]["catalog_digest"].clone();
    }
    let before = runner.fetches.load(std::sync::atomic::Ordering::Relaxed);
    let refetched = plan_notes::prepare(
        &runner,
        &binding.plan,
        &untracked["applied_system_text"],
        &untracked["system_text"],
        &BTreeSet::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        runner.fetches.load(std::sync::atomic::Ordering::Relaxed) - before,
        2,
        "digest check plus one full fetch"
    );
    assert!(refetched.changed);
    assert_eq!(refetched.note, None);
}

#[tokio::test]
async fn plan_notes_sender_only_refresh_is_immediate_when_text_fetch_fails() {
    for member in ["senders", "readers"] {
        let (store, binding) = setup();
        let runner = notes_runner(vec![accepted(1, Policy::Immediately)]);
        runner
            .fail
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let mut next = binding.plan.clone();
        next[member] = if member == "senders" {
            json!([{"module":"aft", "idle_start":true}])
        } else {
            json!(["occipital"])
        };
        let outcome = refresh(
            &store,
            &binding,
            &runner,
            &next,
            Some(Policy::OnPrefixRebuild),
            false,
            2,
        )
        .await
        .unwrap();
        assert_eq!(outcome.action, RefreshAction::Sent);
        assert_eq!(outcome.status["policy"], "immediately");
        assert_eq!(runner.fetches.load(std::sync::atomic::Ordering::Relaxed), 1);
        let calls = runner.runner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "session.refresh");
        assert_eq!(calls[0].1["policy"], "immediately");
        assert_eq!(calls[0].1["plan"], next);
        assert!(calls[0].1.get("system_note").is_none());
        assert_eq!(
            outcome.status["system_text_fetch_error"],
            json!({
                "provider":binding.plan["system_text_items"][0]["provider"],
                "code":"unavailable", "message":"Test provider is unavailable.",
            })
        );
    }
}

#[tokio::test]
async fn plan_notes_text_failure_stays_deferred_past_six_hours() {
    let (store, binding) = setup();
    let runner = notes_runner(vec![accepted(1, Policy::NotesUntilRebuild)]);
    runner
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let next = plan("changed-system", &["a", "b"]);
    for now in [2, 3, 3 + SIX_HOURS_MS] {
        let outcome = refresh(&store, &binding, &runner, &next, None, false, now)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Unchanged);
        assert_eq!(outcome.status["unapplied_since_ms"], 2);
        assert!(runner.runner.calls.lock().unwrap().is_empty());
    }
    runner
        .fail
        .store(false, std::sync::atomic::Ordering::Relaxed);
    let outcome = refresh(
        &store,
        &binding,
        &runner,
        &next,
        None,
        false,
        4 + SIX_HOURS_MS,
    )
    .await
    .unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    assert_eq!(outcome.status["unapplied_since_ms"], 2);
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].1["policy"], "notes_until_rebuild");
}

#[tokio::test]
async fn plan_notes_fetch_warning_repeats_only_when_provider_or_error_changes() {
    #[derive(Clone)]
    struct WarnLog(std::sync::Arc<Mutex<Vec<String>>>);
    impl tracing::Subscriber for WarnLog {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            *metadata.level() == tracing::Level::WARN
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    use std::fmt::Write;
                    write!(self.0, " {}={value:?}", field.name()).unwrap();
                }
            }
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }
    let log = WarnLog(Default::default());
    let _guard = tracing::subscriber::set_default(log.clone());
    let (store, binding) = setup();
    let runner = notes_runner(vec![]);
    runner
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let mut next = plan("changed-system", &["a", "b"]);
    for pass in 0..6 {
        match pass {
            2 => runner.failure.lock().unwrap().message = "a different message".into(),
            3 => runner.failure.lock().unwrap().code = "different_code".into(),
            4 => next["system_text_items"][0]["provider"] = json!("other-provider"),
            _ => {}
        }
        refresh(&store, &binding, &runner, &next, None, false, 2 + pass)
            .await
            .unwrap();
    }
    let log = log.0.lock().unwrap();
    assert_eq!(log.len(), 4, "{log:?}");
    let log = log.join("\n");
    assert!(log.contains("Test provider is unavailable."));
    assert!(log.contains("a different message"));
    assert!(log.contains("different_code"));
    assert!(log.contains("other-provider"));
}

async fn bootstrap_notes(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    runner: &NotesRunner,
) {
    let outcome = refresh(store, binding, runner, &binding.plan, None, false, 1)
        .await
        .unwrap();
    assert_eq!(outcome.action, RefreshAction::Unchanged);
    assert!(runner.runner.calls.lock().unwrap().is_empty());
    assert!(outcome.status.get("system_note").is_none());
    assert!(outcome.status["applied_system_text"][0]["sha256"].is_string());
    eprintln!(
        "Extra system-text fetch time per composition: {} us",
        outcome.status["system_text_fetch_micros"]
    );
}

#[tokio::test]
async fn plan_notes_existing_voice_sender_yield_waits_for_natural_rebuild() {
    use cortexkit_role_llm_runner::{capabilities as groups, plan_notes::PlanNotesRefreshRequest};

    let (store, mut binding) = setup();
    binding.plan["senders"] = json!([
        {"module":"core","yields":true},
        {"module":"colliculus","idle_start":true},
    ]);
    binding.plan["fork_callers"] = json!(["colliculus"]);
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    let runner = notes_runner(vec![accepted(1, Policy::NotesUntilRebuild)]);
    bootstrap_notes(&store, &binding, &runner).await;

    let mut next = binding.plan.clone();
    next["senders"][1]["yields"] = json!(true);
    assert_ne!(
        PreparedPlan::content_key(&binding.plan).unwrap(),
        PreparedPlan::content_key(&next).unwrap()
    );
    let outcome = refresh(&store, &binding, &runner, &next, None, false, 2)
        .await
        .unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    assert_eq!(outcome.status["policy"], "notes_until_rebuild");
    assert!(outcome.status["urgency_cause"].is_null());
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "session.refresh");
    assert_eq!(calls[0].1["plan"], next);
    assert_eq!(calls[0].1["policy"], "notes_until_rebuild");
    assert!(calls[0].1.get("system_note").is_none());
    let request: PlanNotesRefreshRequest = serde_json::from_value(calls[0].1.clone()).unwrap();
    request.check(&[groups::PLAN_NOTES], false).unwrap();
}

#[tokio::test]
async fn plan_notes_tools_only_change_has_no_system_note_and_uses_digest_probe() {
    let (store, binding) = setup();
    let runner = notes_runner(vec![accepted(1, Policy::NotesUntilRebuild)]);
    bootstrap_notes(&store, &binding, &runner).await;
    let new = plan("old", &["a"]);
    refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .unwrap();
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls[0].1["policy"], "notes_until_rebuild");
    assert!(calls[0].1.get("system_note").is_none());
    assert_eq!(runner.fetches.load(std::sync::atomic::Ordering::Relaxed), 3);
}

/// A session older than core's retained text has an applied text only the
/// runner holds. The runner then sees a change core cannot, and refuses the
/// note-less request; core resends once with a note and saves it.
#[tokio::test]
async fn plan_notes_runner_seen_change_is_resent_once_with_a_note() {
    let (store, binding) = setup();
    let refusal = ErrorBody::new(
        "invalid_params",
        "invalid or unsupported parameter system_note",
    )
    .with_detail(json!({"field": "system_note"}));
    let runner = notes_runner(vec![Err(refusal), accepted(1, Policy::NotesUntilRebuild)]);
    bootstrap_notes(&store, &binding, &runner).await;
    let outcome = refresh(
        &store,
        &binding,
        &runner,
        &plan("old", &["a"]),
        None,
        false,
        2,
    )
    .await
    .unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "exactly one resend");
    assert!(calls[0].1.get("system_note").is_none());
    assert_eq!(calls[1].1["system_note"], "Your system instructions changed since this session started. The new version applies in full at your next context rebuild.");
    assert_eq!(calls[1].1["generation"], calls[0].1["generation"]);
    assert_eq!(outcome.status["outcome"], "accepted");
    assert_eq!(outcome.status["system_note"], calls[1].1["system_note"]);
}

#[tokio::test]
async fn plan_notes_legacy_truncated_snapshot_lets_the_runner_detect_change() {
    let (store, binding) = setup();
    let before = "é".repeat(32_769);
    let snapshot = json!([{
        "item":binding.plan["system_text_items"][0],
        "sha256":crate::persona::revision::sha256_hex_bytes(before.as_bytes()),
        "rich_ui":null,
    }]);
    let before = head_for(&store, &binding).unwrap().state;
    let mut next = before.clone();
    let text = prepare_text(&snapshot).unwrap();
    next.applied_system_text = text.snapshot();
    assert!(store
        .record_typed_runner_head_state(&binding, &before, &next, Some(&text), 1)
        .unwrap());
    let refusal = ErrorBody::new("invalid_params", "missing system note")
        .with_detail(json!({"field":"system_note"}));
    let runner = notes_runner(vec![Err(refusal), accepted(1, Policy::NotesUntilRebuild)]);
    let outcome = refresh(&store, &binding, &runner, &binding.plan, None, false, 2).await;
    let calls = runner.runner.calls.lock().unwrap();
    assert!(
        calls[0].1.get("system_note").is_none(),
        "do not guess when the applied text is unknown"
    );
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].1["system_note"], plan_notes::UNSEEN_CHANGE_NOTE);
    assert_eq!(outcome.unwrap().action, RefreshAction::Sent);
}

#[tokio::test]
async fn plan_notes_optional_text_drop_and_return_compares_to_applied_generation() {
    for drop_was_applied in [false, true] {
        let (store, mut binding) = setup();
        binding.plan["system_text_items"][0]["optional"] = json!(true);
        binding.plan_identity = crate::fetch_plan::plan::plan_identity(&binding.plan).unwrap();
        store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        store
            .mark_runner_head_adopted("head", &binding.plan_identity, 1)
            .unwrap();
        let baseline = if drop_was_applied {
            baseline_reply(1, 1, None)
        } else {
            baseline_reply(1, 0, Some(1))
        };
        let runner = notes_runner(vec![
            accepted(1, Policy::NotesUntilRebuild),
            baseline,
            accepted(2, Policy::NotesUntilRebuild),
        ]);
        bootstrap_notes(&store, &binding, &runner).await;
        use std::sync::atomic::Ordering::Relaxed;
        runner.fail.store(true, Relaxed);
        let dropped = refresh(&store, &binding, &runner, &binding.plan, None, false, 2)
            .await
            .unwrap();
        assert_eq!(dropped.action, RefreshAction::Sent);
        assert!(dropped.status["system_note"]
            .as_str()
            .unwrap()
            .contains("This part no longer applies:\n\nKeep this paragraph."));

        runner.fail.store(false, Relaxed);
        let returned = refresh(&store, &binding, &runner, &binding.plan, None, false, 3)
            .await
            .unwrap();
        assert_eq!(returned.action, RefreshAction::Sent);
        let calls = runner.runner.calls.lock().unwrap();
        let request: cortexkit_role_llm_runner::plan_notes::PlanNotesRefreshRequest =
            serde_json::from_value(calls[2].1.clone()).unwrap();
        request
            .check(&["session_change", "plan_notes"], drop_was_applied)
            .unwrap();
        if drop_was_applied {
            assert!(request.system_note.unwrap().contains("Old paragraph."));
        }
    }
}

#[tokio::test]
async fn plan_notes_system_text_change_sends_exact_changed_paragraph() {
    let (store, binding) = setup();
    let runner = notes_runner(vec![accepted(1, Policy::NotesUntilRebuild)]);
    bootstrap_notes(&store, &binding, &runner).await;
    *runner.text.lock().unwrap() =
        "Keep this paragraph.\n\nNew paragraph, verbatim.\nKeep this line too.".into();
    let outcome = refresh(&store, &binding, &runner, &binding.plan, None, false, 2)
        .await
        .unwrap();
    assert_eq!(
        outcome.action,
        RefreshAction::Sent,
        "same-reference text drift must still refresh"
    );
    let calls = runner.runner.calls.lock().unwrap();
    // The replaced paragraph is named too, so the model drops its old wording.
    assert_eq!(calls[0].1["system_note"], "Your system instructions changed. The changed part now reads:\n\nNew paragraph, verbatim.\nKeep this line too.\n\nThis part no longer applies:\n\nOld paragraph.\n\nFollow the updated instructions from now on.");
    let request: cortexkit_role_llm_runner::plan_notes::PlanNotesRefreshRequest =
        serde_json::from_value(calls[0].1.clone()).unwrap();
    request
        .check(&["session_change", "plan_notes"], true)
        .unwrap();
}

#[tokio::test]
async fn plan_notes_oversized_change_sends_short_note_and_caps_retained_text() {
    for size in [8192, 65537] {
        let (store, binding) = setup();
        let runner = notes_runner(vec![accepted(1, Policy::NotesUntilRebuild)]);
        bootstrap_notes(&store, &binding, &runner).await;
        *runner.text.lock().unwrap() = "é".repeat(size / 2 + 1);
        let outcome = refresh(&store, &binding, &runner, &binding.plan, None, false, 2)
            .await
            .unwrap();
        assert_eq!(runner.runner.calls.lock().unwrap()[0].1["system_note"], "Your system instructions changed. The update is too long to show here, so it applies in full at your next context rebuild.");
        assert_eq!(
            outcome.status["system_text"][0].get("text").is_none(),
            size > 65536
        );
        assert!(outcome.status["system_text"][0]["sha256"].is_string());
    }
}

#[tokio::test]
async fn plan_notes_failure_is_not_a_diff_and_retries_next_composition() {
    let (store, binding) = setup();
    let runner = notes_runner(vec![accepted(1, Policy::NotesUntilRebuild)]);
    bootstrap_notes(&store, &binding, &runner).await;
    let before = typed_state(&store, "head");
    *runner.text.lock().unwrap() = "New paragraph.".into();
    runner
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    refresh(&store, &binding, &runner, &binding.plan, None, false, 2)
        .await
        .unwrap();
    let failed = typed_state(&store, "head");
    assert_eq!(failed["applied_system_text"], before["applied_system_text"]);
    assert_eq!(failed["system_text"], before["system_text"]);
    assert_eq!(failed["generation"], before["generation"]);
    assert_eq!(failed["system_text_fetch_failed"], true);
    runner
        .fail
        .store(false, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        refresh(&store, &binding, &runner, &binding.plan, None, false, 3)
            .await
            .unwrap()
            .action,
        RefreshAction::Sent
    );
}

#[tokio::test]
async fn plan_notes_immediate_fetch_failure_bootstraps_after_apply_without_a_note() {
    let (store, binding) = setup();
    let mut applied = pending(1).unwrap();
    applied["baseline"]["applied_generation"] = json!(1);
    applied["baseline"]["pending"] = Value::Null;
    let runner = notes_runner(vec![accepted(1, Policy::Immediately), Ok(applied)]);
    bootstrap_notes(&store, &binding, &runner).await;
    runner
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let new = plan("new-system", &["a", "b"]);
    let outcome = refresh(
        &store,
        &binding,
        &runner,
        &new,
        Some(Policy::Immediately),
        false,
        2,
    )
    .await
    .unwrap();
    assert_eq!(outcome.status["outcome"], "accepted");
    assert_eq!(outcome.status["system_text_unavailable"], true);
    assert!(outcome.status["system_text"].is_null());
    {
        let calls = runner.runner.calls.lock().unwrap();
        assert_eq!(calls[0].1["policy"], "immediately");
        assert!(calls[0].1.get("system_note").is_none());
    }
    runner
        .fail
        .store(false, std::sync::atomic::Ordering::Relaxed);
    *runner.text.lock().unwrap() = "New instructions already applied.".into();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let outcome = refresh(&store, &binding, &runner, &new, None, false, 3)
        .await
        .unwrap();
    assert_eq!(outcome.action, RefreshAction::Unchanged);
    assert_eq!(
        outcome.status["applied_system_text"][0]["text"],
        "New instructions already applied."
    );
    assert!(outcome.status.get("system_note").is_none());
    assert_eq!(runner.runner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn plan_notes_pending_refresh_stays_deferred_past_six_hours() {
    let (store, binding) = setup();
    let baseline =
        crate::broca_plan_notes_samples::result(crate::broca_plan_notes_samples::PENDING);
    let runner = notes_runner(vec![accepted(1, Policy::NotesUntilRebuild), Ok(baseline)]);
    bootstrap_notes(&store, &binding, &runner).await;
    let new = plan("old", &["a"]);
    refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .unwrap();
    let outcome = reconcile(&store, &binding, &runner, SIX_HOURS_MS + 3)
        .await
        .unwrap();
    assert_eq!(outcome.status["policy"], "notes_until_rebuild");
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].0, "session.baseline");
}

#[tokio::test]
async fn runner_without_plan_notes_still_defers_removals_to_prefix_rebuild() {
    let (store, binding) = setup();
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh(
        &store,
        &binding,
        &runner,
        &plan("old", &["a"]),
        None,
        false,
        2,
    )
    .await
    .unwrap();
    let calls = runner.calls.lock().unwrap();
    assert_eq!(calls[0].1["policy"], "on_prefix_rebuild");
    assert!(calls[0].1.get("system_note").is_none());
}

#[tokio::test]
async fn plan_notes_never_sends_opt_in_policy_to_an_undeclaring_runner() {
    let (store, binding) = setup();
    let runner = runner(vec![baseline_reply(0, 0, None)]);
    let saved = PreparedPlan::new(&binding.plan_identity, &binding.plan).unwrap();
    reserve_test(
        &store,
        &binding,
        &saved,
        JournalEntry {
            request: Some(SavedRequest::default()),
            policy: Some(Policy::NotesUntilRebuild),
            ..JournalEntry::default()
        },
        None,
        None,
        2,
    );
    let outcome = reconcile(&store, &binding, &runner, 3).await.unwrap();
    assert_eq!(outcome.action, RefreshAction::Reconciled);
    assert_eq!(
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.0.as_str())
            .collect::<Vec<_>>(),
        ["session.baseline"]
    );
    assert_eq!(
        store
            .typed_runner_head_journal("head", 1)
            .unwrap()
            .unwrap()
            .outcome,
        // The baseline shows that the runner never accepted it.
        Some(Outcome::Superseded)
    );
}

#[tokio::test]
async fn plan_notes_applied_generation_retires_text_and_pending_count() {
    let (store, binding) = setup();
    let mut applied = pending(1).unwrap();
    applied["baseline"]["applied_generation"] = json!(1);
    applied["baseline"]["pending"] = Value::Null;
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        Ok(applied),
        accepted(2, Policy::NotesUntilRebuild),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    *runner.text.lock().unwrap() = "New paragraph.".into();
    let outcome = refresh(&store, &binding, &runner, &binding.plan, None, false, 2)
        .await
        .unwrap();
    assert_eq!(pending_plan_changes(&outcome.status), (1, Some(2)));
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let outcome = refresh(
        &store,
        &binding,
        &runner,
        &plan("old", &["a"]),
        None,
        false,
        3,
    )
    .await
    .unwrap();
    assert_eq!(pending_plan_changes(&outcome.status), (1, Some(3)));
    let calls = runner.runner.calls.lock().unwrap();
    assert!(calls[2].1.get("system_note").is_none());
}

#[test]
fn pending_count_includes_unknown_and_accepted_but_not_refused_or_applied() {
    let state = json!({"baseline":{"applied_generation":2}, "generation":6, "outcome":"unknown", "requested_at_ms":60,
        "history":[{"generation":1,"outcome":"accepted","requested_at_ms":10}, {"generation":3,"outcome":"accepted","requested_at_ms":30}, {"generation":4,"outcome":"refused","requested_at_ms":40}, {"generation":5,"outcome":"unknown","requested_at_ms":50}]});
    assert_eq!(pending_plan_changes(&state), (3, Some(30)));
}

#[tokio::test]
async fn flush_skips_refresh_when_baseline_has_already_applied_the_plan() {
    let (store, binding) = setup();
    let mut applied = pending(1).unwrap();
    applied["baseline"]["applied_generation"] = json!(1);
    applied["baseline"]["pending"] = Value::Null;
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild), Ok(applied)]);
    let plan = plan("old", &["a"]);
    refresh(&store, &binding, &runner, &plan, None, false, 2)
        .await
        .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let outcome = flush_current(&store, &binding, &runner, 3).await.unwrap();
    assert_eq!(outcome.action, RefreshAction::Unchanged);
    assert_eq!(pending_plan_changes(&outcome.status).0, 0);
    assert_eq!(runner.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn flush_repeats_unknown_request_before_forcing_the_current_plan() {
    let (store, binding) = setup();
    let mut unaccepted = pending(0).unwrap();
    unaccepted["baseline"]["pending"] = Value::Null;
    let runner = runner(vec![
        Err(ErrorBody::new(
            "runner_head_outcome_unknown",
            "Test refresh reply was lost.",
        )),
        Ok(unaccepted),
        accepted(1, Policy::OnPrefixRebuild),
        accepted(2, Policy::Immediately),
    ]);
    let new = plan("old", &["a"]);
    refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .unwrap_err();
    let outcome = flush_current(&store, &binding, &runner, 3).await.unwrap();
    assert_eq!(outcome.status["policy"], "immediately");
    let calls = runner.calls.lock().unwrap();
    assert_eq!(
        calls[0].1, calls[2].1,
        "uncertain generations must repeat byte-for-byte"
    );
    assert_eq!(calls[3].1["generation"], 2);
    assert_eq!(calls[3].1["plan"], new);
}

fn with_magic_context(mut plan: Value) -> Value {
    plan["tool_items"].as_array_mut().unwrap().push(json!({
        "provider":"magic-context", "preset":"head", "params":{}
    }));
    plan["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "provider":"magic-context", "tools":[{"name":"search", "capabilities":[]}]
        }));
    plan["composition_digest"] = json!("with-magic-context");
    plan
}

fn accepted_pending_five(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    plan: &Value,
) -> RunnerHeadBinding {
    let plan =
        PreparedPlan::new(&crate::fetch_plan::plan::plan_identity(plan).unwrap(), plan).unwrap();
    assert_eq!(
        reserve_test(
            store,
            binding,
            &plan,
            JournalEntry {
                request: Some(SavedRequest::default()),
                policy: Some(Policy::OnPrefixRebuild),
                requested_at_ms: Some(2),
                ..JournalEntry::default()
            },
            None,
            Some(4),
            2
        ),
        5
    );
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            binding,
            5,
            Acknowledgement {
                outcome: Outcome::Accepted,
                reply: None,
                refused_runner_capabilities: None,
                accepted_plan: Some(&plan),
                head_change: None,
            },
            2
        )
        .unwrap());
    store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap()
}

fn unapplied_five() -> Result<Value, ErrorBody> {
    let mut baseline = pending(5).unwrap();
    baseline["baseline"]["applied_generation"] = json!(4);
    Ok(baseline)
}

#[tokio::test]
async fn watcher_new_provider_supersedes_accepted_but_unapplied_generation_five() {
    let (store, binding) = setup();
    let binding = accepted_pending_five(&store, &binding, &binding.plan);
    let new = with_magic_context(binding.plan.clone());
    let runner = runner(vec![unapplied_five(), accepted(6, Policy::OnPrefixRebuild)]);
    // The watcher supplies no policy override after composing the current providers.
    let result = refresh(&store, &binding, &runner, &new, None, false, 3).await;
    let line = watcher_pass_line("head", &result);
    let outcome = result.unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    assert_eq!(outcome.status["history"][0]["generation"], 5);
    assert_eq!(
        runner.calls.lock().unwrap().as_slice(),
        &[
            ("session.baseline".into(), json!({})),
            (
                "session.refresh".into(),
                json!({"plan":new, "policy":"on_prefix_rebuild", "generation":6})
            ),
        ]
    );
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        new
    );
    assert_eq!(line.lines().count(), 1);
    assert!(line.contains(
        "agent_id=\"head\" refresh_attempted=true provider_plan_recomposed=true action=sent"
    ));
    assert!(line.contains("runner_head_generation=6 policy=\"on_prefix_rebuild\""));
    assert!(line.contains("baseline_accepted_generation=5 baseline_applied_generation=4"));
}

#[tokio::test]
async fn refresh_retains_a_pending_plan_that_applies_before_its_successor_is_accepted() {
    let (store, binding) = setup();
    let first = plan("first", &["a", "b", "c"]);
    let successor = plan("successor", &["a", "b", "c", "d"]);
    let runner = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        pending(1),
        accepted(2, Policy::OnPrefixRebuild),
        baseline_reply(2, 1, Some(2)),
    ]);
    refresh(&store, &binding, &runner, &first, None, false, 2)
        .await
        .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    refresh(&store, &binding, &runner, &successor, None, false, 3)
        .await
        .unwrap();
    assert_eq!(
        stored_plan(&store, "head", 1),
        Some(first.clone()),
        "an acknowledgement is not a baseline"
    );

    let binding = store.runner_head_binding("head").unwrap().unwrap();
    reconcile(&store, &binding, &runner, 4).await.unwrap();
    let state = typed_state(&store, "head");
    assert_eq!(state["applied_generation"], 1);
    assert_eq!(state["applied_plan"], first);
    assert_eq!(stored_plan(&store, "head", 0), None);
    assert_eq!(stored_plan(&store, "head", 1), Some(first));
    assert_eq!(stored_plan(&store, "head", 2), Some(successor));
}

#[tokio::test]
async fn watcher_unchanged_pending_provider_plan_does_not_resend_or_force_application() {
    let (store, binding) = setup();
    let new = with_magic_context(binding.plan.clone());
    let binding = accepted_pending_five(&store, &binding, &new);
    let runner = runner(vec![unapplied_five()]);
    let result = refresh(&store, &binding, &runner, &new, None, false, 3).await;
    let line = watcher_pass_line("head", &result);
    let outcome = result.unwrap();
    assert_eq!(outcome.action, RefreshAction::Unchanged);
    assert_eq!(outcome.status["generation"], 5);
    assert_eq!(outcome.status["policy"], "on_prefix_rebuild");
    assert_eq!(
        runner.calls.lock().unwrap().as_slice(),
        &[("session.baseline".into(), json!({}))]
    );
    assert!(line.contains(
        "refresh_attempted=true provider_plan_recomposed=true action=skipped reason=unchanged_plan"
    ));
    assert!(line.contains("runner_head_generation=5 recorded_policy=\"on_prefix_rebuild\""));
    assert!(line.contains("baseline_accepted_generation=5 baseline_applied_generation=4"));
}

#[tokio::test]
async fn operator_can_force_unchanged_pending_provider_plan_immediately() {
    let (store, binding) = setup();
    let new = with_magic_context(binding.plan.clone());
    let binding = accepted_pending_five(&store, &binding, &new);
    let runner = runner(vec![unapplied_five(), accepted(6, Policy::Immediately)]);
    let outcome = refresh(
        &store,
        &binding,
        &runner,
        &new,
        Some(Policy::Immediately),
        false,
        3,
    )
    .await
    .unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    assert_eq!(
        runner.calls.lock().unwrap()[1],
        (
            "session.refresh".into(),
            json!({"plan":new, "policy":"immediately", "generation":6})
        )
    );
}

#[tokio::test]
async fn successor_addition_keeps_unapplied_immediate_policy() {
    let scratch = prefrontal_core_store::ScratchDir::new("head-archived-urgent");
    let sql = scratch.path().join("core.sqlite");
    let (store, binding) = setup_with_scratch(scratch);
    let mut immediate_baseline = pending(1).unwrap();
    immediate_baseline["baseline"]["pending"]["policy"] = json!("immediately");
    let mut applied = pending(3).unwrap();
    applied["baseline"]["applied_generation"] = json!(3);
    applied["baseline"]["pending"] = Value::Null;
    let runner = runner(vec![
        accepted(1, Policy::Immediately),
        Ok(immediate_baseline),
        accepted(2, Policy::Immediately),
        pending(2),
        accepted(3, Policy::Immediately),
        Ok(applied),
        accepted(4, Policy::OnPrefixRebuild),
    ]);
    refresh(
        &store,
        &binding,
        &runner,
        &binding.plan,
        Some(Policy::Immediately),
        false,
        2,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let new = plan("old", &["a", "b", "c"]);
    let outcome = refresh(&store, &binding, &runner, &new, None, false, 3)
        .await
        .unwrap();
    assert_eq!(outcome.status["policy"], "immediately");
    assert_eq!(runner.calls.lock().unwrap()[2].1["policy"], "immediately");
    assert_eq!(outcome.status["urgency_cause"], "inherited_immediate");

    // Older core versions could already have weakened the latest generation.
    // Its accepted history must still preserve the unapplied immediate request.
    rusqlite::Connection::open(sql)
        .unwrap()
        .execute(
            "UPDATE runner_head_journal SET policy='on_prefix_rebuild', immediate=0,
          effects_json=json_set(effects_json,'$.reply.pending.policy','on_prefix_rebuild')
          WHERE agent_id='head' AND generation=2",
            [],
        )
        .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let newer = plan("old", &["a", "b", "c", "d"]);
    let outcome = refresh(&store, &binding, &runner, &newer, None, false, 4)
        .await
        .unwrap();
    assert_eq!(outcome.status["policy"], "immediately");

    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let newest = plan("old", &["a", "b", "c", "d", "e"]);
    let outcome = refresh(&store, &binding, &runner, &newest, None, false, 5)
        .await
        .unwrap();
    assert_eq!(outcome.status["policy"], "on_prefix_rebuild");
}

#[tokio::test]
async fn watcher_removed_pending_provider_supersedes_on_prefix_rebuild() {
    let (store, binding) = setup();
    let pending_plan = with_magic_context(binding.plan.clone());
    let pending_binding = accepted_pending_five(&store, &binding, &pending_plan);
    let runner = runner(vec![unapplied_five(), accepted(6, Policy::OnPrefixRebuild)]);
    let result = refresh(
        &store,
        &pending_binding,
        &runner,
        &binding.plan,
        None,
        false,
        3,
    )
    .await;
    let line = watcher_pass_line("head", &result);
    assert_eq!(result.unwrap().action, RefreshAction::Sent);
    assert_eq!(
        runner.calls.lock().unwrap()[1],
        (
            "session.refresh".into(),
            json!({"plan":binding.plan, "policy":"on_prefix_rebuild", "generation":6})
        )
    );
    assert!(line.contains("action=sent"));
    assert!(line.contains("runner_head_generation=6 policy=\"on_prefix_rebuild\""));
}

#[test]
fn watcher_error_log_has_failure_reason_and_stays_on_one_line() {
    let line = watcher_pass_line(
        "head\nother",
        &Err(ErrorBody::new(
            "runner_head_scope_mismatch",
            "the head\nhas moved",
        )),
    );
    assert_eq!(line.lines().count(), 1);
    assert!(line.contains("agent_id=\"head\\nother\" refresh_attempted=true action=failed"));
    assert!(line.contains("reason=\"runner_head_scope_mismatch\""));
    assert!(line.contains("error=\"the head\\nhas moved\""));
}

#[tokio::test]
async fn digest_unchanged_sends_nothing() {
    let (store, binding) = setup();
    let runner = runner(vec![]);
    refresh(&store, &binding, &runner, &binding.plan, None, false, 2)
        .await
        .unwrap();
    assert!(runner.calls.lock().unwrap().is_empty());
    assert_eq!(*runner.accepted_plans.lock().unwrap(), 0);
}

#[tokio::test]
async fn system_text_change_sends_on_prefix_rebuild() {
    let (store, binding) = setup();
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    let new = plan("new", &["a", "b"]);
    refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .unwrap();
    let calls = runner.calls.lock().unwrap();
    assert_eq!(
        calls.as_slice(),
        &[(
            "session.refresh".into(),
            json!({"plan":new, "policy":"on_prefix_rebuild", "generation":1})
        )]
    );
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(binding.plan, new);
    assert_eq!(binding.adopted_at_ms, Some(1));
    assert_eq!(*runner.accepted_plans.lock().unwrap(), 1);
}

#[tokio::test]
async fn catalog_params_migration_waits_for_a_natural_prefix_rebuild() {
    use crate::fetch_plan::plan::{jcs_digest, plan_identity};

    let (store, mut binding) = setup();
    binding.plan["tool_items"] = json!([
        {"provider":"basal","params":{"capabilities":["basal:codemode/v1"]}}
    ]);
    binding.plan["composition"]["providers"] = json!([
        {"provider":"basal","tools":[{"name":"codemode","capabilities":["basal:codemode/v1"]}]}
    ]);
    binding.plan["composition_digest"] = json!(jcs_digest(&binding.plan["composition"]).unwrap());
    binding.plan_identity = plan_identity(&binding.plan).unwrap();
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &binding.plan_identity, 1)
        .unwrap();

    let mut new = binding.plan.clone();
    new["tool_items"] = json!([
        {"provider":"basal","preset":"head","params":{}}
    ]);
    assert_ne!(plan_identity(&new).unwrap(), binding.plan_identity);
    assert_eq!(
        new["composition_digest"],
        binding.plan["composition_digest"]
    );
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild), pending(1)]);
    let outcome = refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .unwrap();
    assert_eq!(outcome.status["policy"], "on_prefix_rebuild");
    assert!(outcome.status["urgency_cause"].is_null());
    assert_eq!(outcome.status["applied_plan"], binding.plan);
    let pending_binding = store.runner_head_binding("head").unwrap().unwrap();
    let waiting = refresh(
        &store,
        &pending_binding,
        &runner,
        &new,
        None,
        false,
        2 + SIX_HOURS_MS - 1,
    )
    .await
    .unwrap();
    assert_eq!(waiting.status["policy"], "on_prefix_rebuild");
    assert_eq!(waiting.status["applied_plan"], binding.plan);
    let calls = runner.calls.lock().unwrap();
    assert_eq!(
        calls[0],
        (
            "session.refresh".into(),
            json!({"plan":new,"policy":"on_prefix_rebuild","generation":1})
        )
    );
    assert_eq!(calls[1].0, "session.baseline");
    assert_eq!(
        calls.len(),
        2,
        "the migration must not flush the prefix or force a second refresh"
    );
}

#[tokio::test]
async fn added_flow_tool_sends_on_prefix_rebuild() {
    let (store, binding) = setup();
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    let new = plan("old", &["a", "b", "flow"]);
    refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .unwrap();
    assert_eq!(
        runner.calls.lock().unwrap().as_slice(),
        &[(
            "session.refresh".into(),
            json!({"plan":new, "policy":"on_prefix_rebuild", "generation":1})
        )]
    );
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        new
    );
}

#[tokio::test]
async fn removed_tool_sends_on_prefix_rebuild() {
    let (store, binding) = setup();
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh(
        &store,
        &binding,
        &runner,
        &plan("old", &["a"]),
        None,
        false,
        2,
    )
    .await
    .unwrap();
    assert_eq!(
        runner.calls.lock().unwrap()[0].1["policy"],
        "on_prefix_rebuild"
    );
}

#[tokio::test]
async fn explicit_prefix_rebuild_defers_tool_removal() {
    let (store, binding) = setup();
    let new = plan("old", &["a"]);
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    let result = refresh(
        &store,
        &binding,
        &runner,
        &new,
        Some(Policy::OnPrefixRebuild),
        false,
        2,
    )
    .await
    .unwrap();
    assert_eq!(result.action, RefreshAction::Sent);
    assert_eq!(
        runner.calls.lock().unwrap().as_slice(),
        &[(
            "session.refresh".into(),
            json!({"plan":new, "policy":"on_prefix_rebuild", "generation":1})
        )]
    );
}

#[tokio::test]
async fn pending_removal_followed_by_addition_stays_on_prefix_rebuild() {
    let (store, binding) = setup();
    let runner = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        pending(1),
        accepted(2, Policy::OnPrefixRebuild),
    ]);
    let removed = plan("old", &["a"]);
    refresh(&store, &binding, &runner, &removed, None, false, 2)
        .await
        .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let added = plan("old", &["a", "c"]);
    let result = refresh(&store, &binding, &runner, &added, None, false, 3)
        .await
        .unwrap();
    assert_eq!(result.status["policy"], "on_prefix_rebuild");
    assert_eq!(result.status["unapplied_since_ms"], 2);
    assert_eq!(
        runner.calls.lock().unwrap().as_slice(),
        &[
            (
                "session.refresh".into(),
                json!({"plan":removed, "policy":"on_prefix_rebuild", "generation":1})
            ),
            ("session.baseline".into(), json!({})),
            (
                "session.refresh".into(),
                json!({"plan":added, "policy":"on_prefix_rebuild", "generation":2})
            ),
        ]
    );
}

#[tokio::test]
async fn explicit_immediate_overrides_pending_removal() {
    let (store, binding) = setup();
    let runner = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        pending(1),
        accepted(2, Policy::Immediately),
    ]);
    let removed = plan("old", &["a"]);
    refresh(&store, &binding, &runner, &removed, None, false, 2)
        .await
        .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let result = refresh(
        &store,
        &binding,
        &runner,
        &removed,
        Some(Policy::Immediately),
        false,
        3,
    )
    .await
    .unwrap();
    assert_eq!(result.action, RefreshAction::Sent);
    assert_eq!(result.status["policy"], "immediately");
    assert_eq!(
        runner.calls.lock().unwrap()[2],
        (
            "session.refresh".into(),
            json!({"plan":removed, "policy":"immediately", "generation":2})
        )
    );
}

#[tokio::test]
async fn relaunch_refresh_requires_removed_tools_but_not_added_tools() {
    for (names, policy, required) in [
        (vec!["a"], Policy::OnPrefixRebuild, true),
        (vec!["a", "b", "c"], Policy::OnPrefixRebuild, false),
    ] {
        let (store, binding) = setup();
        let mut runner = runner(vec![accepted(1, policy)]);
        runner.refresh_relaunch = true;
        let new = plan("old", &names);
        refresh(&store, &binding, &runner, &new, None, false, 2)
            .await
            .unwrap();
        assert_eq!(
            runner.calls.lock().unwrap().as_slice(),
            &[(
                "session.refresh".into(),
                json!({
                    "plan":new, "policy":policy, "generation":1, "required":required,
                })
            )],
        );
        assert_eq!(typed_state(&store, "head")["required"], required);
    }
}

#[tokio::test]
async fn successor_addition_carries_required_until_the_restriction_is_applied() {
    let (store, binding) = setup();
    let mut first = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    first.refresh_relaunch = true;
    refresh(
        &store,
        &binding,
        &first,
        &plan("old", &["a"]),
        None,
        false,
        2,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let mut successor = runner(vec![pending(1), accepted(2, Policy::OnPrefixRebuild)]);
    successor.refresh_relaunch = true;
    refresh(
        &store,
        &binding,
        &successor,
        &plan("old", &["a", "c"]),
        None,
        false,
        3,
    )
    .await
    .unwrap();
    assert_eq!(successor.calls.lock().unwrap()[1].1["required"], true);
    let state = typed_state(&store, "head");
    assert_eq!(state["required_generation"], 1);

    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let mut applied = pending(2).unwrap();
    applied["baseline"]["applied_generation"] = json!(1);
    // Applying the removal clears the required marker; the successor addition
    // keeps its own deferred policy until the runner acknowledges it.
    let mut expanded = runner(vec![Ok(applied), accepted(3, Policy::OnPrefixRebuild)]);
    expanded.refresh_relaunch = true;
    refresh(
        &store,
        &binding,
        &expanded,
        &plan("old", &["a", "c", "d"]),
        None,
        false,
        4,
    )
    .await
    .unwrap();
    assert_eq!(expanded.calls.lock().unwrap()[1].1["required"], false);
    assert!(typed_state(&store, "head")["required_generation"].is_null());
}

#[tokio::test]
async fn generation_stale_is_recorded_and_not_retried_even_if_required_would_change() {
    let (store, binding) = setup();
    let new = plan("old", &["a"]);
    let mut first = runner(vec![Err(ErrorBody::new(
        "generation_stale",
        "required differs",
    ))]);
    first.refresh_relaunch = true;
    assert_eq!(
        refresh(&store, &binding, &first, &new, None, false, 2)
            .await
            .unwrap_err()
            .code,
        "generation_stale"
    );
    let state = typed_state(&store, "head");
    assert_eq!(state["outcome"], "refused");
    assert_eq!(state["reply"]["code"], "generation_stale");
    assert_eq!(state["required"], true);
    let retry = runner(vec![pending(1)]);
    let outcome = refresh(&store, &binding, &retry, &new, None, false, 3)
        .await
        .unwrap();
    assert_eq!(outcome.status["generation"], 1);
    assert_eq!(outcome.status["required"], true);
    assert_eq!(
        retry.calls.lock().unwrap().as_slice(),
        &[("session.baseline".into(), json!({}))]
    );
}

#[tokio::test]
async fn generation_stale_naming_the_accepted_generation_resends_above_it_in_the_same_pass() {
    // A session moved or restored from another computer carries generations
    // this computer's journal never reserved.
    let (store, binding) = setup();
    let new = plan("old", &["a"]);
    let mut stale = ErrorBody::new(
        "generation_stale",
        "generation 1 is below the accepted generation 320",
    );
    stale.detail = Some(json!({"accepted":320}));
    let runner = runner(vec![
        Err(stale),
        baseline_reply(320, 319, Some(320)),
        accepted(321, Policy::Immediately),
    ]);
    let outcome = refresh(
        &store,
        &binding,
        &runner,
        &new,
        Some(Policy::Immediately),
        false,
        2,
    )
    .await
    .expect("the resend above the runner's generation was accepted");
    assert_eq!(outcome.action, RefreshAction::Sent);
    assert_eq!(outcome.status["outcome"], "accepted");
    assert_eq!(outcome.status["generation"], 321);
    let calls = runner.calls.lock().unwrap();
    let sends: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "session.refresh")
        .map(|(_, params)| params["generation"].clone())
        .collect();
    assert_eq!(sends, [json!(1), json!(321)]);
    assert!(runner.replies.lock().unwrap().is_empty());
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        new
    );
}

#[test]
fn refresh_required_fails_closed_except_for_known_permission_expansions() {
    let old = plan("old", &["a", "b"]);
    let mut system = old.clone();
    system["system_text_items"][0]["params"] = json!({"instructions":"do not write"});
    assert!(refresh_required(&old, &system));
    let mut removed_item = old.clone();
    removed_item["system_text_items"] = json!([]);
    assert!(refresh_required(&old, &removed_item));
    let mut new_item = old.clone();
    new_item["system_text_items"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "provider":"additional", "preset":"instructions", "params":{},
        }));
    assert!(!refresh_required(&old, &new_item));

    for (before, after, required) in [
        (json!({"scope":"all"}), json!({"scope":"read"}), true),
        (json!({"scope":"read"}), json!({"scope":"all"}), false),
        (
            json!({"remote_exec":{"enabled":true}}),
            json!({"remote_exec":{"enabled":false}}),
            true,
        ),
        (
            json!({"remote_exec":{"enabled":false}}),
            json!({"remote_exec":{"enabled":true}}),
            false,
        ),
        (
            json!({"allow_paths":[{"path":"/extra","mode":"write"}]}),
            json!({"allow_paths":[{"path":"/extra","mode":"read"}]}),
            true,
        ),
        (
            json!({"allow_paths":[{"path":"/extra","mode":"read"}]}),
            json!({"allow_paths":[{"path":"/extra","mode":"write"}]}),
            false,
        ),
        (
            json!({"allow_paths":[{"path":"/extra"}]}),
            json!({"allow_paths":[]}),
            true,
        ),
        (
            json!({"allow_paths":[{"path":"/extra"}]}),
            json!({"allow_paths":[{"path":"/extra"},{"path":"/more"}]}),
            false,
        ),
        (json!({}), json!({"allow_paths":[{"path":"/extra"}]}), false),
        (json!({"opaque":"old"}), json!({"opaque":"new"}), true),
    ] {
        let mut before_plan = old.clone();
        before_plan["tool_items"][0]["params"] = before;
        let mut after_plan = old.clone();
        after_plan["tool_items"][0]["params"] = after;
        assert_eq!(
            refresh_required(&before_plan, &after_plan),
            required,
            "{before_plan} -> {after_plan}"
        );
    }
    let mut narrowed_tool = old.clone();
    narrowed_tool["composition"]["providers"][0]["tools"][0]["capabilities"] = json!(["read"]);
    assert!(refresh_required(&old, &narrowed_tool));
}

#[test]
fn cache_only_plan_change_applies_without_waiting_for_a_rebuild() {
    let (store, binding) = setup();
    let pass = Pass::load(&store, &binding).unwrap();
    let mut old = plan("stable", &["a"]);
    old["cache"] = json!({"keep_warm":"auto"});
    let mut new = old.clone();
    new["cache"] = json!({"keep_warm":"hours","hours":{"from":"09:00","to":"19:00","tz":"UTC"}});
    assert_eq!(
        successor_urgency_cause(&pass, &old, &old, &new, None).unwrap(),
        Some("admission_only")
    );
    assert!(!refresh_required(&old, &new));

    let mut pending = old.clone();
    pending["system_text_items"][0]["params"] = json!({"instructions":"a pending prompt change"});
    let mut next = pending.clone();
    next["cache"] = new["cache"].clone();
    assert_eq!(
        successor_urgency_cause(&pass, &old, &pending, &next, None).unwrap(),
        None
    );
}

/// A head of persona-base 1.4.0 ran with `say` as its only tool of ours.
#[test]
fn a_head_that_lost_our_tools_gets_them_back_without_waiting_for_a_rebuild() {
    let (store, binding) = setup();
    let pass = Pass::load(&store, &binding).unwrap();
    let with = |tools: &[&str]| {
        let mut plan = plan("stable", &["a"]);
        let tools: Vec<_> = tools.iter().map(|name| json!({"name": name})).collect();
        plan["composition"]["providers"]
            .as_array_mut()
            .unwrap()
            .push(json!({"provider": crate::fetch_plan::plan::CORE_PROVIDER, "tools": tools}));
        plan
    };
    let cause = |applied: &Value, new: &Value| {
        successor_urgency_cause(&pass, applied, applied, new, None).unwrap()
    };
    let whole = with(&["ask", "board", "say", "work"]);
    assert_eq!(cause(&with(&["say"]), &whole), Some("restored_tools"));
    // One tool more is an ordinary change, and a plan that lists none of ours proves nothing.
    assert_eq!(cause(&with(&["board", "say", "work"]), &whole), None);
    assert_eq!(cause(&plan("stable", &["a"]), &whole), None);
    assert_eq!(cause(&whole, &with(&["say"])), None);
}

#[tokio::test]
async fn relaunch_system_text_change_is_required_without_changing_policy() {
    let (store, binding) = setup();
    let mut runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    runner.refresh_relaunch = true;
    refresh(
        &store,
        &binding,
        &runner,
        &plan("new", &["a", "b"]),
        None,
        false,
        2,
    )
    .await
    .unwrap();
    let calls = runner.calls.lock().unwrap();
    assert_eq!(calls[0].1["required"], true);
    assert_eq!(calls[0].1["policy"], "on_prefix_rebuild");
}

#[tokio::test]
async fn refresh_failure_control_event_decodes_and_baseline_notifies_once_per_generation() {
    let (store, binding) = setup();
    let new = plan("new", &["a", "b"]);
    refresh(
        &store,
        &binding,
        &runner(vec![accepted(1, Policy::OnPrefixRebuild)]),
        &new,
        None,
        false,
        2,
    )
    .await
    .unwrap();
    let failure = |generation| {
        let bytes = serde_json::to_vec(&json!({"kind":"control", "event":{
            "type":"session_refresh_failed", "session":"session", "generation":generation,
            "reason":"host_start_failed",
        }}))
        .unwrap();
        crate::llm_runner_consumer::parse_subscription_event("session", &bytes, false)
            .unwrap()
            .session_refresh_failed
            .unwrap()
    };
    let first = failure(1);
    assert_eq!(first.session, "session");
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let mut baseline = pending(1).unwrap();
    baseline["baseline"]["pending_failure"] = json!({
        "generation":first.generation, "reason":first.reason, "attempts":2, "last_attempt_ms":4,
    });
    for reason in ["host_start_failed", "host_unavailable"] {
        baseline["baseline"]["pending_failure"]["reason"] = json!(reason);
        reconcile(&store, &binding, &runner(vec![Ok(baseline.clone())]), 4)
            .await
            .unwrap();
    }
    assert_eq!(
        typed_state(&store, "head")["pending_failure"]["attempts"],
        2
    );
    assert_eq!(pending_failure_samples(&store).unwrap().len(), 1);
    assert_eq!(store.inbox_listing("head", 5).unwrap().entries.len(), 1);
    refresh(
        &store,
        &binding,
        &runner(vec![pending(1), accepted(2, Policy::OnPrefixRebuild)]),
        &plan("newer", &["a", "b"]),
        None,
        false,
        5,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let second = failure(2);
    baseline = pending(2).unwrap();
    baseline["baseline"]["pending_failure"] = json!({
        "generation":second.generation, "reason":second.reason, "attempts":1, "last_attempt_ms":6,
    });
    for _ in 0..2 {
        reconcile(&store, &binding, &runner(vec![Ok(baseline.clone())]), 6)
            .await
            .unwrap();
    }
    assert_eq!(store.inbox_listing("head", 7).unwrap().entries.len(), 2);
    assert_eq!(
        typed_state(&store, "head")["pending_failure"]["generation"],
        2
    );
}

#[tokio::test]
async fn reported_relaunch_failure_reads_baseline_immediately() {
    let (store, binding) = setup();
    let new = plan("old", &["a"]);
    let mut failed = pending(1).unwrap();
    failed["baseline"]["pending_failure"] = json!({
        "generation":1, "reason":"host_start_failed", "attempts":1, "last_attempt_ms":2,
    });
    let mut runner = runner(vec![
        Err(ErrorBody::new("host_relaunch_failed", "host_start_failed")),
        Ok(failed),
    ]);
    runner.refresh_relaunch = true;
    assert_eq!(
        refresh(&store, &binding, &runner, &new, None, false, 2)
            .await
            .unwrap_err()
            .code,
        "host_relaunch_failed"
    );
    assert_eq!(
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|call| call.0.as_str())
            .collect::<Vec<_>>(),
        ["session.refresh", "session.baseline"]
    );
    let state = typed_state(&store, "head");
    assert_eq!(state["outcome"], "accepted");
    assert_eq!(state["pending_failure"]["generation"], 1);
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        new
    );
    assert_eq!(store.inbox_listing("head", 3).unwrap().entries.len(), 1);
}

#[test]
fn relaunch_failure_reply_detection_uses_failure_records_not_generic_errors() {
    assert!(reply_reports_relaunch_failure(&Ok(json!({
        "state":"error", "error":{"class":"host_relaunch_failed"},
    }))));
    assert!(reply_reports_relaunch_failure(&Ok(json!({
        "state":"finished", "baseline":{"pending_failure":{"generation":1,"reason":"restart failed"}},
    }))));
    assert!(!reply_reports_relaunch_failure(&Ok(
        json!({"state":"finished"})
    )));
    assert!(!reply_reports_relaunch_failure(&Ok(json!({
        "state":"error", "error":{"class":"provider_error"},
    }))));
    assert!(!reply_reports_relaunch_failure(&Err(ErrorBody::new(
        "generation_stale",
        "stale"
    ))));
}

#[tokio::test]
async fn send_log_reports_explicit_and_admission_only_urgency() {
    for explicit in [false, true] {
        let (store, binding) = setup();
        let mut new = binding.plan.clone();
        if !explicit {
            new["senders"] = json!([{"module":"notices"}]);
        }
        let runner = runner(vec![accepted(1, Policy::Immediately)]);
        let result = refresh(
            &store,
            &binding,
            &runner,
            &new,
            explicit.then_some(Policy::Immediately),
            false,
            2,
        )
        .await;
        let line = watcher_pass_line("head", &result);
        let outcome = result.unwrap();
        let cause = if explicit {
            "explicit_override"
        } else {
            "admission_only"
        };
        assert_eq!(outcome.status["urgency_cause"], cause);
        assert!(line.contains(&format!("urgency_cause={cause} oldest_unapplied_at_ms=2")));
        assert_eq!(outcome.status["original_send_policy"], "immediately");
    }
}

#[tokio::test]
async fn pending_removal_stays_deferred_past_six_hours() {
    let (store, binding) = setup();
    let new = plan("old", &["a"]);
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild), pending(1)]);
    let initial = refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .unwrap();
    assert_eq!(initial.status["policy"], "on_prefix_rebuild");
    assert_eq!(initial.status["unapplied_since_ms"], 2);
    let sent_line = watcher_pass_line("head", &Ok(initial));
    assert!(sent_line.contains("urgency_cause=none oldest_unapplied_at_ms=2"));
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let waiting = refresh(
        &store,
        &binding,
        &runner,
        &new,
        None,
        false,
        3 + SIX_HOURS_MS,
    )
    .await
    .unwrap();
    assert_eq!(waiting.action, RefreshAction::Unchanged);
    assert_eq!(waiting.status["policy"], "on_prefix_rebuild");
    assert_eq!(waiting.status["generation"], 1);
    assert_eq!(waiting.status["unapplied_since_ms"], 2);
    assert!(waiting.status.get("policy_escalation").is_none());
    let calls = runner.calls.lock().unwrap();
    assert_eq!(
        calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
        ["session.refresh", "session.baseline"]
    );
}

#[tokio::test]
async fn successor_refresh_is_sent_on_prefix_rebuild_past_six_hours() {
    let (store, binding) = setup();
    let new = plan("new", &["a", "b"]);
    refresh(
        &store,
        &binding,
        &runner(vec![accepted(1, Policy::OnPrefixRebuild)]),
        &new,
        None,
        false,
        2,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let runner = runner(vec![pending(1), accepted(2, Policy::OnPrefixRebuild)]);
    let successor = plan("newer", &["a", "b"]);
    let sent = refresh(
        &store,
        &binding,
        &runner,
        &successor,
        None,
        false,
        3 + SIX_HOURS_MS,
    )
    .await
    .unwrap();
    assert_eq!(sent.action, RefreshAction::Sent);
    assert_eq!(sent.status["unapplied_since_ms"], 2);
    assert!(sent.status["urgency_cause"].is_null());
    let calls = runner.calls.lock().unwrap();
    assert_eq!(
        calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
        ["session.baseline", "session.refresh"]
    );
    assert_eq!(
        calls[1].1,
        json!({"generation":2,"policy":"on_prefix_rebuild","plan":successor})
    );
}

#[tokio::test]
async fn oldest_unapplied_change_spans_generations_and_clears_on_apply() {
    let (store, binding) = setup();
    let first = plan("old", &["a", "b", "c"]);
    let newest = plan("old", &["a", "b", "c", "d"]);
    let mut applied = pending(2).unwrap();
    applied["baseline"]["applied_generation"] = json!(2);
    applied["baseline"]["pending"] = Value::Null;
    let mut next_pending = pending(3).unwrap();
    next_pending["baseline"]["applied_generation"] = json!(2);
    let runner = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        pending(1),
        accepted(2, Policy::OnPrefixRebuild),
        pending(2),
        Ok(applied.clone()),
        Ok(applied),
        accepted(3, Policy::OnPrefixRebuild),
        Ok(next_pending),
    ]);
    refresh(&store, &binding, &runner, &first, None, false, 2)
        .await
        .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    refresh(
        &store,
        &binding,
        &runner,
        &newest,
        None,
        false,
        SIX_HOURS_MS - 60_000,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let outcome = reconcile(&store, &binding, &runner, SIX_HOURS_MS + 3)
        .await
        .unwrap();
    assert_eq!(outcome.status["policy"], "on_prefix_rebuild");
    assert_eq!(outcome.status["unapplied_since_ms"], 2);
    assert_eq!(outcome.status["requested_at_ms"], SIX_HOURS_MS - 60_000);

    let now = 2 * SIX_HOURS_MS;
    let outcome = reconcile(&store, &binding, &runner, now).await.unwrap();
    assert!(outcome.status["unapplied_since_ms"].is_null());
    let next = plan("old", &["a", "b", "c", "d", "e"]);
    let outcome = refresh(&store, &binding, &runner, &next, None, false, now + 1)
        .await
        .unwrap();
    assert_eq!(outcome.status["policy"], "on_prefix_rebuild");
    assert_eq!(outcome.status["unapplied_since_ms"], now + 1);
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    reconcile(&store, &binding, &runner, now + 60_000)
        .await
        .unwrap();
    assert_eq!(
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "session.refresh_policy")
            .count(),
        0
    );
}

/// The runner applied plan X. Core composes Y and then X again before the
/// runner rebuilds its prompt. The X send only replaces the pending Y, so it
/// waits for a rebuild, and no plan change is pending. A plan that differs
/// again starts a new wait.
#[tokio::test]
async fn returning_to_the_applied_plan_clears_the_wait_clock() {
    let (store, binding) = setup();
    let applied = binding.plan.clone();
    let other = plan("old", &["a", "b", "c"]);
    let runner = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        pending(1),
        accepted(2, Policy::OnPrefixRebuild),
        pending(2),
        pending(2),
        pending(2),
        accepted(3, Policy::OnPrefixRebuild),
    ]);
    refresh(&store, &binding, &runner, &other, None, false, 2)
        .await
        .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let back = refresh(&store, &binding, &runner, &applied, None, false, 3)
        .await
        .unwrap();
    assert_eq!(back.action, RefreshAction::Sent);
    assert_eq!(back.status["plan"], applied);
    assert_eq!(back.status["policy"], "on_prefix_rebuild");
    assert!(back.status["urgency_cause"].is_null());
    assert!(back.status["unapplied_since_ms"].is_null());
    assert_eq!(pending_plan_changes(&back.status), (0, None));

    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let later = 3 + SIX_HOURS_MS;
    let outcome = reconcile(&store, &binding, &runner, later).await.unwrap();
    assert_eq!(outcome.status["policy"], "on_prefix_rebuild");
    assert!(outcome.status["unapplied_since_ms"].is_null());
    assert!(outcome.status.get("policy_escalation").is_none());
    let outcome = refresh(&store, &binding, &runner, &applied, None, false, later)
        .await
        .unwrap();
    assert_eq!(outcome.action, RefreshAction::Unchanged);

    // A plan that differs again waits from its own request. It adds a tool
    // other than the withdrawn `c`, so restoring a withdrawn tool doesn't make
    // it urgent.
    let third = plan("old", &["a", "b", "d"]);
    let again = refresh(&store, &binding, &runner, &third, None, false, later + 1)
        .await
        .unwrap();
    assert_eq!(again.status["policy"], "on_prefix_rebuild");
    assert_eq!(again.status["unapplied_since_ms"], later + 1);
    assert_eq!(pending_plan_changes(&again.status), (1, Some(later + 1)));
    let calls = runner.calls.lock().unwrap();
    assert_eq!(
        calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
        [
            "session.refresh",
            "session.baseline",
            "session.refresh",
            "session.baseline",
            "session.baseline",
            "session.baseline",
            "session.refresh",
        ]
    );
    assert!(calls
        .iter()
        .all(|(_, params)| params["policy"] != "immediately"));
}

#[test]
fn a_plan_returning_to_the_applied_one_does_not_inherit_urgency() {
    let decide = |returns_to_applied, policy| {
        send_decision(
            policy,
            false,
            returns_to_applied,
            Some("inherited_immediate"),
        )
    };
    assert_eq!(
        decide(false, None),
        (Policy::Immediately, Some("inherited_immediate"))
    );
    assert_eq!(decide(true, None), (Policy::OnPrefixRebuild, None));
    assert_eq!(
        decide(true, Some(Policy::Immediately)),
        (Policy::Immediately, Some("explicit_override"))
    );
}

/// A composed plan with known provider catalogs, as the background refresh
/// watcher composes it.
fn composed_with_catalog(plan: &Value, catalog_digest: &str) -> crate::fetch_plan::plan::FetchPlan {
    use crate::fetch_plan::provider::{CatalogFingerprint, ProviderObservation};
    let mut value = plan.clone();
    crate::fetch_plan::provider::refresh_composition_digest(&mut value).unwrap();
    crate::fetch_plan::plan::FetchPlan {
        catalog_guard: None,
        head_route_projection: None,
        app_server_state: crate::fetch_plan::app_server::State::from_plan(&value),
        module_hooks: Default::default(),
        tool_definitions: Default::default(),
        tool_routes: Default::default(),
        identity: crate::fetch_plan::plan::plan_identity(&value).unwrap(),
        composition_digest: value["composition_digest"].as_str().unwrap().to_owned(),
        value,
        tool_names: vec![],
        provider_observations: [("provider".to_owned(), ProviderObservation::Available)].into(),
        left_out_providers: None,
        retained_providers: Default::default(),
        unavailable_system_text: Default::default(),
        system_text_preset_required: None,
        provider_fingerprints: [(
            "provider".to_owned(),
            CatalogFingerprint {
                catalog_digest: catalog_digest.to_owned(),
                generation: None,
            },
        )]
        .into(),
    }
}

fn baseline_reply(accepted: u64, applied: u64, pending: Option<u64>) -> Result<Value, ErrorBody> {
    let mut reply = self::pending(accepted).unwrap();
    reply["baseline"]["applied_generation"] = json!(applied);
    reply["baseline"]["pending"] = pending.map_or(
        Value::Null,
        |generation| json!({"generation": generation, "policy": "on_prefix_rebuild"}),
    );
    Ok(reply)
}

#[tokio::test]
async fn refresh_accepts_a_changed_route_projection_without_a_wire_plan_change() {
    use prefrontal_core_store::runner_head_typed::{PlanRoutes, RouteProjection};
    let (store, mut binding) = setup();
    let mut composed = composed_with_catalog(&binding.plan, "catalog");
    binding.plan = composed.value.clone();
    binding.plan_identity = composed.identity.clone();
    let before = RouteProjection {
        selected_groups: ["prefrontal:board/v1".into()].into(),
        ..Default::default()
    };
    let after = RouteProjection {
        selected_groups: before.selected_groups.clone(),
        head_program_tools: true,
        ..Default::default()
    };
    let binding = store
        .record_rechecked_runner_head_plan_mode(&binding, false, 1, None, Some(before))
        .unwrap();
    composed.head_route_projection = Some(after.clone());
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh_composed(&store, &binding, &runner, &composed, None, false, 2)
        .await
        .unwrap();
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        binding.plan
    );
    assert_eq!(
        store.accepted_head_routes("head").unwrap(),
        PlanRoutes::Projected(Some(after))
    );
}

/// The provider didn't answer while the runner read the tools of this plan, so the chat goes
/// on without them. The plan is the same as before when the provider is back.
#[tokio::test]
async fn tools_missing_in_the_chat_are_asked_for_again_once_their_provider_answers() {
    use crate::fetch_plan::provider::ProviderObservation;
    let (store, _) = setup();
    let mut same = plan("old", &["a", "b", "c"]);
    same["composition"]["step_transform_items"] = json!([]);
    let absent = json!([{"kind": "tool", "provider": "provider"}]);
    let without_tools = |generation| {
        let mut reply = baseline_reply(generation, generation, None).unwrap();
        reply["baseline"]["absent_items"] = absent.clone();
        Ok(reply)
    };
    let runner = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        without_tools(1),
        without_tools(1),
        accepted(2, Policy::OnPrefixRebuild),
        without_tools(2),
        without_tools(2),
        accepted(3, Policy::OnPrefixRebuild),
    ]);
    *runner.capabilities.lock().unwrap() = Some(vec![
        "session_change".into(),
        "live_events".into(),
        "tool_versions".into(),
    ]);
    let pass = async |answers: bool, now: i64| {
        let mut composed = composed_with_catalog(&same, "a");
        if !answers {
            composed.provider_observations.insert(
                "provider".into(),
                ProviderObservation::Unavailable {
                    stage: "tool.catalog",
                    error: "store_damaged".into(),
                },
            );
        }
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        refresh_composed(&store, &binding, &runner, &composed, None, false, now)
            .await
            .unwrap();
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "session.refresh")
            .map(|(_, params)| params["refetch"].clone())
            .collect::<Vec<_>>()
    };
    let first = pass(true, 1).await;
    assert_eq!(pass(false, 2).await, first, "the provider is still away");
    let asked = pass(true, 3).await;
    assert_eq!(asked.last(), Some(&json!(["provider"])));
    assert_eq!(asked.len(), first.len() + 1);
    assert_eq!(pass(true, 4).await, asked, "asked a moment ago");
    assert_eq!(pass(true, 4 + 60 * 60 * 1000).await.len(), asked.len() + 1);
}

/// A Fonso can have an ability that it reaches through programs only. Its tools have no item in
/// the plan, so a change of their definitions is nothing that the runner could fetch again.
#[tokio::test]
async fn changed_tools_without_a_plan_item_are_never_named_to_the_runner() {
    let (store, _) = setup();
    let mut plan = plan("old", &["a"]);
    plan["composition"]["step_transform_items"] = json!([]);
    plan["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider":"notes","tools":[{"name":"read_notes"}]}));
    let runner = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        baseline_reply(1, 1, None),
        baseline_reply(1, 1, None),
        accepted(2, Policy::OnPrefixRebuild),
    ]);
    *runner.capabilities.lock().unwrap() = Some(vec![
        "session_change".into(),
        "live_events".into(),
        "tool_versions".into(),
    ]);
    let pass = async |a: &str, notes: &str, now: i64| {
        let mut composed = composed_with_catalog(&plan, "catalog");
        for (module, name, description) in [("provider", "a", a), ("notes", "read_notes", notes)] {
            crate::fetch_plan::tool_definitions::add(
                &mut composed.tool_definitions,
                module,
                &[json!({"name":name,"description":description,"input_schema":{"type":"object"}})],
            );
        }
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        refresh_composed(&store, &binding, &runner, &composed, None, false, now)
            .await
            .unwrap();
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "session.refresh")
            .map(|(_, params)| params["refetch"].clone())
            .collect::<Vec<_>>()
    };
    let first = pass("one", "one", 1).await;
    assert_eq!(
        pass("one", "two", 2).await,
        first,
        "the runner has nothing to fetch"
    );
    let both = pass("two", "three", 3).await;
    assert_eq!(both.len(), first.len() + 1);
    assert_eq!(both.last(), Some(&json!(["provider"])));
}

/// The runner applied plan Y, composed from catalog A. Core composes Z and then
/// Y again. When that Y comes from catalog A too, nothing is pending. When it
/// comes from catalog B, the runner would freeze a different tool text, so the
/// change is real: it waits from that generation's request, not from Z's.
#[tokio::test]
async fn returning_to_the_applied_plan_with_a_changed_catalog_is_still_pending() {
    for catalog_changed in [false, true] {
        let (store, binding) = setup();
        let applied = plan("old", &["a", "b", "c"]);
        let flap = plan("old", &["a", "b", "c", "d"]);
        let replies = vec![
            accepted(1, Policy::OnPrefixRebuild),
            baseline_reply(1, 1, None),
            accepted(2, Policy::OnPrefixRebuild),
            baseline_reply(2, 1, Some(2)),
            accepted(3, Policy::OnPrefixRebuild),
            baseline_reply(3, 1, Some(3)),
            baseline_reply(3, 1, Some(3)),
        ];
        let runner = runner(replies);
        let composed = |plan: &Value, digest: &str| composed_with_catalog(plan, digest);
        refresh_composed(
            &store,
            &binding,
            &runner,
            &composed(&applied, "a"),
            None,
            false,
            2,
        )
        .await
        .unwrap();
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        refresh_composed(
            &store,
            &binding,
            &runner,
            &composed(&flap, "a"),
            None,
            false,
            3,
        )
        .await
        .unwrap();
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        let catalog = if catalog_changed { "b" } else { "a" };
        let back = refresh_composed(
            &store,
            &binding,
            &runner,
            &composed(&applied, catalog),
            None,
            false,
            4,
        )
        .await
        .unwrap();
        assert_eq!(back.action, RefreshAction::Sent);
        assert_eq!(back.status["policy"], "on_prefix_rebuild");
        assert!(back.status["urgency_cause"].is_null());
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        let waiting = reconcile(&store, &binding, &runner, 4 + SIX_HOURS_MS - 1)
            .await
            .unwrap();
        let later = reconcile(&store, &binding, &runner, 5 + SIX_HOURS_MS)
            .await
            .unwrap();
        if catalog_changed {
            assert_eq!(back.status["unapplied_since_ms"], 4);
            assert_eq!(pending_plan_changes(&back.status), (1, Some(4)));
            assert_eq!(waiting.status["policy"], "on_prefix_rebuild");
            assert_eq!(later.status["policy"], "on_prefix_rebuild");
            assert_eq!(later.status["unapplied_since_ms"], 4);
        } else {
            assert!(back.status["unapplied_since_ms"].is_null());
            assert_eq!(pending_plan_changes(&back.status), (0, None));
            assert_eq!(later.status["policy"], "on_prefix_rebuild");
            assert!(later.status["unapplied_since_ms"].is_null());
        }
        let escalations = runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "session.refresh_policy")
            .count();
        assert_eq!(escalations, 0);
    }
}

#[tokio::test]
async fn lost_reply_reads_baseline_before_repeating_identical_request() {
    let (store, binding) = setup();
    let new = plan("new", &["a", "b"]);
    let first = runner(vec![Err(ErrorBody::new(
        "runner_head_outcome_unknown",
        "lost",
    ))]);
    assert!(refresh(&store, &binding, &first, &new, None, false, 2)
        .await
        .is_err());
    let retry = runner(vec![pending(0), accepted(1, Policy::OnPrefixRebuild)]);
    refresh(&store, &binding, &retry, &new, None, false, 3)
        .await
        .unwrap();
    let calls = retry.calls.lock().unwrap();
    assert_eq!(calls[0].0, "session.baseline");
    assert_eq!(calls[1], first.calls.lock().unwrap()[0]);
}

#[tokio::test]
async fn plan_stale_refresh_replay_records_a_new_generation_and_recomposes_once() {
    use crate::fetch_plan::{plan::FetchPlan, step_transform::tests::ChangingDeclaration};

    struct TransformRunner<'a> {
        store: &'a AlfonsoCoreStore,
        provider: ChangingDeclaration,
        sent: Mutex<Vec<Value>>,
        recompositions: Mutex<usize>,
        notes: bool,
        refuse_replacement: bool,
    }

    #[async_trait]
    impl RunnerHeadPort for TransformRunner<'_> {
        fn declares_plan_notes(&self) -> bool {
            self.notes
        }

        async fn recompose_plan(
            &self,
            _: &RunnerHeadBinding,
            _: &Value,
            refresh: bool,
        ) -> Result<Option<FetchPlan>, ErrorBody> {
            assert!(refresh);
            *self.recompositions.lock().unwrap() += 1;
            Ok(Some(self.provider.compose().await))
        }

        async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
            if method == "session.baseline" {
                return baseline_reply(0, 0, None);
            }
            assert_eq!(method, "session.refresh");
            let state = typed_state(&self.store, "head");
            assert_eq!(state["generation"], request["generation"]);
            assert_eq!(
                stored_plan(self.store, "head", request["generation"].as_i64().unwrap()),
                Some(request["plan"].clone())
            );
            assert_eq!(state["system_note"], request["system_note"]);
            let mut sent = self.sent.lock().unwrap();
            sent.push(request.clone());
            if sent.len() == 1 {
                return Err(ErrorBody::new("runner_head_outcome_unknown", "lost"));
            }
            let generation = request["generation"].as_u64().unwrap();
            if self.notes && generation == 1 && request["system_note"].is_null() {
                return Err(ErrorBody::new("invalid_params", "missing system note")
                    .with_detail(json!({"field":"system_note"})));
            }
            if generation == 2 && self.refuse_replacement {
                self.provider.drop_hook();
            }
            self.provider.check(&request["plan"])?;
            accepted(
                generation,
                serde_json::from_value(request["policy"].clone()).unwrap(),
            )
        }
    }

    for (notes, refuse_replacement) in [(false, false), (true, false), (true, true)] {
        let (store, binding) = setup();
        let no_text = RunnerHeadBinding {
            plan: ChangingDeclaration::new().compose().await.value,
            ..binding
        };
        let binding = store
            .record_typed_runner_head_plan_mode(&no_text, false, 1)
            .unwrap();
        let runner = TransformRunner {
            store: &store,
            provider: ChangingDeclaration::new(),
            sent: Mutex::default(),
            recompositions: Mutex::default(),
            notes,
            refuse_replacement,
        };
        let wide = runner.provider.compose().await;
        let policy = if notes {
            Policy::NotesUntilRebuild
        } else {
            Policy::Immediately
        };
        let lost = refresh(
            &store,
            &binding,
            &runner,
            &wide.value,
            Some(policy),
            false,
            2,
        )
        .await
        .unwrap_err();
        assert_eq!(lost.code, "runner_head_outcome_unknown");
        runner.provider.drop_prepend();
        let result = reconcile(&store, &binding, &runner, 3).await;
        if refuse_replacement {
            let error = result.unwrap_err();
            assert_eq!(error.code, "plan_stale");
            assert_eq!(
                error.detail.unwrap()["differences"][0]["kind"],
                "subscription_missing"
            );
        } else {
            assert_eq!(result.unwrap().status["generation"], 2);
        }
        assert_eq!(*runner.recompositions.lock().unwrap(), 1);
        let sent = runner.sent.lock().unwrap();
        assert_eq!(sent.len(), if notes { 4 } else { 3 });
        assert_eq!(sent[0], sent[1]);
        if notes {
            assert_eq!(sent[2]["generation"], 1);
            assert_eq!(sent[2]["plan"], sent[0]["plan"]);
            assert_eq!(sent[2]["system_note"], plan_notes::UNSEEN_CHANGE_NOTE);
        }
        let replacement = sent.last().unwrap();
        assert_eq!(replacement["generation"], 2);
        assert_eq!(
            replacement["plan"]["step_transform_items"][0]["subscriptions"][0]["ops"],
            json!(["append"])
        );
        let state = typed_state(&store, "head");
        assert_eq!(state["history"][0]["outcome"], "refused");
        let row = store.typed_runner_head_journal("head", 2).unwrap().unwrap();
        assert_eq!(
            row.plan_key,
            Some(PreparedPlan::content_key(&replacement["plan"]).unwrap())
        );
        if refuse_replacement {
            assert_eq!(stored_plan(&store, "head", 2), None);
        }
        assert_ne!(state["plan_identity"], wide.identity);
        if !refuse_replacement {
            assert_eq!(
                store.runner_head_binding("head").unwrap().unwrap().plan,
                replacement["plan"]
            );
        }
    }
}

#[tokio::test]
async fn lost_relaunch_reply_repeats_the_saved_required_marker() {
    let (store, binding) = setup();
    let new = plan("old", &["a"]);
    let mut first = runner(vec![Err(ErrorBody::new(
        "runner_head_outcome_unknown",
        "lost",
    ))]);
    first.refresh_relaunch = true;
    assert!(refresh(&store, &binding, &first, &new, None, false, 2)
        .await
        .is_err());
    let mut retry = runner(vec![pending(0), accepted(1, Policy::OnPrefixRebuild)]);
    retry.refresh_relaunch = true;
    refresh(&store, &binding, &retry, &new, None, false, 3)
        .await
        .unwrap();
    let first_calls = first.calls.lock().unwrap();
    let retry_calls = retry.calls.lock().unwrap();
    assert_eq!(first_calls[0].1["required"], true);
    assert_eq!(retry_calls[1], first_calls[0]);
}

/// A runner can be replaced by one that declares less while a refresh reply is
/// lost. Its baseline shows that it never took the change, and the saved request
/// can't be repeated without the missing capability, so the next change must not
/// wait for it.
#[tokio::test]
async fn an_unsendable_optional_refresh_makes_room_for_the_next_change() {
    for missing in ["refresh_relaunch", "plan_notes", "tool_versions"] {
        let (store, binding) = setup();
        let lost = || Err(ErrorBody::new("runner_head_outcome_unknown", "lost"));
        let first_change = plan("old", &["a", "b", "c"]);
        match missing {
            "refresh_relaunch" => {
                let mut before = runner(vec![lost()]);
                before.refresh_relaunch = true;
                refresh(&store, &binding, &before, &first_change, None, false, 2)
                    .await
                    .unwrap_err();
                assert_eq!(before.calls.lock().unwrap()[0].1["required"], false);
            }
            "plan_notes" => {
                let before = notes_runner(vec![lost()]);
                refresh(&store, &binding, &before, &first_change, None, false, 2)
                    .await
                    .unwrap_err();
                let calls = before.runner.calls.lock().unwrap();
                assert_eq!(calls[0].1["policy"], "notes_until_rebuild");
            }
            _ => {
                let before = runner(vec![lost()]);
                *before.capabilities.lock().unwrap() = Some(vec!["tool_versions".into()]);
                refetch_provider(&store, &binding, &before, "provider", 2)
                    .await
                    .unwrap_err();
                let calls = before.calls.lock().unwrap();
                assert_eq!(calls[0].1["refetch"], json!(["provider"]));
            }
        }

        let now = runner(vec![
            baseline_reply(0, 0, None),
            accepted(2, Policy::OnPrefixRebuild),
        ]);
        let second_change = plan("old", &["a", "b", "c", "d"]);
        let outcome = refresh(&store, &binding, &now, &second_change, None, false, 3)
            .await
            .unwrap_or_else(|error| panic!("{missing}: {error:?}"));
        assert_eq!(outcome.action, RefreshAction::Sent, "{missing}");
        assert_eq!(
            *now.calls.lock().unwrap(),
            [
                ("session.baseline".to_owned(), json!({})),
                (
                    "session.refresh".to_owned(),
                    json!({"plan":second_change, "policy":"on_prefix_rebuild", "generation":2}),
                ),
            ],
            "{missing}"
        );
        let given_up = store.typed_runner_head_journal("head", 1).unwrap().unwrap();
        assert_eq!(given_up.outcome, Some(Outcome::Superseded), "{missing}");
        assert_eq!(
            store.runner_head_binding("head").unwrap().unwrap().plan,
            second_change,
            "{missing}"
        );
    }
}

/// Removing a tool is a required change. It must reach the runner in a form that
/// the runner still takes, or hold back other changes when there is none.
#[tokio::test]
async fn an_unsendable_required_refresh_is_replaced_or_stays_in_force() {
    struct Recomposing {
        runner: Runner,
        plan: crate::fetch_plan::plan::FetchPlan,
    }
    #[async_trait]
    impl RunnerHeadPort for Recomposing {
        fn declares_refresh_relaunch(&self) -> bool {
            true
        }
        async fn recompose_plan(
            &self,
            _: &RunnerHeadBinding,
            _: &Value,
            _: bool,
        ) -> Result<Option<crate::fetch_plan::plan::FetchPlan>, ErrorBody> {
            Ok(Some(self.plan.clone()))
        }
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            self.runner.call(method, params).await
        }
    }

    let outcome_of = |store: &AlfonsoCoreStore| {
        let row = store.typed_runner_head_journal("head", 1).unwrap();
        row.unwrap().outcome
    };
    let (store, binding) = setup();
    let mut before = notes_runner(vec![Err(ErrorBody::new(
        "runner_head_outcome_unknown",
        "lost",
    ))]);
    before.runner.refresh_relaunch = true;
    let removal = plan("old", &["a"]);
    refresh(&store, &binding, &before, &removal, None, false, 2)
        .await
        .unwrap_err();
    let sent = before.runner.calls.lock().unwrap()[0].1.clone();
    assert_eq!(sent["required"], true);
    assert_eq!(sent["policy"], "notes_until_rebuild");

    // Without refresh_relaunch the runner can't be told that the change is required.
    let neither = runner(vec![baseline_reply(0, 0, None)]);
    let addition = plan("old", &["a", "b", "c"]);
    refresh(&store, &binding, &neither, &addition, None, false, 3)
        .await
        .unwrap_err();
    assert_eq!(neither.calls.lock().unwrap().len(), 1);
    assert_eq!(outcome_of(&store), Some(Outcome::Unknown));

    let now = Recomposing {
        runner: runner(vec![
            baseline_reply(0, 0, None),
            baseline_reply(0, 0, None),
            accepted(2, Policy::OnPrefixRebuild),
        ]),
        plan: composed_with_catalog(&removal, "catalog"),
    };
    let outcome = reconcile(&store, &binding, &now, 4).await.unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    assert_eq!(outcome.status["generation"], 2);
    assert_eq!(
        now.runner.calls.lock().unwrap()[2].1,
        json!({"plan":now.plan.value, "policy":"on_prefix_rebuild", "generation":2, "required":true})
    );
    assert_eq!(outcome_of(&store), Some(Outcome::Superseded));
}

#[tokio::test]
async fn lost_accepted_reply_is_reconciled_without_resending() {
    let (store, binding) = setup();
    let new = plan("new", &["a", "b"]);
    assert!(refresh(
        &store,
        &binding,
        &runner(vec![Err(ErrorBody::new(
            "runner_head_outcome_unknown",
            "lost"
        ))]),
        &new,
        None,
        false,
        2
    )
    .await
    .is_err());
    let retry = runner(vec![pending(1)]);
    refresh(&store, &binding, &retry, &new, None, false, 3)
        .await
        .unwrap();
    assert_eq!(retry.calls.lock().unwrap().len(), 1);
    assert_eq!(*retry.accepted_plans.lock().unwrap(), 1);
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        new
    );
}

#[tokio::test]
async fn relaunch_recovery_signals_only_newly_discovered_plan_acceptance() {
    let (store, binding) = setup();
    let new = plan("new", &["a", "b"]);
    let runner = runner(vec![
        Err(ErrorBody::new("runner_head_outcome_unknown", "lost")),
        pending(1),
        pending(1),
    ]);
    assert!(refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .is_err());
    assert_eq!(*runner.accepted_plans.lock().unwrap(), 0);
    recover_failed_relaunch(&store, &binding, &runner, 3)
        .await
        .unwrap();
    assert_eq!(*runner.accepted_plans.lock().unwrap(), 1);
    recover_failed_relaunch(&store, &binding, &runner, 4)
        .await
        .unwrap();
    assert_eq!(*runner.accepted_plans.lock().unwrap(), 1);
}

#[tokio::test]
async fn operator_policy_and_flush_are_forwarded() {
    let (store, binding) = setup();
    let runner = runner(vec![
        accepted(1, Policy::Immediately),
        Ok(json!({"pending_generation":1})),
    ]);
    refresh(
        &store,
        &binding,
        &runner,
        &binding.plan,
        Some(Policy::Immediately),
        true,
        2,
    )
    .await
    .unwrap();
    let calls = runner.calls.lock().unwrap();
    assert_eq!(
        calls[1],
        (
            "session.flush_prefix".into(),
            json!({"send_id":"head-refresh-flush:1"})
        )
    );
}

#[tokio::test]
async fn pending_failure_is_recorded_and_cleared_only_when_baseline_clears_it() {
    let (store, binding) = setup();
    let new = plan("new", &["a", "b"]);
    refresh(
        &store,
        &binding,
        &runner(vec![accepted(1, Policy::OnPrefixRebuild)]),
        &new,
        None,
        false,
        2,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let mut failed = pending(1).unwrap();
    failed["baseline"]["pending_failure"] =
        json!({"generation":1,"reason":"restart failed","attempts":2,"last_attempt_ms":3});
    refresh(
        &store,
        &binding,
        &runner(vec![Ok(failed)]),
        &new,
        None,
        false,
        3,
    )
    .await
    .unwrap();
    assert_eq!(
        typed_state(&store, "head")["pending_failure"]["attempts"],
        2
    );
    assert_eq!(
        pending_failure_samples(&store).unwrap()[0]["agent_id"],
        "head"
    );
    refresh(
        &store,
        &binding,
        &runner(vec![pending(1)]),
        &new,
        None,
        false,
        4,
    )
    .await
    .unwrap();
    assert!(typed_state(&store, "head")["pending_failure"].is_null());
    assert!(pending_failure_samples(&store).unwrap().is_empty());
}

#[test]
fn session_change_wire_bytes_and_closed_shapes() {
    let refresh: SessionRefresh =
        serde_json::from_str(r#"{"plan":{},"policy":"on_prefix_rebuild","generation":7}"#).unwrap();
    assert_eq!(
        serde_json::to_string(&refresh).unwrap(),
        r#"{"plan":{},"policy":"on_prefix_rebuild","generation":7}"#
    );
    let relaunch = RelaunchRefreshRequest::from(refresh).with_required(true);
    assert_eq!(
        serde_json::to_string(&relaunch).unwrap(),
        r#"{"plan":{},"policy":"on_prefix_rebuild","generation":7,"required":true}"#,
    );
    let policy: RefreshPolicy =
        serde_json::from_str(r#"{"generation":7,"policy":"immediately","send_id":"policy-7"}"#)
            .unwrap();
    assert_eq!(
        serde_json::to_string(&policy).unwrap(),
        r#"{"generation":7,"policy":"immediately","send_id":"policy-7"}"#
    );
    let flush: FlushPrefix = serde_json::from_str(r#"{"send_id":"flush-7"}"#).unwrap();
    assert_eq!(
        serde_json::to_string(&flush).unwrap(),
        r#"{"send_id":"flush-7"}"#
    );
    assert!(
        serde_json::from_str::<SessionRefresh>(r#"{"plan":{},"policy":"bad","generation":7}"#)
            .unwrap()
            .check_policy()
            .is_err()
    );
    for bad in [
        r#"{"plan":{},"policy":"immediately","generation":-1}"#,
        r#"{"plan":{},"policy":"immediately","generation":7,"extra":1}"#,
    ] {
        assert!(serde_json::from_str::<SessionRefresh>(bad).is_err());
    }
    let answer = r#"{"accepted_generation":7,"pending":{"generation":7,"policy":"on_prefix_rebuild"},"run_in_progress":true,"applies_from_next_run":false}"#;
    assert_eq!(
        serde_json::to_string(&serde_json::from_str::<RefreshReply>(answer).unwrap()).unwrap(),
        answer
    );
    let answer = r#"{"pending":{"generation":7,"policy":"immediately"}}"#;
    assert_eq!(
        serde_json::to_string(&serde_json::from_str::<PolicyReply>(answer).unwrap()).unwrap(),
        answer
    );
    let answer = r#"{"pending_generation":7}"#;
    assert_eq!(
        serde_json::to_string(&serde_json::from_str::<FlushReply>(answer).unwrap()).unwrap(),
        answer
    );
}

#[test]
fn refresh_request_enrols_compaction_only_when_the_operator_asks() {
    let plain: RefreshRequest = serde_json::from_value(json!({"agent_id": "agent_a"})).unwrap();
    assert!(!plain.enroll_compaction);
    let enrol: RefreshRequest = serde_json::from_value(
        json!({"agent_id": "agent_a", "policy": "immediately", "enroll_compaction": true}),
    )
    .unwrap();
    assert!(enrol.enroll_compaction);
    assert_eq!(enrol.policy, Some(Policy::Immediately));
}

#[test]
fn enrolment_exempts_only_adding_a_compaction_provider_to_a_plain_session() {
    let member = "compaction_item.provider";
    assert!(enrolment_exempts(true, member, &Value::Null));
    // Without the operator's enrolment, adding compaction stays a fixed-member change.
    assert!(!enrolment_exempts(false, member, &Value::Null));
    // Enrolment never swaps one compaction provider for another.
    assert!(!enrolment_exempts(true, member, &json!("other")));
    // Other fixed members are never exempt.
    assert!(!enrolment_exempts(true, "render_tags", &json!(false)));
}

#[tokio::test]
async fn refresh_pass_reads_no_template_bundles_and_writes_no_unchanged_rows() {
    const HEADS: usize = 4;
    let scratch = prefrontal_core_store::ScratchDir::new("runner-head-refresh-bytes");
    let path = scratch.path().join("core.sqlite");
    let (store, original) = setup_with_scratch(scratch);
    let sql = rusqlite::Connection::open(path).unwrap();
    let runner = notes_runner(vec![]);
    *runner.text.lock().unwrap() = "x".repeat(50_000);
    let text = runner.text.lock().unwrap().clone();
    let digest = crate::persona::revision::sha256_hex_bytes(text.as_bytes());
    let text = prepare_text(&json!([{"item":original.plan["system_text_items"][0],"catalog_digest":digest,"sha256":digest,"text":text,"rich_ui":null}])).unwrap();
    let mut bindings = vec![];
    for head in 0..HEADS {
        let mut binding = original.clone();
        binding.agent_id = format!("pass-head-{head}");
        binding.native_session = format!("pass-session-{head}");
        binding.plan = plan("original", &["a"]);
        binding.plan["senders"] = json!([{"module":"templates", "templates":["x".repeat(50_000)]}]);
        store
            .register_inbox_test_head(&binding.agent_id, "opencode", &binding.native_session)
            .unwrap();
        store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        store
            .mark_runner_head_adopted(&binding.agent_id, "old", 1)
            .unwrap();
        let old = head_for(&store, &binding).unwrap().state;
        let mut next = old.clone();
        next.applied_system_text = text.snapshot();
        assert!(store
            .record_typed_runner_head_state(&binding, &old, &next, Some(&text), 1)
            .unwrap());
        let mut next_plan = original.plan.clone();
        next_plan["senders"] = binding.plan["senders"].clone();
        let prepared = PreparedPlan::new("pending", &next_plan).unwrap();
        for generation in 1..=101 {
            assert_eq!(
                reserve_test(
                    &store,
                    &binding,
                    &prepared,
                    JournalEntry {
                        request: Some(SavedRequest::default()),
                        policy: Some(Policy::NotesUntilRebuild),
                        requested_at_ms: Some(generation),
                        snapshot: text.snapshot(),
                        ..JournalEntry::default()
                    },
                    Some(&text),
                    None,
                    generation
                ),
                generation
            );
            assert!(store
                .acknowledge_typed_runner_head_refresh(
                    &binding,
                    generation,
                    Acknowledgement {
                        outcome: Outcome::Accepted,
                        reply: None,
                        refused_runner_capabilities: None,
                        accepted_plan: Some(&prepared),
                        head_change: None,
                    },
                    generation
                )
                .unwrap());
            binding.plan.clone_from(&next_plan);
            binding.plan_identity = "pending".into();
        }
        bindings.push(binding);
    }
    let snapshots: i64 = sql
        .query_row("SELECT COUNT(*) FROM runner_head_text_item", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(
        snapshots, 1,
        "deduplicate identical snapshots across heads and generations"
    );
    for binding in &bindings {
        runner
            .runner
            .replies
            .lock()
            .unwrap()
            .push_back(pending(101));
        refresh(&store, binding, &runner, &binding.plan, None, false, 200)
            .await
            .unwrap();
    }
    let writer_calls = store.writer_access_call_count();
    let bundle_reads = store.runner_head_bundle_row_read_count();
    for binding in &bindings {
        runner
            .runner
            .replies
            .lock()
            .unwrap()
            .push_back(pending(101));
        let outcome = refresh(&store, binding, &runner, &binding.plan, None, false, 300)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Unchanged);
        assert_eq!(pending_plan_changes(&outcome.status), (101, Some(1)));
        assert_eq!(
            outcome.status["history"].as_array().unwrap().len(),
            HISTORY_LIMIT
        );
    }
    assert_eq!(
        store.writer_access_call_count() - writer_calls,
        0,
        "unchanged passes must not acquire the writer"
    );
    assert_eq!(
        store.runner_head_bundle_row_read_count() - bundle_reads,
        0,
        "unchanged passes must not expand templates"
    );
    assert!(runner
        .runner
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|(method, _)| method == "session.baseline"));
}

#[tokio::test]
async fn refresh_history_cap_preserves_old_pending_counts_policy_and_applied_plan_notes() {
    let scratch = prefrontal_core_store::ScratchDir::new("runner-head-refresh-history");
    let path = scratch.path().join("core.sqlite");
    let (store, binding) = setup_with_scratch(scratch);
    let sql = rusqlite::Connection::open(path).unwrap();
    let runner = notes_runner(vec![]);
    bootstrap_notes(&store, &binding, &runner).await;
    for generation in 1..=80 {
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        if generation > 1 {
            runner
                .runner
                .replies
                .lock()
                .unwrap()
                .push_back(pending(generation - 1));
        }
        runner
            .runner
            .replies
            .lock()
            .unwrap()
            .push_back(accepted(generation, Policy::NotesUntilRebuild));
        *runner.text.lock().unwrap() = format!("Keep this paragraph.\n\nRevision {generation}.");
        let outcome = refresh(
            &store,
            &binding,
            &runner,
            &binding.plan,
            None,
            false,
            generation as i64 + 10,
        )
        .await
        .unwrap();
        assert!(outcome.status["history"].as_array().unwrap().len() <= HISTORY_LIMIT);
        assert_eq!(
            pending_plan_changes(&outcome.status),
            (generation as usize, Some(11))
        );
        assert!(outcome.status["history"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry.get("system_text").is_none()));
    }
    let mut baseline = pending(80).unwrap();
    baseline["baseline"]["applied_generation"] = json!(5);
    runner
        .runner
        .replies
        .lock()
        .unwrap()
        .push_back(Ok(baseline));
    let outcome = reconcile(&store, &binding, &runner, 100).await.unwrap();
    assert_eq!(
        outcome.status["applied_system_text"][0]["text"],
        "Keep this paragraph.\n\nRevision 5."
    );
    assert_eq!(pending_plan_changes(&outcome.status), (75, Some(16)));
    *runner.text.lock().unwrap() = "Keep this paragraph.\n\nRevision 81.".into();
    let prepared = plan_notes::prepare(
        &runner,
        &binding.plan,
        &outcome.status["applied_system_text"],
        &outcome.status["system_text"],
        &BTreeSet::new(),
    )
    .await
    .unwrap();
    assert_eq!(prepared.note.as_deref(), Some("Your system instructions changed. The changed part now reads:\n\nRevision 81.\n\nThis part no longer applies:\n\nRevision 80.\n\nFollow the updated instructions from now on."));
    let (history, snapshots): (i64, i64) = sql.query_row(
        "SELECT COUNT(*),COUNT(DISTINCT archived_snapshot_key) FROM runner_head_journal WHERE archived=1",
        [], |row| Ok((row.get(0)?,row.get(1)?)),
    ).unwrap();
    assert_eq!(history, 79);
    assert_eq!(snapshots, 79);
}

#[test]
fn refresh_archived_pending_summary_preserves_immediate_policy_and_unavailable_text() {
    let scratch = prefrontal_core_store::ScratchDir::new("runner-head-archived-summary");
    let path = scratch.path().join("core.sqlite");
    let (store, binding) = setup_with_scratch(scratch);
    let sql = rusqlite::Connection::open(path).unwrap();
    for generation in 1..=80 {
        sql.execute("INSERT INTO runner_head_journal (agent_id,generation,effects_json,immediate,archived,archived_outcome,archived_policy,
            archived_requested_at_ms,archived_immediate,archived_snapshot_key)
            VALUES (?1,?2,'{}',0,1,?3,'on_prefix_rebuild',?2,?4,'')",
            rusqlite::params![binding.agent_id,generation,if generation == 2 { "unknown" } else { "accepted" }, generation == 1]).unwrap();
    }
    let rollup = |floor| {
        store
            .typed_runner_head_history_pending_after(&binding.agent_id, floor)
            .unwrap()
            .unwrap()
    };
    let waiting = rollup(0);
    assert_eq!(
        (waiting.count, waiting.requested_at_ms, waiting.policy),
        (80, Some(1), Policy::Immediately)
    );
    let waiting = rollup(1);
    assert_eq!(
        (waiting.count, waiting.requested_at_ms, waiting.policy),
        (79, Some(2), Policy::OnPrefixRebuild)
    );
    let history = store
        .typed_runner_head_history(&binding.agent_id, Some(2), 1)
        .unwrap();
    assert_eq!(history[0].projection.snapshot, TextSnapshot::Unavailable);
}

#[tokio::test]
async fn recomposing_a_legacy_plugin_plan_removes_its_tools_on_rebuild_even_if_plexus_is_down() {
    let (store, mut binding) = setup();
    let mut candidate = provider_flaps::composed(provider_flaps::Probe::Ready).await;
    let mut current = candidate.value.clone();
    // Only the already applied plan has a plugin; new plans do not compose grants.
    let tag = "plugin:cortexkit.notion/v1";
    current["tool_items"].as_array_mut().unwrap().push(json!({
        "provider": "plexus", "preset": "head", "params": {"tools":[tag]},
    }));
    current["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "provider": "plexus", "tools": [{"name":"notion_find_page", "capabilities":[tag]}],
        }));
    current["composition_digest"] =
        json!(core_module::fetch_plan::plan::jcs_digest(&current["composition"]).unwrap());
    binding.plan_identity = core_module::fetch_plan::plan::plan_identity(&current).unwrap();
    binding.plan = current;
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &binding.plan_identity, 1)
        .unwrap();
    candidate.provider_observations.insert(
        "plexus".into(),
        core_module::fetch_plan::provider::ProviderObservation::Unavailable {
            stage: "tool.catalog",
            error: "fixture timeout".into(),
        },
    );

    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
        .await
        .unwrap();
    let calls = runner.calls.lock().unwrap();
    assert_eq!(calls[0].1["policy"], "on_prefix_rebuild");
    assert!(!calls[0].1["plan"]["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["provider"] == "plexus"));
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let pass = Pass::load(&store, &binding).unwrap();
    assert!(pass.applied_body().unwrap()["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["provider"] == "plexus"));
    assert_eq!(pending_plan_changes(&typed_state(&store, "head")).0, 1);
}

fn internal_only_definitions() -> prefrontal_core_store::runner_head_typed::ToolDefinitions {
    ["a", "b"]
        .into_iter()
        .map(|name| {
            (
                name.to_owned(),
                json!({
                    "name": name,
                    "module": "provider",
                    "description": format!("Tool {name}"),
                    "schema": {"type":"object", "properties":{}},
                    "execution_mode": "sync",
                    "reply": {"max_ms": 30_000},
                    "version": "pin-one",
                }),
            )
        })
        .collect()
}

fn internal_only_composition(
    plan: &Value,
    catalog_digest: &str,
    definitions: &prefrontal_core_store::runner_head_typed::ToolDefinitions,
) -> crate::fetch_plan::plan::FetchPlan {
    let mut composition = composed_with_catalog(plan, catalog_digest);
    composition.tool_definitions = definitions.clone();
    composition
}

async fn applied_internal_only_fixture(
    runner: &NotesRunner,
) -> (
    AlfonsoCoreStore,
    RunnerHeadBinding,
    Value,
    prefrontal_core_store::runner_head_typed::ToolDefinitions,
) {
    let (store, binding) = setup();
    let mut applied = binding.plan.clone();
    applied["provider_bookkeeping"] = json!("applied");
    let definitions = internal_only_definitions();
    refresh_composed(
        &store,
        &binding,
        runner,
        &internal_only_composition(&applied, "catalog-one", &definitions),
        Some(Policy::Immediately),
        false,
        2,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    (store, binding, applied, definitions)
}

fn internal_only_candidate(
    applied: &Value,
    definitions: &prefrontal_core_store::runner_head_typed::ToolDefinitions,
) -> crate::fetch_plan::plan::FetchPlan {
    let mut candidate = applied.clone();
    candidate["composition"]["providers"][0]["catalog_digest"] = json!("catalog-two");
    candidate["provider_bookkeeping"] = json!("recomposed");
    internal_only_composition(&candidate, "catalog-two", definitions)
}

#[tokio::test]
async fn internal_only_refresh_applies_now_without_a_waiting_change() {
    let runner = notes_runner(vec![
        accepted(1, Policy::Immediately),
        baseline_reply(1, 1, None),
        accepted(2, Policy::Immediately),
    ]);
    let (store, binding, applied, definitions) = applied_internal_only_fixture(&runner).await;
    let mut changed_pins = definitions.clone();
    changed_pins.get_mut("a").unwrap()["version"] = json!("pin-two");
    let outcome = refresh_composed(
        &store,
        &binding,
        &runner,
        &internal_only_candidate(&applied, &changed_pins),
        None,
        false,
        3,
    )
    .await
    .unwrap();

    assert_eq!(outcome.status["policy"], "immediately");
    assert_eq!(pending_plan_changes(&outcome.status), (0, None));
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let pending = pending_changes(&store, &binding).await.unwrap();
    assert_eq!(pending["pending"], false);
    assert_eq!(pending["applied_generation"], 1);
    assert_eq!(
        pending_model_changes(&store, &binding).unwrap().0,
        0,
        "agent details and restart-window totals must not count this generation"
    );
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.last().unwrap().1["policy"], "immediately");
}

#[tokio::test]
async fn mail_only_refresh_does_not_replace_a_running_turns_prompt() {
    let mut active_reply = accepted(2, Policy::Immediately).unwrap();
    active_reply["run_in_progress"] = json!(true);
    let runner = notes_runner(vec![
        accepted(1, Policy::Immediately),
        baseline_reply(1, 1, None),
        Ok(active_reply),
    ]);
    let (store, binding) = setup();
    let mut applied = binding.plan.clone();
    applied["system_text_items"] = json!([{"provider":prefrontal_core::MODULE_ID,"params":{}}]);
    let definitions = internal_only_definitions();
    refresh_composed(
        &store,
        &binding,
        &runner,
        &internal_only_composition(&applied, "catalog-one", &definitions),
        Some(Policy::Immediately),
        false,
        2,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let mut candidate = applied.clone();
    candidate["system_text_items"][0]["params"]["head_selection"] = json!({
        "version":1, "capabilities":{}, "runner_providers_only":true, "mail":{"plexus":"mail_gmail"}
    });
    let outcome = refresh_composed(
        &store,
        &binding,
        &runner,
        &internal_only_composition(&candidate, "catalog-one", &definitions),
        None,
        false,
        3,
    )
    .await
    .unwrap();
    assert_eq!(outcome.status["policy"], "immediately");
    assert_eq!(outcome.status["reply"]["run_in_progress"], true);
    assert_eq!(outcome.status["reply"]["applies_from_next_run"], true);
    let calls = runner.runner.calls.lock().unwrap();
    let (_, sent) = calls.last().unwrap();
    assert_eq!(sent["policy"], "immediately");
    assert_eq!(
        store
            .typed_runner_head("head")
            .unwrap()
            .unwrap()
            .state
            .observed_applied_generation(),
        1
    );

    // An ordinary text-item edit is still required, even when the selection includes Mail.
    let snapshot =
        |plan: &Value, text: &str| json!([{"item":plan["system_text_items"][0],"text":text}]);
    assert!(!refresh_required(&applied, &candidate));
    assert!(!same_ordered_system_text(
        &snapshot(&applied, "Earlier text."),
        &snapshot(&candidate, "Later text.")
    ));
    let mut ordinary = applied.clone();
    ordinary["system_text_items"][0]["params"]["role"] = json!("changed");
    candidate["system_text_items"][0]["params"]["role"] = json!("changed");
    for changed in [&ordinary, &candidate] {
        assert!(refresh_required(&applied, changed));
        assert!(!same_ordered_system_text(
            &snapshot(&applied, "Same text."),
            &snapshot(changed, "Same text.")
        ));
    }
}

#[tokio::test]
async fn turn_end_word_only_refresh_is_internal_only() {
    // `turn_end_word` is display data the runner never sends to the model, so
    // a plan that only gains it changes no model-visible byte: it applies at
    // the next run start and never waits as a cache-breaking change.
    let runner = notes_runner(vec![
        accepted(1, Policy::Immediately),
        baseline_reply(1, 1, None),
        accepted(2, Policy::Immediately),
    ]);
    let (store, binding, applied, definitions) = applied_internal_only_fixture(&runner).await;
    let mut candidate = applied.clone();
    candidate["turn_end_word"] = json!(crate::fetch_plan::plan::SAY_TURN_END_WORD);
    let outcome = refresh_composed(
        &store,
        &binding,
        &runner,
        &internal_only_composition(&candidate, "catalog-one", &definitions),
        None,
        false,
        3,
    )
    .await
    .unwrap();

    assert_eq!(outcome.status["policy"], "immediately");
    assert_eq!(pending_plan_changes(&outcome.status), (0, None));
    let request = store
        .typed_runner_head_journal("head", 2)
        .unwrap()
        .unwrap()
        .request
        .unwrap();
    assert_eq!(
        request.urgency_cause.as_deref(),
        Some(prefrontal_core_store::runner_head_typed::INTERNAL_ONLY_CAUSE)
    );
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(
        pending_changes(&store, &binding).await.unwrap()["pending"],
        false
    );
    let calls = runner.runner.calls.lock().unwrap();
    let (_, sent) = calls.last().unwrap();
    assert_eq!(sent["policy"], "immediately");
}

#[tokio::test]
async fn apply_now_internal_only_refresh_does_not_show_a_waiting_change() {
    let runner = notes_runner(vec![
        accepted(1, Policy::Immediately),
        baseline_reply(1, 1, None),
        accepted(2, Policy::Immediately),
    ]);
    let (store, binding, applied, definitions) = applied_internal_only_fixture(&runner).await;
    let mut candidate = applied.clone();
    candidate["cache"] = json!({"keep_warm":"hours"});
    let mut changed_pins = definitions.clone();
    changed_pins.get_mut("a").unwrap()["version"] = json!("pin-two");
    let outcome = refresh_composed(
        &store,
        &binding,
        &runner,
        &internal_only_composition(&candidate, "catalog-two", &changed_pins),
        None,
        false,
        3,
    )
    .await
    .unwrap();

    assert_eq!(outcome.status["policy"], "immediately");
    assert_eq!(pending_plan_changes(&outcome.status), (0, None));
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(
        pending_changes(&store, &binding).await.unwrap()["pending"],
        false
    );
}

#[tokio::test]
async fn internal_only_refresh_waits_behind_pending_plan_notes() {
    let mut pending_notes = baseline_reply(2, 1, Some(2)).unwrap();
    pending_notes["baseline"]["pending"]["policy"] = json!("notes_until_rebuild");
    let runner = notes_runner(vec![
        accepted(1, Policy::Immediately),
        baseline_reply(1, 1, None),
        accepted(2, Policy::NotesUntilRebuild),
        Ok(pending_notes),
        accepted(3, Policy::NotesUntilRebuild),
    ]);
    let (store, binding, applied, definitions) = applied_internal_only_fixture(&runner).await;
    *runner.text.lock().unwrap() = "Keep this paragraph.\n\nNew instructions.".into();
    let mut visible = applied.clone();
    visible["provider_bookkeeping"] = json!("visible-change");
    visible["system_text_items"][0]["params"]["revision"] = json!("new");
    refresh_composed(
        &store,
        &binding,
        &runner,
        &internal_only_composition(&visible, "catalog-one", &definitions),
        None,
        false,
        3,
    )
    .await
    .unwrap();
    let pending = store.typed_runner_head_journal("head", 2).unwrap().unwrap();
    assert!(pending.request.unwrap().system_note.is_some());

    *runner.text.lock().unwrap() = "Keep this paragraph.\n\nOld paragraph.".into();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let outcome = refresh_composed(
        &store,
        &binding,
        &runner,
        &internal_only_candidate(&applied, &definitions),
        None,
        false,
        4,
    )
    .await
    .unwrap();

    assert_eq!(outcome.status["policy"], "notes_until_rebuild");
    assert_eq!(pending_plan_changes(&outcome.status).0, 2);
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(
        pending_changes(&store, &binding).await.unwrap()["pending"],
        true
    );
    assert_eq!(
        runner.runner.calls.lock().unwrap().last().unwrap().1["policy"],
        "notes_until_rebuild"
    );
}

#[tokio::test]
async fn model_facing_tool_changes_wait_instead_of_using_internal_only_refresh() {
    for change in [
        "description",
        "order",
        "provider_module",
        "execution_mode",
        "reply_timeout",
    ] {
        let runner = notes_runner(vec![
            accepted(1, Policy::Immediately),
            baseline_reply(1, 1, None),
            accepted(2, Policy::NotesUntilRebuild),
        ]);
        let (store, binding, applied, definitions) = applied_internal_only_fixture(&runner).await;
        let mut candidate = internal_only_candidate(&applied, &definitions);
        match change {
            "description" => {
                candidate.tool_definitions.get_mut("a").unwrap()["description"] =
                    json!("A different description")
            }
            "order" => candidate.value["composition"]["providers"][0]["tools"]
                .as_array_mut()
                .unwrap()
                .reverse(),
            "provider_module" => {
                candidate.value["tool_items"][0]["provider"] = json!("other-provider");
                candidate.value["composition"]["providers"][0]["provider"] =
                    json!("other-provider");
                for definition in candidate.tool_definitions.values_mut() {
                    definition["module"] = json!("other-provider");
                }
                candidate.provider_observations.insert(
                    "other-provider".into(),
                    crate::fetch_plan::provider::ProviderObservation::Available,
                );
            }
            "execution_mode" => {
                candidate.tool_definitions.get_mut("a").unwrap()["execution_mode"] = json!("async")
            }
            "reply_timeout" => {
                candidate.tool_definitions.get_mut("a").unwrap()["reply"]["max_ms"] = json!(60_000)
            }
            _ => unreachable!(),
        }
        let outcome = refresh_composed(&store, &binding, &runner, &candidate, None, false, 3)
            .await
            .unwrap();
        assert_eq!(outcome.status["policy"], "notes_until_rebuild", "{change}");
        assert_eq!(pending_plan_changes(&outcome.status).0, 1, "{change}");
    }
}

/// `plan` with the hooks of a module that isn't CortexKit's own, and what it may
/// replace.
fn with_module_hooks(plan: &Value) -> Value {
    let items = json!([{"provider":"key-guard","preset":"head","params":{},"subscriptions":[
        {"hook":"pre_user","ops":["replace"],"on_unavailable":"refuse","budget_ms":500}]}]);
    let mut plan = plan.clone();
    plan["step_transform_items"] = items.clone();
    plan["composition"]["step_transform_items"] = items;
    plan["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider":"key-guard","tools":[]}));
    plan["user_grants"] = json!([{"module":"key-guard","hook":"pre_user"}]);
    plan
}

#[tokio::test]
async fn a_change_of_only_hooks_and_grants_applies_at_once() {
    let runner = notes_runner(vec![
        accepted(1, Policy::Immediately),
        baseline_reply(1, 1, None),
        accepted(2, Policy::Immediately),
        baseline_reply(2, 2, None),
        accepted(3, Policy::Immediately),
    ]);
    let (store, _, applied, definitions) = applied_internal_only_fixture(&runner).await;
    // The person allows the module, and then takes the yes away.
    for (plan, now) in [(with_module_hooks(&applied), 3), (applied.clone(), 4)] {
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        let outcome = refresh_composed(
            &store,
            &binding,
            &runner,
            &internal_only_composition(&plan, "catalog-one", &definitions),
            None,
            false,
            now,
        )
        .await
        .unwrap();
        assert_eq!(outcome.status["policy"], "immediately");
        assert_eq!(pending_plan_changes(&outcome.status), (0, None));
        let calls = runner.runner.calls.lock().unwrap();
        let (_, sent) = calls.last().unwrap();
        assert_eq!(sent["policy"], "immediately");
        assert_eq!(sent["plan"].get("user_grants"), plan.get("user_grants"));
    }
}

#[tokio::test]
async fn a_removal_joins_a_visible_change_that_already_waits() {
    let mut pending_notes = baseline_reply(2, 1, Some(2)).unwrap();
    pending_notes["baseline"]["pending"]["policy"] = json!("notes_until_rebuild");
    let runner = notes_runner(vec![
        accepted(1, Policy::Immediately),
        baseline_reply(1, 1, None),
        accepted(2, Policy::NotesUntilRebuild),
        Ok(pending_notes),
        accepted(3, Policy::NotesUntilRebuild),
    ]);
    let (store, binding, applied, definitions) = applied_internal_only_fixture(&runner).await;
    *runner.text.lock().unwrap() = "Keep this paragraph.\n\nNew instructions.".into();
    let mut visible = applied.clone();
    visible["system_text_items"][0]["params"]["revision"] = json!("new");
    for (plan, now) in [(with_module_hooks(&visible), 3), (visible.clone(), 4)] {
        let binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        let outcome = refresh_composed(
            &store,
            &binding,
            &runner,
            &internal_only_composition(&plan, "catalog-one", &definitions),
            None,
            false,
            now,
        )
        .await
        .unwrap();
        // Applying now would write the whole prompt cache again.
        assert_eq!(outcome.status["policy"], "notes_until_rebuild");
    }
    let calls = runner.runner.calls.lock().unwrap();
    let (_, sent) = calls.last().unwrap();
    assert!(sent["plan"].get("user_grants").is_none());
    assert_eq!(
        sent["plan"]["system_text_items"][0]["params"]["revision"],
        "new"
    );
}

#[tokio::test]
async fn refused_internal_only_refresh_falls_back_to_waiting() {
    let runner = notes_runner(vec![
        accepted(1, Policy::Immediately),
        baseline_reply(1, 1, None),
        Err(ErrorBody::new(
            "apply_refused",
            "try the normal waiting policy",
        )),
        accepted(2, Policy::NotesUntilRebuild),
    ]);
    let (store, binding, applied, definitions) = applied_internal_only_fixture(&runner).await;
    let outcome = refresh_composed(
        &store,
        &binding,
        &runner,
        &internal_only_candidate(&applied, &definitions),
        None,
        false,
        3,
    )
    .await
    .unwrap();

    assert_eq!(outcome.status["policy"], "notes_until_rebuild");
    assert_eq!(pending_plan_changes(&outcome.status), (1, Some(3)));
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(
        pending_changes(&store, &binding).await.unwrap()["pending"],
        true
    );
    let calls = runner.runner.calls.lock().unwrap();
    let refreshes = calls
        .iter()
        .filter(|(method, _)| method == "session.refresh")
        .collect::<Vec<_>>();
    assert_eq!(refreshes.len(), 3);
    assert_eq!(refreshes[1].1["policy"], "immediately");
    assert_eq!(refreshes[2].1["policy"], "notes_until_rebuild");
    assert_eq!(refreshes[1].1["generation"], 2);
    assert_eq!(refreshes[2].1["generation"], 2);
}
