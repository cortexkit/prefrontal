use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use prefrontal_base::basal_core_client::{BasalCoreClient, BasalCoreDialer, InstanceRemoveParams};
use prefrontal_base::flow_relay::{FlowCallFailure, FlowRoute};
use prefrontal_base::route_open::RouteOpenFailure;
use prefrontal_core_store::catalog_flow::{mapped_id, ListedFlow, Need};
use prefrontal_core_store::catalog_reconcile::{RolloutSweHead, SweHeadRolloutOutcome};
use prefrontal_core_store::AlfonsoCoreStore;
use subc_protocol::ErrorBody;

use super::{
    publish_catalog, published_pins, unsaved_builtin_head, ManagerRuntime, HEAD, HEAD_MANIFEST,
};
use crate::persona_selection_test_support::package_pin_from_bytes;
use serde_json::{json, Value};

mod configured;
mod template_replay;

pub(super) struct Basal {
    store: Arc<AlfonsoCoreStore>,
    agent: String,
    refuse_docs: bool,
    refuse_removals: AtomicBool,
    calls: Mutex<Vec<Value>>,
    live: Mutex<BTreeSet<String>>,
    pending_docs_generation: Mutex<Option<u64>>,
    /// Refuse every ensure of this Basal package id with this error.
    refuse: Mutex<Option<(String, Value)>>,
    /// The `flow.templates` reply, or `None` to refuse the read.
    templates: Mutex<Option<Value>>,
}

struct Dialer(Arc<Basal>);

impl BasalCoreDialer for Dialer {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        Box::pin(async { Ok(self.0.clone() as Arc<dyn FlowRoute>) })
    }
}

impl FlowRoute for Basal {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            if request["method"] == "flow.templates" {
                return match &*self.templates.lock().unwrap() {
                    Some(templates) => {
                        Ok(serde_json::to_vec(&json!({"result": templates})).unwrap())
                    }
                    None => Err(FlowCallFailure::Refused(ErrorBody::new(
                        "not_permitted",
                        "Sample flow.templates refused",
                    ))),
                };
            }
            let params = &request["params"];
            let package = params["package"].as_str().unwrap();
            let docs = package == "cortexkit--flow-docs-proposals";
            assert_eq!(params["agent_id"], self.agent);
            self.calls.lock().unwrap().push(request.clone());
            if request["method"] == "flow.instance.remove" {
                assert!(package.starts_with("cortexkit--flow-"));
                if self.refuse_removals.load(Ordering::Relaxed) {
                    return Err(FlowCallFailure::Refused(ErrorBody::new(
                        "warming",
                        "Automations isn't ready to remove the flow copy yet",
                    )));
                }
                let removed = self.live.lock().unwrap().remove(package);
                if docs {
                    *self.pending_docs_generation.lock().unwrap() = None;
                }
                return Ok(serde_json::to_vec(&json!({"result": {
                    "flow_id": "catalog-copy", "generation": params["generation"],
                    "removed": removed, "seq": params["generation"],
                }}))
                .unwrap());
            }
            assert_eq!(request["method"], "flow.instance.ensure");
            assert_eq!(params["require_covered"], true);
            assert!(self.store.agent_configuration(&self.agent).unwrap().is_none_or(|row| row.persona_id == "swe-head"),
                "the rollout must not publish the catalog persona while a replacement is still being ensured");
            if let Some((refused, error)) = &*self.refuse.lock().unwrap() {
                if refused == package {
                    return Err(FlowCallFailure::Refused(
                        serde_json::from_value(error.clone()).unwrap(),
                    ));
                }
            }
            if docs {
                let mut pending = self.pending_docs_generation.lock().unwrap();
                if *pending == params["generation"].as_u64() {
                    return Err(FlowCallFailure::Refused(ErrorBody::new(
                        "generation_conflict",
                        "Sample earlier flagless ensure used this generation",
                    )));
                }
                if self.refuse_docs {
                    let sample: Value = serde_json::from_str(include_str!(
                        "../../../../../../../test-vectors/basal-reader-checks/catalog-flows-require-covered-v1/ensure-require-covered-refused-revoked.json"
                    ))
                    .unwrap();
                    let mut error = sample["response"]["error"].clone();
                    error["detail"]["package"] = json!(package);
                    return Err(FlowCallFailure::Refused(
                        serde_json::from_value(error).unwrap(),
                    ));
                }
                *pending = None;
            }
            let sample: Value = serde_json::from_str(include_str!(
                "../../../../../../../test-vectors/basal-reader-checks/catalog-flows-require-covered-v1/ensure-require-covered.json"
            ))
            .unwrap();
            let mut response = sample["response"].clone();
            response["result"]["generation"] = params["generation"].clone();
            response["result"]["seq"] = params["generation"].clone();
            self.live.lock().unwrap().insert(package.to_owned());
            Ok(serde_json::to_vec(&response).unwrap())
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

pub(super) fn basal(
    runtime: &ManagerRuntime,
    agent: &str,
    refuse_docs: bool,
) -> (BasalCoreClient, Arc<Basal>) {
    let basal = Arc::new(Basal {
        store: runtime.store.clone(),
        agent: agent.into(),
        refuse_docs,
        refuse_removals: AtomicBool::new(false),
        calls: Mutex::default(),
        live: Mutex::default(),
        pending_docs_generation: Mutex::default(),
        refuse: Mutex::default(),
        templates: Mutex::new(Some(json!({"templates": []}))),
    });
    (BasalCoreClient::new(Arc::new(Dialer(basal.clone()))), basal)
}

#[tokio::test]
async fn swe_head_rollout_waits_for_uncovered_flow_and_withdraws_staged_copy() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    // Reserve above the generation used by an earlier ensure without
    // require_covered, even if its card is still pending at Basal.
    runtime
        .store
        .with_board_write_for_test(|c| {
            c.execute(
        "INSERT INTO agent_catalog_flow_desired(agent_id,package,desired,generation,answered)
         VALUES (?1,'@cortexkit/flow-docs-proposals','off',7,1)",
        [&agent],
    )
        })
        .unwrap();
    let (client, refused) = basal(&runtime, &agent, true);
    *refused.pending_docs_generation.lock().unwrap() = Some(7);
    runtime.rollout_swe_head_catalog(&consumer, &client).await;

    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    assert!(!runtime.store.catalog_plan_is_pending(&agent).unwrap());
    assert!(!runtime
        .take_runner_head_recompose_requests_for_test()
        .contains(&agent));
    let ensure = |package: &str, generation| {
        json!({
            "method": "flow.instance.ensure",
            "params": {"agent_id": agent, "package": package,
                "generation": generation, "require_covered": true},
        })
    };
    {
        let calls = refused.calls.lock().unwrap();
        assert_eq!(
            calls[..2],
            [
                ensure("cortexkit--flow-board-tidy", 1),
                ensure("cortexkit--flow-docs-proposals", 8),
            ]
        );
        assert_eq!(
            calls[2],
            json!({
                "method": "flow.instance.remove",
                "params": {"agent_id": agent, "package": "cortexkit--flow-board-tidy", "generation": 2},
            })
        );
        assert_eq!(calls.len(), 3, "withdraw only the ensured board-tidy copy");
    }
    assert_eq!(*refused.pending_docs_generation.lock().unwrap(), Some(7));
    assert!(
        refused.live.lock().unwrap().is_empty(),
        "no catalog copy may remain live after a refused move"
    );

    let (client, approved) = basal(&runtime, &agent, false);
    *approved.pending_docs_generation.lock().unwrap() = Some(7);
    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    let installed = consumer.installed_packages();
    let target = installed.persona(HEAD).unwrap();
    let required = target
        .listed_flows()
        .into_iter()
        .filter(|flow| flow.need != Need::Optional)
        .count();
    let calls = approved.calls.lock().unwrap();
    assert_eq!(calls.len(), required);
    assert_eq!(
        calls[..2],
        [
            ensure("cortexkit--flow-board-tidy", 3),
            ensure("cortexkit--flow-docs-proposals", 9),
        ]
    );
    let selection = runtime.store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(selection.persona_id, HEAD);
    assert_eq!(
        selection.persona_incarnation,
        installed.persona_pin(HEAD).unwrap().incarnation
    );
    assert!(runtime
        .take_runner_head_recompose_requests_for_test()
        .contains(&agent));
}

#[tokio::test]
async fn swe_head_rollout_refusal_keeps_both_builtin_copies_and_records_reason() {
    use prefrontal_base::persona::revision::{
        SourceLayerDigest, SourceLayerKind, SourceRevisionPayload,
    };
    use prefrontal_core_store::{
        PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite,
    };

    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let board_id = super::flows::confirm_running_copies(&runtime, &agent);
    let payload = SourceRevisionPayload {
        schema: prefrontal_base::persona::PERSONA_SOURCE_REVISION_V1.into(),
        role: "swe-head".into(),
        layers: vec![SourceLayerDigest {
            tier: "registry".into(),
            logical_path: "personas/swe-head".into(),
            sha256: "19".repeat(32),
            source_kind: Some(SourceLayerKind::Embedded),
        }],
        manifest: json!({"flows":[
            {"package":"board-tidy","version":9,"winning_tier":"registry"},
            {"package":"docs-proposals","version":3,"winning_tier":"registry",
             "instance":{"params":{"project_id":"$project_id"}}}
        ]}),
        extends: vec![],
        skills: vec![],
        catalog_pin: None,
    };
    let old = payload.source_revision_hash();
    let target = format!("agent:{agent}");
    runtime
        .store
        .commit_persona_activation(&PersonaActivationInput {
            actor_subject: "operator".into(),
            actor_id: "fixture".into(),
            selector: target.clone(),
            reason: "seed the applied persona".into(),
            created_at: 4,
            changes: vec![PersonaPointerWrite {
                target: target.clone(),
                role: payload.role.clone(),
                source_revision_hash: old.clone(),
            }],
            expected_active: None,
            revisions: vec![PersonaRevisionWrite {
                source_revision_hash: old.clone(),
                role: payload.role.clone(),
                payload_json: payload.canonical_json(),
                template_bundle_json: "{}".into(),
                created_at: 4,
            }],
            renders: vec![],
            fail_after_pointer_writes: None,
        })
        .unwrap();
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    let (client, refused) = basal(&runtime, &agent, true);
    refused.refuse_removals.store(true, Ordering::Relaxed);

    runtime.rollout_swe_head_catalog(&consumer, &client).await;

    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    assert!(!runtime.store.has_covered_swe_head_rollout(&agent).unwrap());
    let Err(error) = runtime.capture_head_plan_input(&agent, root) else {
        panic!("a plan rebuild bypassed the guarded rollout");
    };
    assert_eq!(error.code, "persona_not_ready");
    assert!(!runtime.store.catalog_plan_is_pending(&agent).unwrap());
    assert_eq!(
        runtime.store.active_persona_revision(&target).unwrap(),
        Some(old)
    );
    let board = runtime.store.flow_instance(&board_id).unwrap().unwrap();
    assert_eq!(board.declared_version, Some(9));
    assert_eq!(board.confirmed_version, Some(9));
    let bindings = runtime.store.persona_flow_bindings(&agent).unwrap();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0].flow_id, "fixture-docs-copy");
    assert_eq!(*refused.pending_docs_generation.lock().unwrap(), None);

    let report = || {
        runtime.store.with_board_write_for_test(|c| c.query_row(
            "SELECT flow_package,flow_error_code,reason,cleanup_state FROM swe_head_catalog_rollout WHERE agent_id=?1",
            [&agent], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, Option<String>>(3)?)),
        )).unwrap()
    };
    let mut expected = (
        "@cortexkit/flow-docs-proposals".to_owned(),
        "catalog_copy_not_covered".to_owned(),
        "revoked".to_owned(),
        Some("withdrawing".to_owned()),
    );
    assert_eq!(
        report(),
        expected,
        "record the refusal even while cleanup is pending"
    );
    assert_eq!(
        runtime.store.staged_swe_head_rollouts().unwrap(),
        [agent.clone()]
    );

    refused.refuse_removals.store(false, Ordering::Relaxed);
    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    assert!(runtime.store.staged_swe_head_rollouts().unwrap().is_empty());
    expected.3 = None;
    assert_eq!(report(), expected);
}

#[tokio::test]
async fn swe_head_rollout_starts_at_startup() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    assert!(consumer.installed_packages().persona(HEAD).is_some());
    assert!(runtime.store.catalog_has_applied_read());

    let following = runtime.follow_catalog_plan_changes(&consumer);
    tokio::pin!(following);
    assert!(futures_util::poll!(following).is_pending());
    assert!(
        runtime
            .store
            .with_board_write_for_test(|c| c.query_row(
                "SELECT EXISTS(SELECT 1 FROM swe_head_catalog_rollout WHERE agent_id=?1)",
                [&agent],
                |row| row.get::<_, bool>(0),
            ))
            .unwrap(),
        "the first applied install read starts the automatic move"
    );
    // No Automations here confirms coverage, so the Fonso keeps the built-in persona.
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
}

#[tokio::test]
async fn swe_head_rollout_restart_withdraws_interrupted_copies_before_ensuring_again() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    let (client, basal) = basal(&runtime, &agent, false);

    let inputs = runtime.store.catalog_plan_inputs(&agent).unwrap();
    let incoming = [
        "@cortexkit/flow-board-tidy",
        "@cortexkit/flow-docs-proposals",
    ]
    .map(|package| ListedFlow {
        package: package.into(),
        need: Need::Mandatory,
    });
    let change = RolloutSweHead {
        agent_id: &agent,
        expected: &inputs,
        fallback_persona: "swe-head",
        incarnation: "fixture-pin",
        version: "1.2.1",
        incoming_flows: &incoming,
        template_flows: &[],
        item_renames: &[],
        projection_version: runtime.store.catalog_projection_version().1,
        now: 20,
    };
    let SweHeadRolloutOutcome::Done(staged) =
        runtime.store.stage_swe_head_rollout(&change).unwrap()
    else {
        panic!("expected a stage")
    };
    let board = mapped_id(&staged[0].package).unwrap();
    assert!(runtime
        .store
        .mark_swe_head_rollout_ensure_sent(&agent, &staged[0])
        .unwrap());
    assert!(client
        .catalog_instance_ensure_covered(&InstanceRemoveParams {
            agent_id: agent.clone(),
            package: board.clone(),
            generation: staged[0].generation.try_into().unwrap(),
        })
        .await
        .unwrap()
        .covered_by_catalog_install());
    assert!(basal.live.lock().unwrap().contains(&board));

    // The first pass after interruption cannot prove the copy stopped. It
    // must not start any new ensures while the withdrawal is still pending.
    basal.refuse_removals.store(true, Ordering::Relaxed);
    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    assert!(basal.live.lock().unwrap().contains(&board));
    assert_eq!(basal.calls.lock().unwrap().len(), 2);

    basal.refuse_removals.store(false, Ordering::Relaxed);
    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    let calls = basal.calls.lock().unwrap();
    assert_eq!(
        calls[1], calls[2],
        "replay exactly the same withdrawal after a refusal"
    );
    assert_eq!(calls[2]["method"], "flow.instance.remove");
    assert_eq!(calls[2]["params"]["generation"], 2);
    assert_eq!(calls[3]["method"], "flow.instance.ensure");
    assert_eq!(calls[3]["params"]["package"], board);
    assert_eq!(calls[3]["params"]["generation"], 3);
    assert_eq!(
        runtime
            .store
            .agent_configuration(&agent)
            .unwrap()
            .unwrap()
            .persona_id,
        HEAD
    );
}

const CI_WATCH: &str = "@cortexkit/flow-github-ci-watch";
const CI_WATCH_ID: &str = "cortexkit--flow-github-ci-watch";
const DOCS: &str = "@cortexkit/flow-docs-proposals";
const DOCS_ID: &str = "cortexkit--flow-docs-proposals";

/// Automations' answer to an ensure with `require_covered` for a flow whose
/// settings have no defaults.
fn template_refusal(package: &str) -> Value {
    refused_sample(
        include_str!("../../../../../../../test-vectors/basal-reader-checks/catalog-flows-require-covered-v1/ensure-require-covered-refused-template.json"),
        package,
    )
}

fn revoked_refusal(package: &str) -> Value {
    refused_sample(
        include_str!("../../../../../../../test-vectors/basal-reader-checks/catalog-flows-require-covered-v1/ensure-require-covered-refused-revoked.json"),
        package,
    )
}

fn refused_sample(sample: &str, package: &str) -> Value {
    let sample: Value = serde_json::from_str(sample).unwrap();
    let mut error = sample["response"]["error"].clone();
    error["detail"]["package"] = json!(package);
    error
}

/// Automations' answer to an ensure without `require_covered` for the same
/// kind of flow.
fn has_params_refusal(_: &str) -> Value {
    json!({"code": "package_has_params", "message": "Sample this flow takes settings with no defaults"})
}

fn desired_row(
    runtime: &ManagerRuntime,
    agent: &str,
    package: &str,
) -> (String, bool, Option<String>) {
    runtime
        .store
        .with_board_write_for_test(|c| {
            c.query_row(
                "SELECT desired,answered,last_error_code FROM agent_catalog_flow_desired
                 WHERE agent_id=?1 AND package=?2",
                [agent, package],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        })
        .unwrap()
}

async fn assert_template_skipped(refusal: fn(&str) -> Value) {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    let (client, basal) = basal(&runtime, &agent, false);
    *basal.refuse.lock().unwrap() = Some((CI_WATCH_ID.into(), refusal(CI_WATCH_ID)));

    runtime.rollout_swe_head_catalog(&consumer, &client).await;

    let selection = runtime.store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(selection.persona_id, HEAD);
    assert!(runtime.store.has_covered_swe_head_rollout(&agent).unwrap());
    assert!(runtime
        .take_runner_head_recompose_requests_for_test()
        .contains(&agent));
    {
        let calls = basal.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .all(|call| call["method"] == "flow.instance.ensure"),
            "Basal kept no copy of the template, so there is nothing to remove: {calls:?}"
        );
        assert_eq!(
            calls
                .iter()
                .filter(|call| call["params"]["package"] == CI_WATCH_ID)
                .count(),
            1
        );
    }
    {
        let live = basal.live.lock().unwrap();
        assert!(!live.contains(CI_WATCH_ID));
        assert!(live.contains("cortexkit--flow-board-tidy") && live.contains(DOCS_ID));
    }
    assert_eq!(
        desired_row(&runtime, &agent, CI_WATCH),
        ("absent".into(), true, Some("template".into())),
        "record the template as skipped, with no copy left on"
    );
    let statuses = runtime.store.catalog_flow_status(&agent).unwrap();
    let status = statuses.get(CI_WATCH).unwrap();
    assert!(
        status.error.is_none() && status.state.is_none(),
        "a skipped template is not a failed setup"
    );

    // Catalog flow reconciliation after the move must not turn the template
    // back on and ask Automations again.
    let sent = basal.calls.lock().unwrap().len();
    runtime
        .drain_swe_head_rollout_removals(&agent, &client)
        .await
        .unwrap();
    assert_eq!(basal.calls.lock().unwrap().len(), sent);
    assert_eq!(desired_row(&runtime, &agent, CI_WATCH).0, "absent");
}

#[tokio::test]
async fn swe_head_rollout_skips_flow_template_refused_as_not_covered() {
    assert_template_skipped(template_refusal).await;
}

#[tokio::test]
async fn swe_head_rollout_skips_flow_template_refused_as_package_has_params() {
    assert_template_skipped(has_params_refusal).await;
}

/// Automations' answer when a flow's file or other grant takes its scope from
/// a setting: it checks install coverage before template eligibility.
fn bound_refusal(package: &str) -> Value {
    let mut error = template_refusal(package);
    error["detail"]["reason"] = json!("bound");
    error
}

#[tokio::test]
async fn swe_head_rollout_skips_flow_template_refused_as_bound() {
    assert_template_skipped(bound_refusal).await;
}

const BOARD: &str = "@cortexkit/flow-board-tidy";
const WATCH_FILE: &str = "@cortexkit/flow-watch-file";
const CHECK_IN: &str = "@cortexkit/flow-daily-check-in";

/// The published pins, except that the SWE head lists only board-tidy
/// (through persona-base), docs-proposals, watch-file and the daily check-in.
fn check_in_pins(root: &std::path::Path) -> Vec<Value> {
    let pin = |manifest: &[u8], prompt: &[u8], direct, flows: &[(&str, &str, &str)]| {
        let mut manifest: Value = serde_json::from_slice(manifest).unwrap();
        let packages = manifest["requires"]["packages"].as_object_mut().unwrap();
        packages.retain(|name, _| name.starts_with("@cortexkit/persona-"));
        for (flow, version, _) in flows {
            packages.insert((*flow).into(), json!(version));
        }
        manifest["body"]["flows"] = flows
            .iter()
            .map(|(flow, _, need)| json!({"flow": flow, "need": need}))
            .collect();
        package_pin_from_bytes(
            root,
            &serde_json::to_vec(&manifest).unwrap(),
            prompt,
            direct,
        )
    };
    let mut pins = published_pins(root);
    assert_eq!(pins[0]["name"], "@cortexkit/persona-base");
    pins[0] = pin(
        include_bytes!("../fixtures/personas-1216-release/persona-base/ck.json"),
        include_bytes!("../fixtures/personas-1216-release/persona-base/PROMPT.md"),
        false,
        &[(BOARD, "=5.0.0", "mandatory")],
    );
    assert_eq!(pins[1]["name"], HEAD);
    pins[1] = pin(
        HEAD_MANIFEST,
        include_bytes!("../fixtures/personas-1216-release/persona-swe-head/PROMPT.md"),
        true,
        &[
            (DOCS, "=1.0.0", "mandatory"),
            (WATCH_FILE, "=5.0.0", "mandatory"),
            (CHECK_IN, "=2.0.0", "recommended"),
        ],
    );
    pins
}

/// One `flow.templates` row for a catalog flow with these settings.
fn template_row(package: &str, params: Value) -> Value {
    json!({
        "name": mapped_id(package).unwrap(), "version": 1, "title": null, "purpose": null,
        "params": params, "requires": {"modules": []},
    })
}

fn ensured(basal: &Basal) -> Vec<String> {
    basal
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "flow.instance.ensure")
        .map(|call| call["params"]["package"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn swe_head_rollout_ensures_only_flows_whose_settings_all_have_defaults() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &check_in_pins(root)).await;
    let listed: BTreeSet<_> = consumer
        .installed_packages()
        .persona(HEAD)
        .unwrap()
        .listed_flows()
        .into_iter()
        .filter(|flow| flow.need != Need::Optional)
        .map(|flow| flow.package)
        .collect();
    assert_eq!(
        listed,
        [BOARD, DOCS, WATCH_FILE, CHECK_IN].map(String::from).into()
    );
    let (client, basal) = basal(&runtime, &agent, false);
    // Basal answers `required: true` for every setting, even a defaulted one.
    *basal.templates.lock().unwrap() = Some(json!({"templates": [
        template_row(BOARD, json!([])),
        template_row(DOCS, json!([])),
        template_row(WATCH_FILE, json!([{"name": "path", "type": "path", "required": true}])),
        template_row(CHECK_IN, json!([
            {"name": "at", "type": "cron", "required": true, "default": "0 9 * * 1-5"},
            {"name": "zone", "type": "tz", "required": true, "default": "UTC"},
        ])),
    ]}));

    runtime.rollout_swe_head_catalog(&consumer, &client).await;

    let selection = runtime.store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(selection.persona_id, HEAD);
    assert!(runtime.store.has_covered_swe_head_rollout(&agent).unwrap());
    let mut sent = ensured(&basal);
    sent.sort();
    let mut expected = [BOARD, DOCS, CHECK_IN].map(|package| mapped_id(package).unwrap());
    expected.sort();
    assert_eq!(sent, expected, "no ensure is sent for watch-file");
    assert_eq!(
        desired_row(&runtime, &agent, WATCH_FILE),
        ("absent".into(), true, Some("template".into())),
    );
}

#[tokio::test]
async fn swe_head_rollout_moves_nobody_without_flow_templates() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    let (client, basal) = basal(&runtime, &agent, false);
    *basal.templates.lock().unwrap() = None;

    runtime.rollout_swe_head_catalog(&consumer, &client).await;

    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    assert!(basal.calls.lock().unwrap().is_empty(), "nothing is ensured");
    assert!(runtime.store.staged_swe_head_rollouts().unwrap().is_empty());
    let (reason, flows) = runtime
        .store
        .with_board_write_for_test(|c| {
            c.query_row(
                "SELECT reason,(SELECT count(*) FROM agent_catalog_flow_desired WHERE agent_id=?1)
                 FROM swe_head_catalog_rollout WHERE agent_id=?1",
                [&agent],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
        })
        .unwrap();
    assert_eq!(reason, "flow_templates");
    assert_eq!(flows, 0, "nothing is staged");
}

#[tokio::test]
async fn swe_head_rollout_still_ensures_replacement_listed_as_template() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    let (client, basal) = basal(&runtime, &agent, false);
    *basal.templates.lock().unwrap() = Some(json!({"templates": [
        template_row(DOCS, json!([{"name": "project_id", "type": "string", "required": true}])),
    ]}));
    *basal.refuse.lock().unwrap() = Some((DOCS_ID.into(), template_refusal(DOCS_ID)));

    runtime.rollout_swe_head_catalog(&consumer, &client).await;

    assert!(ensured(&basal).iter().any(|package| package == DOCS_ID));
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    assert_ne!(desired_row(&runtime, &agent, DOCS).0, "absent");
}

/// The refusal aborts the move: the built-in copies keep running and every
/// staged catalog copy is withdrawn.
async fn assert_refusal_aborts(
    package: &str,
    basal_package: &str,
    refusal: fn(&str) -> Value,
    recorded: Option<(&str, &str)>,
) {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let board_id = super::flows::confirm_running_copies(&runtime, &agent);
    let root = runtime.data_dir().unwrap();
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    let (client, basal) = basal(&runtime, &agent, false);
    *basal.refuse.lock().unwrap() = Some((basal_package.into(), refusal(basal_package)));

    runtime.rollout_swe_head_catalog(&consumer, &client).await;

    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    assert!(!runtime.store.has_covered_swe_head_rollout(&agent).unwrap());
    let board = runtime.store.flow_instance(&board_id).unwrap().unwrap();
    assert_eq!(board.declared_version, Some(9));
    assert_eq!(board.confirmed_version, Some(9));
    let bindings = runtime.store.persona_flow_bindings(&agent).unwrap();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0].flow_id, "fixture-docs-copy");
    assert!(
        basal.live.lock().unwrap().is_empty(),
        "no catalog copy may remain live after a refused move"
    );
    assert_ne!(desired_row(&runtime, &agent, package).0, "absent");
    if let Some((code, reason)) = recorded {
        let report = runtime
            .store
            .with_board_write_for_test(|c| {
                c.query_row(
                    "SELECT flow_package,flow_error_code,reason FROM swe_head_catalog_rollout WHERE agent_id=?1",
                    [&agent],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?)),
                )
            })
            .unwrap();
        assert_eq!(report, (package.into(), code.into(), reason.into()));
    }
}

#[tokio::test]
async fn swe_head_rollout_other_refusal_of_listed_flow_still_aborts() {
    assert_refusal_aborts(
        CI_WATCH,
        CI_WATCH_ID,
        revoked_refusal,
        Some(("catalog_copy_not_covered", "revoked")),
    )
    .await;
}

#[tokio::test]
async fn swe_head_rollout_replacement_refused_as_template_still_aborts() {
    assert_refusal_aborts(
        DOCS,
        DOCS_ID,
        template_refusal,
        Some(("catalog_copy_not_covered", "template")),
    )
    .await;
    assert_refusal_aborts(DOCS, DOCS_ID, has_params_refusal, None).await;
}

/// Wait until no move is staged and Basal has seen no new call for a while.
async fn settle(runtime: &ManagerRuntime, basal: &Basal) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut seen = usize::MAX;
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let calls = basal.calls.lock().unwrap().len();
        if calls == seen
            && calls > 0
            && runtime.store.staged_swe_head_rollouts().unwrap().is_empty()
        {
            return;
        }
        seen = calls;
        assert!(
            std::time::Instant::now() < deadline,
            "the move never settled"
        );
    }
}

#[tokio::test]
async fn swe_head_rollout_refusal_is_not_retried_on_its_own_install_reads() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let pins = published_pins(root);
    let fixture = crate::persona_selection_test_support::catalog_fixture(&runtime, root);
    fixture.publish(3, &pins).await;
    let (client, refused) = basal(&runtime, &agent, true);
    let ensures = || {
        let mut counts = std::collections::BTreeMap::<String, usize>::new();
        for call in refused.calls.lock().unwrap().iter() {
            if call["method"] == "flow.instance.ensure" {
                *counts
                    .entry(call["params"]["package"].as_str().unwrap().to_owned())
                    .or_default() += 1;
            }
        }
        counts
    };

    // No interval between passes, so only the remembered refusal can hold
    // back the second pass.
    let following = runtime.follow_catalog_plan_changes_with(
        &fixture.consumer,
        &client,
        std::time::Duration::ZERO,
    );
    tokio::pin!(following);
    tokio::select! {
        () = &mut following => panic!("the catalog plan follower stopped"),
        () = async {
            settle(&runtime, &refused).await;
            assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
            let first = ensures();
            assert_eq!(first.get(DOCS_ID), Some(&1), "{first:?}");

            // Another package's use report changes the locks, which wakes
            // the follower without changing the install generation.
            let projection = runtime.store.catalog_projection_version().1;
            fixture.publish_with_extra_lock(3, &pins).await;
            settle(&runtime, &refused).await;
            fixture.publish(3, &pins).await;
            settle(&runtime, &refused).await;
            assert!(
                runtime.store.catalog_projection_version().1 > projection,
                "each publication must have been read"
            );

            let after = ensures();
            assert_eq!(after, first, "nothing relevant changed, so nothing is ensured again");
            assert!(after.values().all(|count| *count == 1), "{after:?}");
        } => {}
    }
}
