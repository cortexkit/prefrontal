use super::*;
use crate::fetch_plan::plan::{self, PlanSpec};
use crate::flow_relay::FlowScopeDirectory;
use crate::persona_selection_test_support::{package_pin, publish_catalog};
use crate::runner_head::{AdoptRequest, ModelRef, RunnerHeadPort};
use crate::runner_head_runtime::{RunnerHeadPlanTarget, RunnerHeadStartBackend};
use async_trait::async_trait;
use prefrontal_base::{catalog_blob::digest, persona::catalog::loader::DEFAULT_HEAD_PERSONA};
use prefrontal_core_store::{runner_head::RunnerHeadBinding, AlfonsoCoreStore};
use std::sync::{Arc, Mutex};

mod board;
mod retention;
mod voice_handoff;

const HEAD: &str = "head-reader-test";
const READER: &str = "speech-bias";
const SESSION: &str = "ses_head_reader";

fn voice_modules() -> Vec<Value> {
    vec![
        json!({"module_id":READER,"capabilities":{"provides":[CAPABILITY, VOICE_FRONT_CAPABILITY]}}),
    ]
}
async fn voice_fixture() -> Fixture {
    let f = voice_runner_fixture();
    f.backend
        .store
        .set_agent_persona_ref(HEAD, Some(DEFAULT_HEAD_PERSONA), 2)
        .unwrap();
    let root = f.dir.path();
    let pin = package_pin(
        root,
        json!({
            "schema":"ck-package/v1", "name":DEFAULT_HEAD_PERSONA, "version":"1.0.0", "kind":"persona",
            "summary":"Voice reader fixture", "license":"MIT", "source":"https://example.test/personas",
            "requires":{"capabilities":[],"packages":{}},
            "body":{"prompt":"prompt.jinja","capabilities":[],"skills":[],"flows":[],"options":[
                {"id":"reply_style","title":"Replies","default":"while_working","values":[
                    {"id":"while_working","title":"While working","message_tool":"say"},
                    {"id":"end_of_turn","title":"End of turn","message_tool":"notify"}
                ]}
            ]}
        }),
        None,
        "Voice reader fixture.",
        true,
    );
    let catalog = publish_catalog(&f.runtime, root, &[pin]).await;
    let installed = catalog.installed_packages();
    let revision = installed.persona(DEFAULT_HEAD_PERSONA).unwrap().revision();
    let hash = &revision.source_revision_hash;
    let role = &revision.payload.role;
    let bundle = revision.template_bundle_json();
    let bundle_digest = digest(bundle.as_bytes());

    // Seed the active revision directly. Running the activation handler would
    // advance board cursors and queue writes that can run during read-only tests.
    let conn = rusqlite::Connection::open(root.join("store.sqlite")).unwrap();
    conn.execute(
        "INSERT INTO persona_source_content (digest, source_utf8) VALUES (?1, ?2)",
        [&bundle_digest, &bundle],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO persona_source_revision (source_revision_hash, role, payload_json, template_bundle_digest, created_at)
         VALUES (?1, ?2, ?3, ?4, 1)",
        [hash, role, &revision.payload.canonical_json(), &bundle_digest],
    ).unwrap();
    conn.execute(
        "INSERT INTO persona_activation_event (activation_id, actor_subject, actor_id, selector, created_at, reason)
         VALUES ('fixture-activation', 'operator', 'fixture', 'fixture', 1, 'fixture')",
        [],
    ).unwrap();
    conn.execute(
        "INSERT INTO persona_active_revision (target, role, source_revision_hash, activation_id, updated_at)
         VALUES (?1, ?2, ?3, 'fixture-activation', 1)",
        [&format!("agent:{HEAD}"), role, hash],
    ).unwrap();
    let mut binding = f.binding();
    let params = binding.plan["system_text_items"][0]["params"]
        .as_object_mut()
        .unwrap();
    params.insert("options".into(), json!({"reply_style":"while_working"}));
    params.insert("message_tool".into(), json!("say"));
    params.insert("options_revision".into(), json!(hash));
    replace_adopted_fixture_plan(&f, binding);
    assert!(f.runtime.bound_head_uses_say(&f.binding()).unwrap());
    f
}

fn replace_adopted_fixture_plan(f: &Fixture, mut binding: RunnerHeadBinding) {
    binding.plan_identity = plan::plan_identity(&binding.plan).unwrap();
    f.backend
        .store
        .record_runner_head_plan(&binding, 2)
        .unwrap();
    assert!(f
        .backend
        .store
        .mark_runner_head_adopted(HEAD, &binding.plan_identity, 2)
        .unwrap());
}

fn voice_runner_fixture() -> Fixture {
    let mut f = fixture();
    for group in [
        cortexkit_role_llm_runner::capabilities::FORK_ANSWER,
        cortexkit_role_llm_runner::capabilities::DELIVERY_ORDER,
    ] {
        declare(&mut f.backend.describe, group);
    }
    f
}

#[tokio::test]
async fn voice_front_refuses_a_bound_say_stamp_that_no_longer_matches_the_save() {
    use prefrontal_core_store::agent_configuration::{ApplyAgentConfiguration, ConfigurationActor};

    let f = voice_fixture().await;
    let installed = f.runtime.installed_packages();
    let incarnation = installed
        .persona_pin(DEFAULT_HEAD_PERSONA)
        .unwrap()
        .incarnation
        .as_deref();
    f.backend
        .store
        .apply_agent_configuration_with_options(
            ApplyAgentConfiguration {
                agent_id: HEAD,
                persona_id: DEFAULT_HEAD_PERSONA,
                persona_incarnation: incarnation,
                expected_revision: 0,
                updated_at_ms: 10,
                updated_by: ConfigurationActor::Person,
                request_key: "save-end-of-turn",
                changes: &[],
            },
            &[("reply_style".into(), "end_of_turn".into())].into(),
            &|| Ok(()),
        )
        .unwrap();
    assert_eq!(
        f.binding().plan["system_text_items"][0]["params"]["message_tool"],
        "say"
    );
    let refusal = f.voice(GRANT, 100).await.unwrap_err();
    assert_eq!(refusal.code, "voice_front_unavailable");
    assert_eq!(refusal.detail, Some(json!({"reason":"say_unavailable"})));
    assert!(f.backend.store.head_reader_list(None).unwrap().is_empty());
    assert_eq!(f.refreshes(), 0);
}

#[tokio::test]
async fn voice_front_refuses_a_retired_stamp_even_with_a_current_active_persona() {
    let f = voice_fixture().await;
    let mut binding = f.binding();
    let revision = binding.plan["system_text_items"][0]["params"]["options_revision"]
        .as_str()
        .unwrap();
    let conn = rusqlite::Connection::open(f.dir.path().join("store.sqlite")).unwrap();
    let inserted = conn.execute(
        "INSERT INTO persona_source_revision (source_revision_hash, role, payload_json, template_bundle_digest, created_at)
         SELECT 'fixture-retired-say', 'alfonso-say', payload_json, template_bundle_digest, created_at
         FROM persona_source_revision WHERE source_revision_hash = ?1",
        [revision],
    ).unwrap();
    assert_eq!(inserted, 1);
    binding.plan["system_text_items"][0]["params"]["options_revision"] =
        json!("fixture-retired-say");
    replace_adopted_fixture_plan(&f, binding);

    let refusal = f.voice(GRANT, 100).await.unwrap_err();
    assert_eq!(refusal.code, "voice_front_unavailable");
    assert_eq!(refusal.detail, Some(json!({"reason":"say_unavailable"})));
    assert_eq!(f.refreshes(), 0);
}

fn declare(describe: &mut Value, group: &str) {
    describe["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!(group));
    let (_, ops) = cortexkit_role_llm_runner::capabilities::GROUPS
        .iter()
        .find(|(name, _)| *name == group)
        .unwrap();
    describe["majors"][0]["ops"]
        .as_array_mut()
        .unwrap()
        .extend(ops.iter().map(|op| json!(op)));
}
fn modules() -> Vec<Value> {
    vec![json!({"module_id":READER,"capabilities":{"provides":[CAPABILITY]}})]
}
fn describe(readers: bool) -> Value {
    use cortexkit_role_llm_runner::{
        capabilities,
        describe::{Major, RoleDescribe},
    };
    let groups = if readers {
        vec![
            capabilities::PLANS,
            capabilities::SESSION_CHANGE,
            capabilities::APP_READERS,
        ]
    } else {
        vec![capabilities::PLANS, capabilities::SESSION_CHANGE]
    };
    let mut ops: Vec<String> = cortexkit_role_llm_runner::REQUIRED_OPS
        .iter()
        .map(|op| op.to_string())
        .collect();
    for (group, group_ops) in capabilities::GROUPS {
        if groups.contains(group) {
            ops.extend(group_ops.iter().map(|op| op.to_string()));
        }
    }
    json!(RoleDescribe::new(
        vec![Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            ops,
            "stable"
        )],
        "test"
    )
    .with_capabilities(groups.iter().map(|group| group.to_string()).collect())
    .with_session_capabilities_from("baseline"))
}

#[derive(Clone)]
struct Port {
    calls: Arc<Mutex<Vec<(String, Value)>>>,
    fail: Arc<Mutex<bool>>,
}
#[async_trait]
impl RunnerHeadPort for Port {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.calls
            .lock()
            .unwrap()
            .push((method.into(), params.clone()));
        if *self.fail.lock().unwrap() {
            return Err(ErrorBody::new(
                "runner_unavailable",
                "the stand-in runner is unreachable",
            ));
        }
        match method {
            "session.baseline" => Ok(
                json!({"state":"ready","baseline":{"accepted_generation":0,"applied_generation":0,"pending":null}}),
            ),
            "session.refresh" => Ok(
                json!({"accepted_generation":params["generation"],"pending":{"generation":params["generation"],"policy":params["policy"]},"run_in_progress":false,"applies_from_next_run":true}),
            ),
            _ => panic!("readers-only refresh called {method}"),
        }
    }
}
struct Backend {
    store: Arc<AlfonsoCoreStore>,
    port: Port,
    describe: Value,
    hold_on_target: bool,
}
#[async_trait]
impl RunnerHeadStartBackend for Backend {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        self.store.reconcile_session_scopes(2, 60_000).unwrap();
        if self.hold_on_target {
            self.store
                .inbox_dnd_set(
                    &prefrontal_core_store::inbox::DndLayerKey::MoveHold(HEAD.into()),
                    900000,
                    10,
                )
                .unwrap()
                .unwrap();
        }
        Ok(RunnerHeadPlanTarget {
            harness: "opencode2",
            native_session: SESSION.into(),
            root: request.project_root.clone().into(),
            port: Box::new(self.port.clone()),
            head_scope: self.store.resolve_head_scope(SESSION).unwrap(),
            describe: self.describe.clone(),
            runner_capabilities: crate::runner_head_runtime::runner_capabilities(&self.describe),
        })
    }
    async fn compose(
        &self,
        _: &AdoptRequest,
        _: &RunnerHeadPlanTarget,
        _: bool,
    ) -> Result<plan::FetchPlan, ErrorBody> {
        panic!("readers-only change recomposed prompt")
    }
    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        Ok(())
    }
    async fn register(&self, _: &RunnerHeadBinding) {}
}
struct Fixture {
    runtime: ManagerRuntime,
    backend: Backend,
    dir: prefrontal_test_support::ScratchDir,
}
fn fixture() -> Fixture {
    let dir = prefrontal_test_support::ScratchDir::new("head-reader");
    let path = dir.path().join("store.sqlite");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "head-reader",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let machine = store.ensure_local_machine_binding().unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES(?1,?1,'reader','head','project-reader',?2,'opencode2',?3,3,'live',1,1)",rusqlite::params![HEAD,machine.machine_id,format!("{{\"session\":\"{SESSION}\"}}")]).unwrap();
    conn.execute("INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms) VALUES(?1,'workspace','project-reader',?1,?1,1)",[HEAD]).unwrap();
    drop(conn);
    let model = ModelRef {
        provider: "anthropic".into(),
        model: "claude-opus-5-5".into(),
        variant: None,
        service_tier: None,
    };
    let spec = PlanSpec {
        runner_capabilities: plan::RunnerCapabilities {
            declares_app_readers: true,
            ..Default::default()
        },
        system_text_items: vec![plan::head_persona_item(&model.plan_model())],
        readers: vec!["app-server".into(), "context-provider".into()],
        ..Default::default()
    };
    let plan = plan::build_plan(&spec).unwrap();
    store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: HEAD.into(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode2".into(),
                native_session: SESSION.into(),
                project_root: dir.path().to_string_lossy().into(),
                model: json!(model),
                plan: plan.value,
                plan_identity: plan.identity.clone(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    store
        .mark_runner_head_adopted(HEAD, &plan.identity, 2)
        .unwrap();
    let runtime = ManagerRuntime::new_for_tests(
        store.clone(),
        dir.path().join("subc.json"),
        path,
        dir.path().to_owned(),
    );
    let backend = Backend {
        store,
        port: Port {
            calls: Default::default(),
            fail: Default::default(),
        },
        describe: describe(true),
        hold_on_target: false,
    };
    Fixture {
        runtime,
        backend,
        dir,
    }
}
impl Fixture {
    async fn call(
        &self,
        method: &str,
        call_id: Option<&str>,
        now: i64,
    ) -> Result<Value, ErrorBody> {
        self.runtime
            .head_reader_op_using(
                method,
                json!({"agent_id":HEAD,"purpose":"voice_front","call_id":call_id}),
                Some(AppRoute::Phone),
                &voice_modules(),
                now,
                &self.backend,
            )
            .await
    }
    async fn module_end_call(
        &self,
        module: &str,
        call_id: &str,
        now: i64,
    ) -> Result<Value, ErrorBody> {
        self.runtime
            .head_reader_op_with_clock(
                END,
                json!({"agent_id":HEAD,"purpose":"voice_front","call_id":call_id}),
                None,
                Some(module),
                &voice_modules(),
                &(|| now),
                &self.backend,
            )
            .await
    }
    async fn op(
        &self,
        op: &str,
        params: Value,
        route: Option<AppRoute>,
        now: i64,
    ) -> Result<Value, ErrorBody> {
        self.runtime
            .head_reader_op_using(op, params, route, &modules(), now, &self.backend)
            .await
    }
    async fn grant(&self, now: i64) -> Value {
        self.op(GRANT, json!({"agent_id":HEAD}), Some(AppRoute::Phone), now)
            .await
            .unwrap()
    }
    fn binding(&self) -> RunnerHeadBinding {
        self.backend
            .store
            .runner_head_binding(HEAD)
            .unwrap()
            .unwrap()
    }
    fn refreshes(&self) -> usize {
        self.backend
            .port
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "session.refresh")
            .count()
    }
    fn composed(&self, now: i64, supported: bool) -> Value {
        let mut spec = PlanSpec {
            runner_capabilities: crate::runner_head_runtime::runner_capabilities(
                &self.backend.describe,
            ),
            readers: vec!["app-server".into(), "context-provider".into()],
            ..Default::default()
        };
        compose_readers(&self.backend.store, HEAD, &mut spec, supported, now).unwrap();
        plan::build_plan(&spec).unwrap().value
    }
}

#[test]
fn head_reader_capability_resolution_is_unique_not_a_name() {
    assert_eq!(
        resolve_reader(&[]).unwrap_err().code,
        "head_reader_unavailable"
    );
    assert_eq!(
        resolve_reader(&[json!({"module_id":"colliculus"})])
            .unwrap_err()
            .code,
        "head_reader_unavailable"
    );
    assert_eq!(resolve_reader(&modules()).unwrap(), READER);
    assert_eq!(
        resolve_reader(&[json!({"id":READER,"capabilities":{"provides":[CAPABILITY]}})])
            .unwrap_err()
            .code,
        "head_reader_unavailable"
    );
    let mut two = modules();
    two.push(json!({"module_id":"another","capabilities":{"provides":[CAPABILITY]}}));
    assert_eq!(
        resolve_reader(&two).unwrap_err().code,
        "head_reader_ambiguous"
    );
}

impl Fixture {
    async fn voice(&self, method: &str, now: i64) -> Result<Value, ErrorBody> {
        self.runtime
            .head_reader_op_using(
                method,
                json!({"agent_id":HEAD,"purpose":"voice_front"}),
                Some(AppRoute::Phone),
                &voice_modules(),
                now,
                &self.backend,
            )
            .await
    }
    async fn module_end(&self, module: &str, now: i64) -> Result<Value, ErrorBody> {
        self.runtime
            .head_reader_op_with_clock(
                END,
                json!({"agent_id":HEAD,"purpose":"voice_front"}),
                None,
                Some(module),
                &voice_modules(),
                &(|| now),
                &self.backend,
            )
            .await
    }
}

#[tokio::test]
async fn head_reader_call_replacement_does_not_write_a_plan_generation() {
    let f = voice_fixture().await;
    let first = f.call(GRANT, Some("call-one"), 100).await.unwrap();
    let renew = f.call(GRANT, Some("call-one"), 200).await.unwrap();
    assert_eq!(renew["lease"]["lease_id"], first["lease"]["lease_id"]);
    assert_eq!(renew["lease"]["renewal_count"], 1);
    assert_eq!(renew["lease"]["expires_at"], 120200);
    let plan = f.binding().plan;
    let refresh = f.backend.store.typed_runner_head(HEAD).unwrap();
    let replaced = f.call(GRANT, Some("call-two"), 300).await.unwrap();
    assert_ne!(replaced["lease"]["lease_id"], first["lease"]["lease_id"]);
    assert_eq!(replaced["lease"]["call_id"], "call-two");
    assert_eq!(replaced["lease"]["renewal_count"], 0);
    assert_eq!(replaced["lease"]["expires_at"], 120300);
    assert_eq!(replaced["refresh"]["outcome"], "unchanged");
    assert_eq!(f.binding().plan, plan);
    assert_eq!(f.composed(301, true)["fork_callers"], json!([READER]));
    assert_eq!(f.refreshes(), 1, "replacement must not lapse admissions");
    assert_eq!(f.backend.store.typed_runner_head(HEAD).unwrap(), refresh);
    let rows = f.backend.store.head_reader_list(None).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].end_reason.as_deref(), Some("replaced_by_call"));
    assert_eq!(rows[1].ended_at, Some(300));
    assert_eq!(rows[1].ended_route, None);
    assert!(!rows[1].revoked_on_runner);
    assert_eq!(rows[0].ended_at, None);
    let error = f.call(GRANT, Some("call-one"), 400).await.unwrap_err();
    assert_eq!(error.code, "head_reader_call_ended");
    assert_eq!(error.message, "That call's lease has already ended (a newer call replaced it, it was ended, or it expired), so it can't be renewed. Start a new call to grant again.");
    assert_eq!(f.backend.store.head_reader_list(None).unwrap(), rows);
    let list = f
        .op(LIST, json!({"agent_id":HEAD}), Some(AppRoute::Phone), 401)
        .await
        .unwrap();
    assert_eq!(list["leases"][0]["call_id"], "call-two");
    assert_eq!(list["leases"][1]["call_id"], "call-one");
}

#[tokio::test]
async fn head_reader_call_module_end_only_ends_current_unexpired_call() {
    let f = voice_fixture().await;
    f.call(GRANT, Some("old"), 100).await.unwrap();
    f.call(GRANT, Some("current"), 200).await.unwrap();
    let rows = f.backend.store.head_reader_list(None).unwrap();
    let plan = f.binding().plan;
    for (module, call_id) in [(READER, "old"), (READER, "unknown"), ("other", "current")] {
        assert_eq!(
            f.module_end_call(module, call_id, 300).await.unwrap(),
            json!({"outcome":"not_current_call"})
        );
    }
    assert_eq!(f.backend.store.head_reader_list(None).unwrap(), rows);
    assert_eq!(f.binding().plan, plan);
    assert_eq!(f.refreshes(), 1);
    assert_eq!(
        f.module_end_call(READER, "current", 400).await.unwrap()["ended"],
        1
    );
    let ended = f.backend.store.head_reader_list(None).unwrap();
    assert_eq!(ended[0].end_reason.as_deref(), Some("ended"));
    assert_eq!(ended[0].ended_route, None);
    assert!(ended[0].revoked_on_runner);
    assert_eq!(
        f.module_end_call(READER, "current", 500).await.unwrap(),
        json!({"outcome":"not_current_call"})
    );
    assert_eq!(f.backend.store.head_reader_list(None).unwrap(), ended);
    assert_eq!(
        f.call(GRANT, Some("current"), 600).await.unwrap_err().code,
        "head_reader_call_ended"
    );

    f.call(GRANT, Some("expires"), 1000).await.unwrap();
    let before = f.backend.store.head_reader_list(None).unwrap();
    assert_eq!(
        f.module_end_call(READER, "expires", 121000).await.unwrap(),
        json!({"outcome":"not_current_call"})
    );
    assert_eq!(
        f.backend.store.head_reader_list(None).unwrap(),
        before,
        "expired module end must not write even the expiry row"
    );
    f.runtime
        .expire_head_readers_using(121000, &voice_modules(), &f.backend)
        .await;
    assert_eq!(
        f.module_end_call(READER, "expires", 121001).await.unwrap(),
        json!({"outcome":"not_current_call"})
    );
    assert_eq!(
        f.call(GRANT, Some("expires"), 121002)
            .await
            .unwrap_err()
            .code,
        "head_reader_call_ended"
    );
}

#[tokio::test]
async fn head_reader_call_expired_grant_and_operator_end_cannot_reopen_calls() {
    let f = voice_fixture().await;
    let before = f.binding().plan;
    f.call(GRANT, Some("expires"), 100).await.unwrap();
    assert_eq!(
        f.call(GRANT, Some("expires"), 120100)
            .await
            .unwrap_err()
            .code,
        "head_reader_call_ended"
    );
    assert_eq!(
        f.backend.store.head_reader_open().unwrap().len(),
        1,
        "late renewal must leave the overdue row for the scheduler to revoke"
    );
    f.runtime
        .expire_head_readers_using(120100, &voice_modules(), &f.backend)
        .await;
    assert_eq!(
        f.binding().plan,
        before,
        "late renewal prevented expiry revocation"
    );
    let expired = f.backend.store.head_reader_list(None).unwrap();
    assert_eq!(expired[0].end_reason.as_deref(), Some("expired"));
    assert_eq!(expired[0].ended_at, Some(120100));
    f.call(GRANT, Some("new"), 120200).await.unwrap();
    assert_eq!(
        f.call(END, Some("not-the-current-call"), 120300)
            .await
            .unwrap()["ended"],
        1,
        "operator end still ends whatever call is open"
    );
    assert_eq!(
        f.call(GRANT, Some("new"), 120400).await.unwrap_err().code,
        "head_reader_call_ended"
    );
    f.call(GRANT, Some("legacy-end"), 120500).await.unwrap();
    assert_eq!(f.module_end(READER, 120600).await.unwrap()["ended"], 1);
    assert_eq!(
        f.call(GRANT, Some("legacy-end"), 120700)
            .await
            .unwrap_err()
            .code,
        "head_reader_call_ended"
    );
}

#[tokio::test]
async fn head_reader_call_absent_identity_renews_and_transitions_replace() {
    let f = voice_fixture().await;
    let legacy = f.voice(GRANT, 100).await.unwrap();
    let renew = f.voice(GRANT, 200).await.unwrap();
    assert_eq!(legacy["lease"]["lease_id"], renew["lease"]["lease_id"]);
    let named = f.call(GRANT, Some("named"), 300).await.unwrap();
    assert_ne!(named["lease"]["lease_id"], legacy["lease"]["lease_id"]);
    let unnamed = f.voice(GRANT, 400).await.unwrap();
    assert_ne!(unnamed["lease"]["lease_id"], named["lease"]["lease_id"]);
    assert_eq!(f.refreshes(), 1);
    assert_eq!(
        f.call(GRANT, Some("named"), 500).await.unwrap_err().code,
        "head_reader_call_ended"
    );
    assert_eq!(
        f.module_end_call(READER, "named", 600).await.unwrap(),
        json!({"outcome":"not_current_call"})
    );
}

#[tokio::test]
async fn head_reader_call_id_validation_is_visible_ascii_and_bounded() {
    let f = voice_fixture().await;
    for call_id in [
        json!(""),
        json!("two words"),
        json!("a\tb"),
        json!("a\nb"),
        json!("a\rb"),
        json!("\u{0}"),
        json!("\u{7f}"),
        json!("café"),
        json!("x".repeat(129)),
        json!(42),
        json!([]),
    ] {
        let params = json!({"agent_id":HEAD,"purpose":"voice_front","call_id":call_id});
        for method in [GRANT, END] {
            assert_eq!(
                f.runtime
                    .head_reader_op_using(
                        method,
                        params.clone(),
                        Some(AppRoute::Phone),
                        &voice_modules(),
                        100,
                        &f.backend
                    )
                    .await
                    .unwrap_err()
                    .code,
                "invalid_params",
                "{params}"
            );
        }
        assert_eq!(
            f.runtime
                .head_reader_op_with_clock(
                    END,
                    params.clone(),
                    None,
                    Some(READER),
                    &voice_modules(),
                    &(|| 100),
                    &f.backend
                )
                .await
                .unwrap_err()
                .code,
            "invalid_params",
            "{params}"
        );
    }
    assert!(f.backend.store.head_reader_list(None).unwrap().is_empty());
    for call_id in ["!".into(), "~".repeat(128)] {
        let grant = f.call(GRANT, Some(&call_id), 200).await.unwrap();
        assert_eq!(grant["lease"]["call_id"], call_id);
    }
}

#[tokio::test]
async fn head_reader_voice_front_grant_renew_expire_is_cache_free() {
    let f = voice_fixture().await;
    let before = f.binding().plan;
    let grant = f.voice(GRANT, 100).await.unwrap();
    assert_eq!(grant["lease"]["purpose"], "voice_front");
    assert_eq!(grant["lease"]["expires_at"], 120100);
    assert_eq!(grant["refresh"]["policy"], "immediately");
    let plan = f.binding().plan;
    assert_eq!(
        plan["readers"],
        json!(["app-server", "context-provider", READER])
    );
    assert_eq!(
        plan["senders"],
        json!([{"module":READER,"idle_start":true}])
    );
    assert_eq!(plan["fork_callers"], json!([READER]));
    let mut without_admission = plan.clone();
    without_admission["readers"] = before["readers"].clone();
    without_admission.as_object_mut().unwrap().remove("senders");
    without_admission
        .as_object_mut()
        .unwrap()
        .remove("fork_callers");
    assert_eq!(
        without_admission, before,
        "voice admission changed prompt/cache inputs"
    );
    let composed = f.composed(101, true);
    for field in ["readers", "senders", "fork_callers"] {
        assert_eq!(
            composed[field], plan[field],
            "lost {field} during recomposition"
        );
    }
    assert!(f
        .backend
        .port
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|(method, _)| matches!(method.as_str(), "session.baseline" | "session.refresh")));
    let renew = f.voice(GRANT, 60000).await.unwrap();
    assert_eq!(renew["lease"]["lease_id"], grant["lease"]["lease_id"]);
    assert_eq!(renew["lease"]["expires_at"], 180000);
    assert_eq!(renew["lease"]["last_renewed_at"], 60000);
    assert_eq!(renew["lease"]["renewal_count"], 1);
    assert_eq!(f.refreshes(), 1);
    f.runtime
        .expire_head_readers_using(120100, &voice_modules(), &f.backend)
        .await;
    assert_eq!(f.binding().plan, plan, "old deadline ended a renewed lease");
    f.runtime
        .expire_head_readers_using(180000, &voice_modules(), &f.backend)
        .await;
    assert_eq!(f.binding().plan, before);
    let row = f.backend.store.head_reader_list(None).unwrap().remove(0);
    assert_eq!(row.end_reason.as_deref(), Some("expired"));
    assert_eq!(row.ended_at, Some(180000));
    assert!(row.revoked_on_runner);
}

#[tokio::test]
async fn head_reader_voice_front_sender_yields_only_when_runner_declares_it() {
    use cortexkit_role_llm_runner::capabilities as groups;

    let modules =
        [json!({"module_id":"colliculus","capabilities":{"provides":[VOICE_FRONT_CAPABILITY]}})];
    for notice_yield in [true, false] {
        let mut f = voice_fixture().await;
        for group in [groups::NOTICES, groups::MESSAGE_MARKS, groups::CALL_YIELD] {
            declare(&mut f.backend.describe, group);
        }
        if notice_yield {
            declare(&mut f.backend.describe, groups::NOTICE_YIELD);
        }
        let before = f.binding().plan;
        let voice = |method, now| {
            f.runtime.head_reader_op_using(
                method,
                json!({"agent_id":HEAD,"purpose":"voice_front"}),
                Some(AppRoute::Phone),
                &modules,
                now,
                &f.backend,
            )
        };
        let grant = voice(GRANT, 100).await.unwrap();
        assert_eq!(grant["refresh"]["policy"], "immediately");
        let mut sender = json!({"module":"colliculus","idle_start":true});
        if notice_yield {
            sender["yields"] = json!(true);
        }
        let expected = json!([sender]);
        assert_eq!(f.binding().plan["senders"], expected);
        assert_eq!(f.composed(101, true)["senders"], expected);

        let leases = f.backend.store.head_reader_reconcile_leases().unwrap();
        f.runtime
            .reconcile_head_reader_permissions_using(102, &modules, &f.backend, &leases)
            .await;
        assert_eq!(f.refreshes(), 1, "reconciliation rewrote the active grant");
        voice(END, 103).await.unwrap();
        assert_eq!(f.binding().plan, before);
    }
}

#[tokio::test]
async fn head_reader_voice_front_refuses_without_runner_or_module_capability() {
    for (forks, catalog, reason) in [
        (false, voice_modules(), "fork_answer_missing"),
        (true, modules(), "module_missing"),
        (
            true,
            vec![json!({"module_id":"colliculus"})],
            "module_missing",
        ),
        (
            true,
            {
                let mut m = voice_modules();
                m.push(json!({"module_id":"other","capabilities":{"provides":[VOICE_FRONT_CAPABILITY]}}));
                m
            },
            "module_ambiguous",
        ),
    ] {
        let f = if forks {
            voice_fixture().await
        } else {
            fixture()
        };
        let error = f
            .runtime
            .head_reader_op_using(
                GRANT,
                json!({"agent_id":HEAD,"purpose":"voice_front"}),
                Some(AppRoute::Phone),
                &catalog,
                100,
                &f.backend,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "voice_front_unavailable");
        assert_eq!(error.detail.unwrap()["reason"], reason);
        assert!(f.backend.store.head_reader_list(None).unwrap().is_empty());
        assert_eq!(f.refreshes(), 0);
    }
}

#[tokio::test]
async fn head_reader_voice_front_and_read_end_independently_and_module_only_ends_own() {
    for end_read_first in [true, false] {
        let f = voice_fixture().await;
        let before = f.binding().plan;
        f.grant(100).await;
        f.voice(GRANT, 200).await.unwrap();
        assert_eq!(f.backend.store.head_reader_open().unwrap().len(), 2);
        assert_eq!(
            f.module_end("other", 250).await.unwrap_err().code,
            "head_reader_lease_owner_required"
        );
        assert_eq!(
            f.runtime
                .head_reader_op_using(
                    END,
                    json!({"agent_id":HEAD,"purpose":"voice_front"}),
                    None,
                    &voice_modules(),
                    250,
                    &f.backend
                )
                .await
                .unwrap_err()
                .code,
            "head_reader_operator_required"
        );
        assert_eq!(
            f.runtime
                .head_reader_op_with_clock(
                    GRANT,
                    json!({"agent_id":HEAD,"purpose":"voice_front"}),
                    None,
                    Some(READER),
                    &voice_modules(),
                    &(|| 250),
                    &f.backend
                )
                .await
                .unwrap_err()
                .code,
            "head_reader_operator_required"
        );
        if end_read_first {
            assert_eq!(
                f.op(END, json!({"agent_id":HEAD}), Some(AppRoute::Desktop), 300)
                    .await
                    .unwrap()["ended"],
                1
            );
            assert_eq!(f.binding().plan["fork_callers"], json!([READER]));
            assert_eq!(
                f.binding().plan["senders"],
                json!([{"module":READER,"idle_start":true}])
            );
        }
        assert_eq!(f.module_end(READER, 400).await.unwrap()["ended"], 1);
        assert!(f.binding().plan.get("fork_callers").is_none());
        assert!(f.binding().plan.get("senders").is_none());
        if !end_read_first {
            assert_eq!(
                f.binding().plan["readers"],
                json!(["app-server", "context-provider", READER])
            );
            f.op(END, json!({"agent_id":HEAD}), Some(AppRoute::Desktop), 500)
                .await
                .unwrap();
        }
        assert_eq!(f.binding().plan, before);
        let rows = f.backend.store.head_reader_list(None).unwrap();
        assert!(rows
            .iter()
            .all(|row| row.end_reason.as_deref() == Some("ended")));
        assert!(rows.iter().all(|row| row.revoked_on_runner));
        assert_eq!(
            rows.iter()
                .find(|row| row.purpose == Purpose::VoiceFront)
                .unwrap()
                .ended_route,
            None
        );
    }
}

#[tokio::test]
async fn head_reader_voice_front_restart_move_and_retirement_remove_all_admissions() {
    for reason in ["core_restart", "head_moved", "head_retired"] {
        let f = voice_fixture().await;
        let before = f.binding().plan;
        f.voice(GRANT, 100).await.unwrap();
        if reason == "core_restart" {
            f.backend.store.head_reader_restart(200).unwrap();
            let leases = f.backend.store.head_reader_reconcile_leases().unwrap();
            f.runtime
                .reconcile_head_reader_permissions_using(201, &voice_modules(), &f.backend, &leases)
                .await;
        } else {
            f.runtime
                .revoke_head_reader_using(HEAD, &voice_modules(), 200, &f.backend)
                .await;
            assert_eq!(f.binding().plan, before);
            if reason == "head_retired" {
                f.backend.store.dispose_agent(HEAD, 201).unwrap();
            } else {
                let source = f
                    .backend
                    .store
                    .get_agent_row(HEAD)
                    .unwrap()
                    .unwrap()
                    .residence
                    .unwrap();
                let mut destination = source.clone();
                destination.epoch += 1;
                destination.address_json = r#"{"session":"ses_replacement"}"#.into();
                f.backend
                    .store
                    .set_runner_head_residence(HEAD, Some(&source), &destination, 201)
                    .unwrap();
            }
        }
        if reason != "head_retired" {
            assert_eq!(f.binding().plan, before);
        } else {
            assert!(f.backend.store.runner_head_binding(HEAD).unwrap().is_none());
        }
        assert!(f.backend.store.head_reader_open().unwrap().is_empty());
        assert_eq!(
            f.backend.store.head_reader_list(None).unwrap()[0]
                .end_reason
                .as_deref(),
            Some(reason)
        );
        assert!(f.composed(202, true).get("fork_callers").is_none());
    }
}

#[tokio::test]
async fn head_reader_grant_renew_end_are_immediate_permissions_only() {
    let f = fixture();
    let before = f.binding().plan;
    assert_eq!(
        f.composed(100, true)["readers"],
        json!(["app-server", "context-provider"])
    );
    let grant = f.grant(100).await;
    assert_eq!(grant["lease"]["expires_at"], 600100);
    assert_eq!(grant["refresh"]["outcome"], "accepted");
    assert_eq!(grant["refresh"]["policy"], "immediately");
    assert_eq!(f.refreshes(), 1);
    let during = f.binding().plan;
    assert_eq!(
        during["readers"],
        json!(["app-server", "context-provider", READER])
    );
    let mut without_readers = during.clone();
    without_readers["readers"] = before["readers"].clone();
    assert_eq!(
        without_readers, before,
        "reader grant changed prompt/cache inputs"
    );
    assert_eq!(
        f.composed(101, true)["readers"],
        json!(["app-server", "context-provider", READER])
    );
    assert_eq!(f.composed(101, false)["readers"], before["readers"]);
    let renew = f.grant(200).await;
    assert_eq!(renew["lease"]["lease_id"], grant["lease"]["lease_id"]);
    assert_eq!(renew["lease"]["expires_at"], 600200);
    assert_eq!(renew["lease"]["renewal_count"], 1);
    assert_eq!(renew["lease"]["last_renewed_at"], 200);
    assert_eq!(f.refreshes(), 1, "renewal resent unchanged readers");
    let end = f
        .op(END, json!({"agent_id":HEAD}), Some(AppRoute::Desktop), 300)
        .await
        .unwrap();
    assert_eq!(end["ended"], 1);
    assert_eq!(f.refreshes(), 2);
    assert_eq!(f.binding().plan, before);
    assert_eq!(f.composed(301, true)["readers"], before["readers"]);
    let rows = f.backend.store.head_reader_list(Some(HEAD)).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].end_reason.as_deref(), Some("ended"));
    assert_eq!(rows[0].ended_route.as_deref(), Some("desktop"));
    assert!(rows[0].revoked_on_runner);
    let next = f.grant(400).await;
    assert_ne!(next["lease"]["lease_id"], grant["lease"]["lease_id"]);
    assert_eq!(
        f.backend.store.head_reader_list(None).unwrap()[1],
        rows[0],
        "closed audit row changed"
    );
}

#[tokio::test]
async fn head_reader_expiry_is_clocked_and_pushes_without_a_client_call() {
    let f = fixture();
    f.grant(100).await;
    assert_eq!(
        f.backend.store.head_reader_deadline().unwrap(),
        Some(600100)
    );
    f.runtime
        .expire_head_readers_using(600099, &modules(), &f.backend)
        .await;
    assert_eq!(f.refreshes(), 1);
    f.runtime
        .expire_head_readers_using(600100, &modules(), &f.backend)
        .await;
    assert_eq!(f.refreshes(), 2);
    assert_eq!(
        f.binding().plan["readers"],
        json!(["app-server", "context-provider"])
    );
    let row = f.backend.store.head_reader_list(None).unwrap().remove(0);
    assert_eq!(row.ended_at, Some(600100));
    assert_eq!(row.end_reason.as_deref(), Some("expired"));
    assert_eq!(row.ended_route, None);
    assert!(row.revoked_on_runner);
    assert_eq!(f.backend.store.head_reader_deadline().unwrap(), None);
}

#[tokio::test]
async fn head_reader_sender_status_does_not_keep_a_lease_alive() {
    let f = fixture();
    f.grant(100).await;
    let leases = f.backend.store.head_reader_open().unwrap();
    let mut plan = f.binding().plan;
    plan["senders"] = json!([{"module":READER}]);
    assert_eq!(
        readers_plan(&plan, &leases, &[], &modules(), None)["readers"],
        json!(["app-server", "context-provider"])
    );
    let mut catalog = modules();
    catalog[0]["capabilities"]["provides"] = json!([CAPABILITY, "app-server/v1"]);
    assert_eq!(
        readers_plan(&plan, &leases, &[], &catalog, None)["readers"],
        json!(["app-server", "context-provider", READER])
    );
    catalog[0]["capabilities"]["provides"] =
        json!([CAPABILITY, cortexkit_role_compaction::COMPACTION_PROVIDES]);
    plan["tool_items"] = json!([{"provider":READER}]);
    assert_eq!(
        readers_plan(&plan, &leases, &[], &catalog, None)["readers"],
        json!(["app-server", "context-provider", READER])
    );
}

#[tokio::test]
async fn head_reader_admission_preserves_a_deferred_prompt_change() {
    use crate::runner_head_refresh::{refresh, Policy};
    use cortexkit_role_llm_runner::session_change::admission_plan;
    let f = fixture();
    let binding = f.binding();
    let applied = binding.plan.clone();
    let mut pending = applied.clone();
    pending["system_text_items"][0]["params"]["revision"] = json!("waiting-for-rebuild");
    let outcome = refresh(
        &f.backend.store,
        &binding,
        &f.backend.port,
        &pending,
        Some(Policy::OnPrefixRebuild),
        false,
        100,
    )
    .await
    .unwrap();
    assert_eq!(outcome.status["policy"], "on_prefix_rebuild");
    let grant = f.grant(200).await;
    assert_eq!(grant["refresh"]["policy"], "on_prefix_rebuild");
    let sent = f
        .backend
        .port
        .calls
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .1
        .clone();
    assert_eq!(sent["policy"], "on_prefix_rebuild");
    assert_eq!(
        sent["plan"]["system_text_items"],
        pending["system_text_items"]
    );
    let admitted = admission_plan(
        applied.as_object().unwrap(),
        Some(sent["plan"].as_object().unwrap()),
    );
    assert_eq!(
        admitted["readers"],
        json!(["app-server", "context-provider", READER])
    );
    let store = &f.backend.store;
    let applied_plan = || {
        let head = store.typed_runner_head(HEAD).unwrap().unwrap();
        let row = store
            .typed_runner_head_journal(HEAD, head.state.applied_ref.unwrap())
            .unwrap()
            .unwrap();
        store
            .expand_runner_head_plan(row.plan_key.as_deref().unwrap())
            .unwrap()
            .unwrap()
    };
    assert_eq!(
        applied_plan()["system_text_items"],
        applied["system_text_items"]
    );
    assert_eq!(
        f.binding().plan["system_text_items"],
        pending["system_text_items"]
    );
    let end = f
        .op(END, json!({"agent_id":HEAD}), Some(AppRoute::Phone), 300)
        .await
        .unwrap();
    assert_eq!(end["refresh"]["policy"], "on_prefix_rebuild");
    let sent = f
        .backend
        .port
        .calls
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .1
        .clone();
    let admitted = admission_plan(
        applied.as_object().unwrap(),
        Some(sent["plan"].as_object().unwrap()),
    );
    assert_eq!(
        admitted["readers"],
        json!(["app-server", "context-provider"])
    );
    assert_eq!(
        applied_plan()["system_text_items"],
        applied["system_text_items"]
    );
}

#[tokio::test]
async fn head_reader_refusals_do_not_grant_permission() {
    let f = fixture();
    for op in [GRANT, END, LIST] {
        let error = f
            .op(
                op,
                json!({"agent_id":HEAD,"callerOperatorAuthenticated":true}),
                None,
                100,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "head_reader_operator_required");
        assert_eq!(
            error.message,
            crate::head_reader::refusal_text("head_reader_operator_required")
        );
    }
    for params in [
        json!({}),
        json!({"agent_id":" "}),
        json!({"agent_id":HEAD,"reader":"forged"}),
        json!({"agent_id":HEAD,"callerOperatorAuthenticated":true}),
    ] {
        assert_eq!(
            f.op(GRANT, params, Some(AppRoute::Desktop), 100)
                .await
                .unwrap_err()
                .code,
            "invalid_params"
        );
    }
    assert_eq!(
        f.op(
            GRANT,
            json!({"agent_id":"missing"}),
            Some(AppRoute::Desktop),
            100
        )
        .await
        .unwrap_err()
        .code,
        "head_reader_unknown_head"
    );
    for (catalog, expected) in [
        (vec![], "head_reader_unavailable"),
        (
            {
                let mut m = modules();
                m.push(json!({"module_id":"other","capabilities":{"provides":[CAPABILITY]}}));
                m
            },
            "head_reader_ambiguous",
        ),
    ] {
        assert_eq!(
            f.runtime
                .head_reader_op_using(
                    GRANT,
                    json!({"agent_id":HEAD}),
                    Some(AppRoute::Phone),
                    &catalog,
                    100,
                    &f.backend
                )
                .await
                .unwrap_err()
                .code,
            expected
        );
    }
    assert!(f.backend.store.head_reader_list(None).unwrap().is_empty());
    assert_eq!(f.refreshes(), 0);
    let mut f = fixture();
    f.backend.describe = describe(false);
    assert_eq!(
        f.op(GRANT, json!({"agent_id":HEAD}), Some(AppRoute::Phone), 100)
            .await
            .unwrap_err()
            .code,
        "head_reader_app_readers_unsupported"
    );
    assert!(f.backend.store.head_reader_list(None).unwrap().is_empty());
    let mut f = fixture();
    f.backend.hold_on_target = true;
    assert_eq!(
        f.op(GRANT, json!({"agent_id":HEAD}), Some(AppRoute::Phone), 100)
            .await
            .unwrap_err()
            .code,
        "head_reader_head_changed"
    );
    assert!(f.backend.store.head_reader_list(None).unwrap().is_empty());
}

#[tokio::test]
async fn head_reader_move_and_retire_close_even_when_the_runner_is_down() {
    for retire in [false, true] {
        for failed in [false, true] {
            let f = fixture();
            f.grant(100).await;
            *f.backend.port.fail.lock().unwrap() = failed;
            f.runtime
                .revoke_head_reader_using(HEAD, &modules(), 200, &f.backend)
                .await;
            if retire {
                f.backend.store.dispose_agent(HEAD, 201).unwrap();
            } else {
                f.backend
                    .store
                    .inbox_dnd_set(
                        &prefrontal_core_store::inbox::DndLayerKey::MoveHold(HEAD.into()),
                        700000,
                        201,
                    )
                    .unwrap()
                    .unwrap();
            }
            let row = f.backend.store.head_reader_list(None).unwrap().remove(0);
            assert_eq!(
                row.end_reason.as_deref(),
                Some(if retire { "head_retired" } else { "head_moved" })
            );
            assert_eq!(row.ended_at, Some(201));
            assert_eq!(row.revoked_on_runner, !failed);
            assert!(row.ended_route.is_none());
            assert_eq!(
                f.backend
                    .store
                    .prune_ended_head_reader_leases(retention::AFTER_GRACE, 10)
                    .unwrap(),
                usize::from(retire || !failed),
            );
            assert_eq!(
                f.composed(202, true)["readers"],
                json!(["app-server", "context-provider"])
            );
            assert_eq!(
                f.op(GRANT, json!({"agent_id":HEAD}), Some(AppRoute::Phone), 202)
                    .await
                    .unwrap_err()
                    .code,
                if retire {
                    "head_reader_head_retired"
                } else {
                    "head_reader_head_moving"
                }
            );
        }
    }
}

#[tokio::test]
async fn head_reader_residence_replacement_and_restart_drop_grants() {
    let f = fixture();
    f.grant(100).await;
    let source = f
        .backend
        .store
        .get_agent_row(HEAD)
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let mut destination = source.clone();
    destination.epoch += 1;
    destination.address_json = r#"{"session":"ses_replacement"}"#.into();
    f.backend
        .store
        .set_runner_head_residence(HEAD, Some(&source), &destination, 200)
        .unwrap();
    assert_eq!(
        f.backend.store.head_reader_list(None).unwrap()[0]
            .end_reason
            .as_deref(),
        Some("head_moved")
    );
    assert_eq!(
        f.composed(201, true)["readers"],
        json!(["app-server", "context-provider"])
    );
    assert_eq!(
        f.backend
            .store
            .prune_ended_head_reader_leases(retention::AFTER_GRACE, 10)
            .unwrap(),
        1,
    );
    let f = fixture();
    f.grant(100).await;
    let path = f.dir.path().join("store.sqlite");
    let dir = f.dir;
    drop(f.runtime);
    drop(f.backend);
    let store = prefrontal_core_store::open_migrated_for_tests(
        &prefrontal_core_store::dev_descriptor("head-reader", path.to_string_lossy()),
    )
    .unwrap();
    let row = store.head_reader_list(None).unwrap().remove(0);
    assert_eq!(row.end_reason.as_deref(), Some("core_restart"));
    assert!(!row.revoked_on_runner);
    let after_grace = row.ended_at.unwrap() + retention::AFTER_GRACE;
    assert_eq!(
        store
            .prune_ended_head_reader_leases(after_grace, 10)
            .unwrap(),
        0
    );
    assert!(store
        .head_reader_active_modules(HEAD, 101)
        .unwrap()
        .is_empty());
    let leases = store.head_reader_reconcile_leases().unwrap();
    let store = Arc::new(store);
    let runtime = ManagerRuntime::new_for_tests(
        store.clone(),
        dir.path().join("subc.json"),
        path,
        dir.path().to_owned(),
    );
    let backend = Backend {
        store: store.clone(),
        port: Port {
            calls: Default::default(),
            fail: Default::default(),
        },
        describe: describe(true),
        hold_on_target: false,
    };
    runtime
        .reconcile_head_reader_permissions_using(102, &modules(), &backend, &leases)
        .await;
    assert_eq!(
        store.runner_head_binding(HEAD).unwrap().unwrap().plan["readers"],
        json!(["app-server", "context-provider"])
    );
    assert_eq!(
        store.head_reader_list(None).unwrap()[0],
        row,
        "restart cleanup edited the closed audit row"
    );
    assert_eq!(
        store
            .prune_ended_head_reader_leases(after_grace, 10)
            .unwrap(),
        1
    );
    drop(dir);
}

#[tokio::test]
async fn head_reader_closed_rows_are_immutable_and_list_is_bounded_newest_first() {
    let f = fixture();
    for at in 0..102 {
        let row = f
            .backend
            .store
            .head_reader_grant(
                HEAD,
                READER,
                AppRoute::Desktop,
                100 + at,
                "thalamus-harness",
                SESSION,
                3,
            )
            .unwrap()
            .unwrap();
        f.backend
            .store
            .head_reader_close(row.lease_id, "ended", Some(AppRoute::Phone), 101 + at, true)
            .unwrap();
    }
    let rows = f
        .op(LIST, json!({}), Some(AppRoute::Phone), 300)
        .await
        .unwrap();
    assert_eq!(rows["leases"].as_array().unwrap().len(), 100);
    assert_eq!(rows["leases"][0]["lease_id"], 102);
    assert_eq!(rows["leases"][99]["lease_id"], 3);
    let before = f.backend.store.head_reader_list(None).unwrap();
    f.backend
        .store
        .head_reader_close(102, "expired", None, 900000, false)
        .unwrap();
    f.backend.store.head_reader_restart(900001).unwrap();
    f.backend
        .store
        .head_reader_mark_revoked(HEAD, false)
        .unwrap();
    assert_eq!(f.backend.store.head_reader_list(None).unwrap(), before);
    assert_eq!(
        f.op(
            LIST,
            json!({"agent_id":"missing"}),
            Some(AppRoute::Desktop),
            300
        )
        .await
        .unwrap()["leases"],
        json!([])
    );
}

fn capture(
    vectors: &mut std::collections::BTreeMap<String, Value>,
    name: &str,
    op: &str,
    params: Value,
    route: Option<AppRoute>,
    result: Result<Value, ErrorBody>,
) {
    let reply = match result {
        Ok(result) => json!({"result":result}),
        Err(error) => {
            json!({"error":{"code":error.code,"message":error.message,"detail":error.detail}})
        }
    };
    vectors.insert(
        format!("{name}.json"),
        json!({"request":{"method":op,"params":params},"operator_route":route,"reply":reply}),
    );
}

#[tokio::test]
async fn head_reader_vectors_match_real_handlers() {
    let mut vectors = std::collections::BTreeMap::new();
    let f = fixture();
    let params = json!({"agent_id":HEAD});
    for (name, op, at, route) in [
        ("grant", GRANT, 100, AppRoute::Phone),
        ("renew", GRANT, 200, AppRoute::Phone),
        ("end", END, 300, AppRoute::Desktop),
    ] {
        let reply = f.op(op, params.clone(), Some(route), at).await;
        assert!(reply.is_ok(), "{name}: {reply:?}");
        capture(&mut vectors, name, op, params.clone(), Some(route), reply);
    }
    f.grant(400).await;
    f.runtime
        .expire_head_readers_using(600400, &modules(), &f.backend)
        .await;
    capture(
        &mut vectors,
        "expired-list",
        LIST,
        params.clone(),
        Some(AppRoute::Phone),
        f.op(LIST, params.clone(), Some(AppRoute::Phone), 600401)
            .await,
    );
    for op in [GRANT, END, LIST] {
        capture(
            &mut vectors,
            &format!("refused-operator-{}", op.split('.').last().unwrap()),
            op,
            params.clone(),
            None,
            f.op(op, params.clone(), None, 100).await,
        );
    }
    for (name, expected) in [
        ("invalid-params", "invalid_params"),
        ("unknown-head", "head_reader_unknown_head"),
        ("reader-unavailable", "head_reader_unavailable"),
        ("reader-ambiguous", "head_reader_ambiguous"),
        ("unsupported-runner", "head_reader_app_readers_unsupported"),
        ("moving-head", "head_reader_head_moving"),
        ("retired-head", "head_reader_head_retired"),
        ("not-on-runner", "head_reader_not_on_runner"),
        ("head-changed", "head_reader_head_changed"),
        ("runner-refused", "runner_unavailable"),
        ("catalog-unavailable", "head_reader_catalog_unavailable"),
    ] {
        let mut f = fixture();
        let mut request = params.clone();
        let mut catalog = modules();
        match name {
            "invalid-params" => request["callerOperatorAuthenticated"] = json!(true),
            "unknown-head" => request["agent_id"] = json!("missing"),
            "reader-unavailable" => catalog.clear(),
            "reader-ambiguous" => catalog.push(
                json!({"module_id":"another-reader","capabilities":{"provides":[CAPABILITY]}}),
            ),
            "unsupported-runner" => f.backend.describe = describe(false),
            "moving-head" => {
                f.backend
                    .store
                    .inbox_dnd_set(
                        &prefrontal_core_store::inbox::DndLayerKey::MoveHold(HEAD.into()),
                        900000,
                        10,
                    )
                    .unwrap()
                    .unwrap();
            }
            "retired-head" => {
                f.backend.store.dispose_agent(HEAD, 10).unwrap();
            }
            "not-on-runner" => {
                let mut binding = f.binding();
                binding.native_session = "old-session".into();
                f.backend
                    .store
                    .record_runner_head_plan(&binding, 10)
                    .unwrap();
            }
            "head-changed" => f.backend.hold_on_target = true,
            "runner-refused" => *f.backend.port.fail.lock().unwrap() = true,
            _ => {}
        }
        let result = if name == "catalog-unavailable" {
            f.runtime
                .head_reader_op(GRANT, request.clone(), Some(AppRoute::Desktop))
                .await
        } else {
            f.runtime
                .head_reader_op_using(
                    GRANT,
                    request.clone(),
                    Some(AppRoute::Desktop),
                    &catalog,
                    100,
                    &f.backend,
                )
                .await
        };
        assert_eq!(result.as_ref().unwrap_err().code, expected, "{name}");
        capture(
            &mut vectors,
            &format!("refused-{name}"),
            GRANT,
            request,
            Some(AppRoute::Desktop),
            result,
        );
    }
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/head-reader-v1");
    let record = std::env::var_os("HEAD_READER_RECORD").is_some();
    if record {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    use sha2::{Digest, Sha256};
    for (name, value) in vectors {
        let mut bytes = serde_json::to_vec_pretty(&value).unwrap();
        bytes.push(b'\n');
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
        if record {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(root.join(&name)).unwrap(),
            bytes,
            "regenerate {name} with HEAD_READER_RECORD=1"
        );
    }
    if record {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}

#[tokio::test]
async fn head_reader_voice_front_vectors_match_real_handlers() {
    let mut vectors = std::collections::BTreeMap::new();
    let f = voice_fixture().await;
    let params = json!({"agent_id":HEAD,"purpose":"voice_front"});
    for (name, method, now) in [
        ("voice-grant", GRANT, 100),
        ("voice-renew", GRANT, 60000),
        ("voice-end", END, 60100),
    ] {
        let result = f.voice(method, now).await;
        assert!(result.is_ok(), "{name}: {result:?}");
        capture(
            &mut vectors,
            name,
            method,
            params.clone(),
            Some(AppRoute::Phone),
            result,
        );
    }
    f.voice(GRANT, 70000).await.unwrap();
    capture(
        &mut vectors,
        "voice-module-end",
        END,
        params.clone(),
        None,
        f.module_end(READER, 70100).await,
    );
    vectors.get_mut("voice-module-end.json").unwrap()["module_principal"] = json!(READER);
    for (name, forks, catalog, reason) in [
        (
            "refused-voice-runner",
            false,
            voice_modules(),
            "fork_answer_missing",
        ),
        ("refused-voice-module", true, modules(), "module_missing"),
    ] {
        let f = if forks {
            voice_fixture().await
        } else {
            fixture()
        };
        let result = f
            .runtime
            .head_reader_op_using(
                GRANT,
                params.clone(),
                Some(AppRoute::Phone),
                &catalog,
                100,
                &f.backend,
            )
            .await;
        let error = result.as_ref().unwrap_err();
        assert_eq!(error.code, "voice_front_unavailable");
        assert_eq!(error.detail.as_ref().unwrap()["reason"], reason);
        capture(
            &mut vectors,
            name,
            GRANT,
            params.clone(),
            Some(AppRoute::Phone),
            result,
        );
    }
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/head-reader-v2");
    let record = std::env::var_os("HEAD_READER_V2_RECORD").is_some();
    if record {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    use sha2::{Digest, Sha256};
    for (name, value) in vectors {
        let mut bytes = serde_json::to_vec_pretty(&value).unwrap();
        bytes.push(b'\n');
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
        if record {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(root.join(&name)).unwrap(),
            bytes,
            "regenerate {name} with HEAD_READER_V2_RECORD=1"
        );
    }
    if record {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}

#[tokio::test]
async fn head_reader_call_vectors_match_real_handlers() {
    let mut vectors = std::collections::BTreeMap::new();
    let f = voice_fixture().await;
    for (name, call_id, now) in [
        ("call-grant", "call-one", 100),
        ("call-renew", "call-one", 200),
        ("call-replace", "call-two", 300),
        ("refused-call-renew", "call-one", 400),
    ] {
        let result = f.call(GRANT, Some(call_id), now).await;
        if name == "refused-call-renew" {
            assert_eq!(result.as_ref().unwrap_err().code, "head_reader_call_ended");
        } else {
            assert!(result.is_ok(), "{name}: {result:?}");
        }
        capture(
            &mut vectors,
            name,
            GRANT,
            json!({"agent_id":HEAD,"purpose":"voice_front","call_id":call_id}),
            Some(AppRoute::Phone),
            result,
        );
    }
    for (name, call_id, now) in [
        ("call-module-end-replaced", "call-one", 500),
        ("call-module-end-current", "call-two", 600),
    ] {
        let result = f.module_end_call(READER, call_id, now).await;
        assert!(result.is_ok(), "{name}: {result:?}");
        capture(
            &mut vectors,
            name,
            END,
            json!({"agent_id":HEAD,"purpose":"voice_front","call_id":call_id}),
            None,
            result,
        );
        vectors.get_mut(&format!("{name}.json")).unwrap()["module_principal"] = json!(READER);
    }
    f.call(GRANT, Some("call-three"), 1000).await.unwrap();
    f.runtime
        .expire_head_readers_using(121000, &voice_modules(), &f.backend)
        .await;
    capture(
        &mut vectors,
        "call-module-end-expired",
        END,
        json!({"agent_id":HEAD,"purpose":"voice_front","call_id":"call-three"}),
        None,
        f.module_end_call(READER, "call-three", 121001).await,
    );
    vectors.get_mut("call-module-end-expired.json").unwrap()["module_principal"] = json!(READER);
    capture(
        &mut vectors,
        "call-list",
        LIST,
        json!({"agent_id":HEAD}),
        Some(AppRoute::Phone),
        f.op(
            LIST,
            json!({"agent_id":HEAD}),
            Some(AppRoute::Phone),
            121002,
        )
        .await,
    );

    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/head-reader-v3");
    let record = std::env::var_os("HEAD_READER_V3_RECORD").is_some();
    if record {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    use sha2::{Digest, Sha256};
    for (name, value) in vectors {
        let mut bytes = serde_json::to_vec_pretty(&value).unwrap();
        bytes.push(b'\n');
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
        if record {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(root.join(&name)).unwrap(),
            bytes,
            "regenerate {name} with HEAD_READER_V3_RECORD=1"
        );
    }
    if record {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}

#[test]
fn head_reader_fork_callers_use_the_runner_contract() {
    assert!(
        crate::runner_head_runtime::runner_capabilities(&voice_runner_fixture().backend.describe)
            .declares_fork_answer
    );
    assert!(!crate::runner_head_runtime::runner_capabilities(&describe(true)).declares_fork_answer);
    let mut spec = PlanSpec {
        fork_callers: vec![READER.into()],
        ..Default::default()
    };
    assert!(
        plan::build_plan(&spec).is_err(),
        "fork callers sent without fork_answer"
    );
    spec.runner_capabilities.declares_fork_answer = true;
    assert_eq!(
        plan::build_plan(&spec).unwrap().value["fork_callers"],
        json!([READER])
    );
    spec.fork_callers.push(READER.into());
    assert!(
        plan::build_plan(&spec).is_err(),
        "duplicate fork principal admitted"
    );
    spec.fork_callers = vec![String::new()];
    assert!(
        plan::build_plan(&spec).is_err(),
        "empty fork principal admitted"
    );
}
