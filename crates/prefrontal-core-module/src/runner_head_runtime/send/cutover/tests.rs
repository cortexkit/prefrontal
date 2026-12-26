use super::*;
use crate::fetch_plan::plan::{self, PlanSpec};
use crate::forwarding_provider::system_text::{
    SystemTextSource, TextModel, TextSubject, OPTIONS_PARAM, OPTIONS_REVISION_PARAM,
};
use crate::persona::revision::{SourceLayerDigest, SourceLayerKind, SourceRevisionPayload};
use crate::persona_selection_test_support::{default_persona_pin, publish_catalog};
use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;
use prefrontal_core_store::agent_configuration::PersonaOptionValues;
use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
use prefrontal_core_store::{PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite};
use std::sync::Mutex;

struct Fixture {
    runtime: Arc<ManagerRuntime>,
    agent: String,
    revision: String,
}

impl Fixture {
    fn new(stamp_options: bool) -> Self {
        let runtime = crate::manager_runtime::tests::runtime();
        let agent = persona_option_test_head(&runtime);
        let root = runtime.data_dir().unwrap();
        runtime
            .store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "1".into(),
                last_success_ms: 1,
                lag_ms: 0,
                projects: vec![Placement {
                    project_id: "persona-option-project".into(),
                    workspace_id: Some("ws-cutover".into()),
                    roots: vec![root.display().to_string()],
                    rootless: false,
                }],
            })
            .unwrap();
        // The only copy of this persona comes from the ledger, as on a head
        // whose catalog plan is still waiting for the runner to apply it.
        let payload = SourceRevisionPayload {
            schema: crate::persona::PERSONA_SOURCE_REVISION_V1.into(),
            role: "swe-head".into(),
            layers: vec![SourceLayerDigest {
                tier: "registry".into(),
                logical_path: "personas/swe-head".into(),
                sha256: "19".repeat(32),
                source_kind: Some(SourceLayerKind::Embedded),
            }],
            manifest: json!({"version":1,"activation":{
                "target":"agent","contexts":[{"model_family":"any","harness":"any"}]
            },"options":[{"id":"reply_style","title":"Replies","default":"while_working","values":[
                {"id":"while_working","title":"While working","message_tool":"say"},
                {"id":"end_of_turn","title":"At the end","message_tool":"notify"}
            ]}]}),
            extends: vec![],
            skills: vec![],
            catalog_pin: None,
        };
        let mut templates = crate::persona::TemplateBundle::new("saved");
        templates.add_source("saved", "Saved SWE head prompt: {{ agent.name }}");
        let revision = PersonaRevisionWrite {
            source_revision_hash: payload.source_revision_hash(),
            role: payload.role.clone(),
            payload_json: payload.canonical_json(),
            template_bundle_json: serde_json::to_string(
                &crate::persona::revision::StoredTemplateBundle::from(&templates),
            )
            .unwrap(),
            created_at: 2,
        };
        let revision_hash = revision.source_revision_hash.clone();
        let target = format!("agent:{agent}");
        runtime
            .store
            .commit_persona_activation(&PersonaActivationInput {
                actor_subject: "operator".into(),
                actor_id: "fixture".into(),
                selector: target.clone(),
                reason: "seed the applied persona".into(),
                created_at: 2,
                changes: vec![PersonaPointerWrite {
                    target,
                    role: revision.role.clone(),
                    source_revision_hash: revision_hash.clone(),
                }],
                expected_active: None,
                revisions: vec![revision],
                renders: vec![],
                fail_after_pointer_writes: None,
            })
            .unwrap();
        let model = crate::runner_head::ModelRef {
            provider: "openai".into(),
            model: "gpt-5".into(),
            variant: None,
            service_tier: None,
        };
        let mut item = plan::head_persona_item(&model.plan_model());
        if stamp_options {
            item.params
                .insert(OPTIONS_PARAM.into(), json!({"reply_style":"while_working"}));
            item.params.insert(
                crate::forwarding_provider::system_text::MESSAGE_TOOL_PARAM.into(),
                json!("say"),
            );
            item.params
                .insert(OPTIONS_REVISION_PARAM.into(), json!(revision_hash));
        }
        let old = plan::build_plan(&PlanSpec {
            system_text_items: vec![item],
            ..Default::default()
        })
        .unwrap();
        runtime
            .store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: agent.clone(),
                    runner_module: "thalamus-harness".into(),
                    harness: "opencode2".into(),
                    native_session: "ses_options".into(),
                    project_root: root.display().to_string(),
                    model: json!(model),
                    plan: old.value,
                    plan_identity: old.identity.clone(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                3,
            )
            .unwrap();
        runtime
            .store
            .mark_runner_head_adopted(&agent, &old.identity, 4)
            .unwrap();
        runtime
            .store
            .register_head_session_scope(&agent, 4)
            .unwrap();
        Self {
            runtime,
            agent,
            revision: revision_hash,
        }
    }

    fn binding(&self) -> RunnerHeadBinding {
        self.runtime
            .store
            .runner_head_binding(&self.agent)
            .unwrap()
            .unwrap()
    }

    fn active(&self) -> String {
        self.runtime
            .store
            .active_persona_revision(&format!("agent:{}", self.agent))
            .unwrap()
            .unwrap()
    }

    fn render(&self) -> String {
        self.fetch(None, None)
    }

    /// The text that a runner gets when its fetch echoes these two stamps.
    fn fetch(&self, options: Option<PersonaOptionValues>, revision: Option<&str>) -> String {
        let row = self
            .runtime
            .store
            .session_scope_for_agent(&self.agent)
            .unwrap()
            .unwrap();
        self.runtime
            .resolve(
                &TextSubject::Head {
                    agent_id: self.agent.clone(),
                    row,
                    model: TextModel {
                        provider: "openai".into(),
                        id: "gpt-5".into(),
                        variant: None,
                    },
                    selection: None,
                    options,
                    revision: revision.map(str::to_owned),
                },
                &[],
            )
            .unwrap()
            .text
    }

    async fn send(&self, id: &str, port: &Runner) -> Result<Value, ErrorBody> {
        let group = cortexkit_role_llm_runner::capabilities::SESSION_CHANGE;
        let ops = cortexkit_role_llm_runner::capabilities::GROUPS
            .iter()
            .find(|(name, _)| *name == group)
            .unwrap()
            .1;
        self.runtime.runner_head_send_using(&self.agent, json!({"send_id":id,"prompt":"new request"}), port,
            &json!({"capabilities":[group],"majors":[{"version":cortexkit_role_llm_runner::PROVIDES,"ops":ops}]})).await
    }
}

#[derive(Default)]
struct Runner(Mutex<Vec<String>>);

#[async_trait]
impl RunnerHeadPort for Runner {
    async fn call(&self, method: &str, _params: Value) -> Result<Value, ErrorBody> {
        self.0.lock().unwrap().push(method.into());
        match method {
            "session.baseline" => Ok(
                json!({"state":"ready","baseline":{"accepted_generation":0,"applied_generation":0}}),
            ),
            "session.send" => Ok(json!({"run_id":"run-cutover"})),
            _ => panic!("unexpected call {method}"),
        }
    }
}

#[tokio::test]
async fn pending_catalog_plan_keeps_sending_and_rendering_the_applied_swe_head() {
    assert_pending_plan_serves_old_revision(true).await;
    assert_pending_plan_serves_old_revision(false).await;
}

async fn assert_pending_plan_serves_old_revision(stamp_options: bool) {
    let f = Fixture::new(stamp_options);
    let root = f.runtime.data_dir().unwrap();
    publish_catalog(&f.runtime, root, &[default_persona_pin(root)]).await;
    f.runtime
        .agent_set_persona(json!({"agent_id":f.agent,"persona":null}), Some("operator"))
        .await
        .unwrap();
    assert_eq!(
        f.runtime
            .store
            .agent_configuration(&f.agent)
            .unwrap()
            .unwrap()
            .persona_id,
        DEFAULT_HEAD_PERSONA
    );
    f.runtime
        .mark_changed_catalog_plan(&f.binding())
        .await
        .unwrap();
    assert!(f.runtime.store.catalog_plan_is_pending(&f.agent).unwrap());
    let before = f.binding().plan_identity;
    assert_eq!(
        f.runtime
            .head_message_tool(&f.agent, true)
            .unwrap()
            .as_deref(),
        Some("say")
    );
    let rendered = f.render();
    assert!(rendered.contains("Saved SWE head prompt:"));
    let runner = Runner::default();
    f.send("pending-catalog-send", &runner).await.unwrap();
    assert!(runner
        .0
        .lock()
        .unwrap()
        .iter()
        .any(|method| method == "session.send"));
    assert_eq!(f.binding().plan_identity, before);
    assert_eq!(f.active(), f.revision);
    assert_eq!(f.render(), rendered);
    assert!(f.runtime.store.catalog_plan_is_pending(&f.agent).unwrap());
}

/// Accepts a refresh the way the runners do: it fetches the new plan's text first.
struct FetchingRunner<'a> {
    head: &'a Fixture,
    options: PersonaOptionValues,
    fetched: Mutex<Vec<String>>,
}

#[async_trait]
impl RunnerHeadPort for FetchingRunner<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        assert_eq!(method, "session.refresh");
        let revision = option_delivery::stamped_revision(&params["plan"]).unwrap();
        let options = Some(self.options.clone());
        assert_eq!(self.head.active(), self.head.revision, "not accepted yet");
        *self.fetched.lock().unwrap() = vec![
            self.head.fetch(options.clone(), Some(revision)),
            self.head.fetch(options.clone(), Some(&self.head.revision)),
            self.head.fetch(options, Some(&"77".repeat(32))),
            self.head.fetch(None, Some(revision)),
        ];
        Ok(
            json!({"accepted_generation":params["generation"],"run_in_progress":false,
            "pending":{"generation":params["generation"],"policy":params["policy"]},
            "applies_from_next_run":true}),
        )
    }
}

#[tokio::test]
async fn a_changed_persona_serves_its_own_text_to_the_runner_before_it_accepts() {
    let f = Fixture::new(true);
    let root = f.runtime.data_dir().unwrap();
    publish_catalog(&f.runtime, root, &[default_persona_pin(root)]).await;
    f.runtime
        .agent_set_persona(json!({"agent_id":f.agent,"persona":null}), Some("operator"))
        .await
        .unwrap();
    let (input, options) = f
        .runtime
        .capture_runner_head_persona(&f.agent, root, false)
        .unwrap();
    let guard = input.unwrap().guard;
    let chosen = guard.persona.clone().unwrap().source_revision_hash;
    assert_ne!(chosen, f.revision);
    let model = crate::runner_head::binding_model(&f.binding()).unwrap();
    let mut spec = PlanSpec {
        system_text_items: vec![plan::head_persona_item(&model.plan_model())],
        // A provider without an answer keeps its item from the plan before.
        provider_observations: [(
            plan::CORE_PROVIDER.to_owned(),
            crate::fetch_plan::provider::ProviderObservation::Available,
        )]
        .into(),
        ..Default::default()
    };
    option_delivery::stamp(&mut spec, &options);
    let mut plan = plan::build_plan(&spec).unwrap();
    plan.catalog_guard = Some(guard);

    let old = f.render();
    let runner = FetchingRunner {
        head: &f,
        options: options.values.clone(),
        fetched: Mutex::default(),
    };
    crate::runner_head_refresh::refresh_composed(
        &f.runtime.store,
        &f.binding(),
        &runner,
        &plan,
        Some(crate::runner_head_refresh::Policy::Immediately),
        false,
        9,
    )
    .await
    .unwrap();

    assert_eq!(
        f.active(),
        chosen,
        "acceptance activates the chosen persona"
    );
    let new = f.fetch(Some(options.values.clone()), Some(&chosen));
    assert_ne!(new, old);
    let fetched = runner.fetched.into_inner().unwrap();
    assert_eq!(
        fetched[0], new,
        "the new plan's own stamp gets the new text"
    );
    for other in &fetched[1..] {
        assert_eq!(other, &old, "any other stamp gets the persona in effect");
    }
}
