use super::*;
use crate::agent_configuration::{ChangeRequest, ReadRequest};
use crate::fetch_plan::plan::{self, RunnerCapabilities};
use crate::flow_relay::FlowScopeDirectory;
use crate::forwarding_provider::system_text::{SystemTextSource, TextModel, TextSubject};
use crate::persona_selection_test_support::{catalog_fixture, CatalogFixture};
use crate::runner_head::ModelRef;
use crate::runner_head_runtime::{persona_option_test_head, RunnerHeadPlanTarget};
use async_trait::async_trait;
use prefrontal_core_store::{PersonaActivationInput, PersonaPointerWrite};
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Default)]
enum Reply {
    #[default]
    Accept,
    Refuse,
    LoseAcknowledgement,
}

#[derive(Default)]
struct State {
    disposition: Reply,
    accepted_generation: u64,
    applied_generation: u64,
    accepted_policy: Value,
    accepted_plan: Value,
    calls: Vec<String>,
    last_send: Value,
}

#[derive(Clone, Default)]
struct Runner(Arc<Mutex<State>>);

#[async_trait]
impl RunnerHeadPort for Runner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        let mut state = self.0.lock().unwrap();
        state.calls.push(method.into());
        match method {
            "session.refresh" => {
                if matches!(state.disposition, Reply::Refuse) {
                    return Err(refuse("fixture_refused", "did not accept"));
                }
                state.accepted_generation = params["generation"].as_u64().unwrap();
                state.accepted_policy = params["policy"].clone();
                state.accepted_plan = params["plan"].clone();
                if matches!(state.disposition, Reply::LoseAcknowledgement) {
                    return Err(refuse("runner_head_outcome_unknown", "reply was lost"));
                }
                Ok(json!({"accepted_generation":params["generation"],
                    "pending":{"generation":params["generation"],"policy":params["policy"]},
                    "run_in_progress":false,"applies_from_next_run":true}))
            }
            "session.baseline" => Ok(json!({"state":"ready","baseline":{
                "accepted_generation":state.accepted_generation,
                "applied_generation":state.applied_generation,
                "pending": (state.applied_generation < state.accepted_generation).then(|| json!({
                    "generation":state.accepted_generation,"policy":state.accepted_policy
                }))
            }})),
            "session.send" => {
                state.last_send = params;
                state.applied_generation = state.accepted_generation;
                Ok(json!({"run_id":"run-options"}))
            }
            _ => panic!("unexpected call {method}"),
        }
    }
}

struct Backend {
    store: Arc<AlfonsoCoreStore>,
    runner: Runner,
    can_refresh: bool,
}

impl Backend {
    fn describe(&self) -> Value {
        let ops = cortexkit_role_llm_runner::capabilities::GROUPS
            .iter()
            .find(|(group, _)| *group == SESSION_CHANGE)
            .unwrap()
            .1;
        if self.can_refresh {
            json!({"capabilities":[SESSION_CHANGE],"majors":[{
                "version":cortexkit_role_llm_runner::PROVIDES,"ops":ops
            }]})
        } else {
            json!({"capabilities":[],"majors":[]})
        }
    }
}

#[async_trait]
impl RunnerHeadStartBackend for Backend {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        Ok(RunnerHeadPlanTarget {
            harness: "opencode2",
            native_session: "ses_options".into(),
            root: request.project_root.clone().into(),
            port: Box::new(self.runner.clone()),
            head_scope: self.store.resolve_head_scope("ses_options").unwrap(),
            describe: self.describe(),
            runner_capabilities: RunnerCapabilities::default(),
        })
    }

    async fn compose(
        &self,
        _: &AdoptRequest,
        _: &RunnerHeadPlanTarget,
        _: bool,
    ) -> Result<plan::FetchPlan, ErrorBody> {
        panic!("option delivery must not recompose the head")
    }

    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        Ok(())
    }

    async fn register(&self, _: &RunnerHeadBinding) {}
}

struct Fixture {
    runtime: Arc<ManagerRuntime>,
    backend: Backend,
    agent: String,
    model: ModelRef,
    catalog: CatalogFixture,
}

impl Fixture {
    fn persona_pin(root: &Path, extra_option: bool, version: &str) -> Value {
        use crate::persona_selection_test_support::package_pin;
        use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;

        let mut options = vec![
            json!({"id":"reply_style", "title":"Replies", "default":"while_working", "values":[
                {"id":"while_working", "title":"While working", "message_tool":"say"},
                {"id":"end_of_turn", "title":"At the end", "message_tool":"notify"}
            ]}),
        ];
        let mut template = "{% if options.reply_style == 'while_working' %}Fixture speaks now.{% else %}Fixture waits.{% endif %}".to_owned();
        if extra_option {
            options.push(
                json!({"id":"detail","title":"Detail","default":"brief","values":[
                    {"id":"brief","title":"Brief"},{"id":"full","title":"Full"}
                ]}),
            );
            template.push_str("\n{% if options.detail == 'full' %}Full detail fixture.{% else %}Brief detail fixture.{% endif %}\n");
        }
        package_pin(
            root,
            json!({
                "schema":"ck-package/v1", "name":DEFAULT_HEAD_PERSONA, "version":version, "kind":"persona",
                "summary":"Test reply styles", "license":"MIT", "source":"https://example.test/personas",
                "requires":{"capabilities":[],"packages":{}},
                "body":{"prompt":"prompt.jinja","capabilities":[],"skills":[],"flows":[],"options":options}
            }),
            None,
            &template,
            true,
        )
    }

    async fn install_catalog(runtime: &ManagerRuntime, extra_option: bool) -> CatalogFixture {
        let root = runtime.data_dir().unwrap();
        let catalog = catalog_fixture(runtime, root);
        catalog
            .publish(3, &[Self::persona_pin(root, extra_option, "1.0.0")])
            .await;
        catalog
    }

    async fn new(extra_option: bool) -> Self {
        let runtime = crate::manager_runtime::tests::runtime();
        let agent = persona_option_test_head(&runtime);
        let catalog = Self::install_catalog(&runtime, extra_option).await;
        let root = runtime.data_dir().unwrap();
        let (input, _) = runtime
            .capture_runner_head_persona(&agent, root, false)
            .unwrap();
        let revision = input.unwrap().guard.persona.unwrap();
        let target = format!("agent:{agent}");
        runtime
            .store
            .commit_persona_activation(&PersonaActivationInput {
                actor_subject: "operator".into(),
                actor_id: "test".into(),
                selector: target.clone(),
                reason: "activate the fixture's persona".into(),
                created_at: 2,
                changes: vec![PersonaPointerWrite {
                    target,
                    role: revision.role.clone(),
                    source_revision_hash: revision.source_revision_hash.clone(),
                }],
                expected_active: None,
                revisions: vec![revision],
                renders: vec![],
                fail_after_pointer_writes: None,
            })
            .unwrap();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5".into(),
            variant: None,
            service_tier: None,
        };
        let backend = Backend {
            store: runtime.store.clone(),
            runner: Runner::default(),
            can_refresh: true,
        };
        let f = Self {
            runtime,
            backend,
            agent,
            model,
            catalog,
        };
        let plan = f.compose().await;
        f.runtime
            .store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: f.agent.clone(),
                    runner_module: "thalamus-harness".into(),
                    harness: "opencode2".into(),
                    native_session: "ses_options".into(),
                    project_root: f.runtime.data_dir().unwrap().display().to_string(),
                    model: json!(f.model),
                    plan: plan.value,
                    plan_identity: plan.identity.clone(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                3,
            )
            .unwrap();
        f.runtime
            .store
            .mark_runner_head_adopted(&f.agent, &plan.identity, 4)
            .unwrap();
        f.runtime
            .store
            .register_head_session_scope(&f.agent, 4)
            .unwrap();
        f
    }

    async fn compose(&self) -> plan::FetchPlan {
        self.compose_with(RunnerCapabilities::default()).await
    }

    async fn compose_with(&self, runner_capabilities: RunnerCapabilities) -> plan::FetchPlan {
        let root = self.runtime.data_dir().unwrap();
        let (_, options) = self
            .runtime
            .capture_runner_head_persona(&self.agent, root, false)
            .unwrap();
        let mut spec = PlanSpec {
            runner_capabilities,
            system_text_items: vec![plan::head_persona_item(&self.model.plan_model())],
            ..Default::default()
        };
        stamp(&mut spec, &options);
        self.runtime
            .compose_runner_core_tools(
                &mut spec,
                &[],
                root,
                &self.agent,
                false,
                false,
                &json!([]),
                &options,
            )
            .await
            .unwrap();
        plan::configure_head_reply_fields(&mut spec);
        plan::build_plan(&spec).unwrap()
    }

    async fn save(&self, revision: i64, id: &str, value: &str) -> i64 {
        self.save_options(revision, &[(id, value)]).await
    }

    async fn save_options(&self, revision: i64, options: &[(&str, &str)]) -> i64 {
        self.runtime.configure_agent_using(serde_json::from_value::<ChangeRequest>(json!({
            "agentId":self.agent,"requestKey":format!("save-{revision}"),"expectedRevision":revision,
            "changes": options.iter().map(|(id, value)| json!({"kind":"option","id":id,"value":value})).collect::<Vec<_>>()
        })).unwrap(), &self.backend).await.unwrap().revision
    }

    async fn send(&self) {
        self.runtime
            .runner_head_send_using(
                &self.agent,
                json!({"send_id":"option-turn","prompt":"Hello"}),
                &self.backend.runner,
                &self.backend.describe(),
            )
            .await
            .unwrap();
    }

    fn binding(&self) -> RunnerHeadBinding {
        self.runtime
            .store
            .runner_head_binding(&self.agent)
            .unwrap()
            .unwrap()
    }

    fn voice_uses_say(&self) -> bool {
        self.runtime.bound_head_uses_say(&self.binding()).unwrap()
    }

    fn render(&self, echo: Option<PersonaOptionValues>) -> String {
        self.runtime
            .resolve(
                &TextSubject::Head {
                    agent_id: self.agent.clone(),
                    row: self
                        .runtime
                        .store
                        .session_scope_for_agent(&self.agent)
                        .unwrap()
                        .unwrap(),
                    model: TextModel {
                        provider: "openai".into(),
                        id: "gpt-5".into(),
                        variant: None,
                    },
                    selection: None,
                    options: echo,
                    revision: None,
                },
                &[],
            )
            .unwrap()
            .text
    }

    async fn option_reply(&self, id: &str) -> Value {
        self.runtime
            .read_agent_configuration(ReadRequest {
                agent_id: self.agent.clone(),
            })
            .await
            .unwrap()["options"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == id)
            .unwrap()
            .clone()
    }
}

fn assert_tool(plan: &Value, selected: &str, unselected: &str) {
    assert_eq!(self_params(plan).unwrap()[MESSAGE_TOOL_PARAM], selected);
    let item = &plan["tool_items"][0];
    assert_eq!(item["preset"], crate::runner_head_tools::PRESET);
    assert_eq!(
        item["params"][MESSAGE_TOOL_PARAM].as_str(),
        (selected == "say").then_some("say")
    );
    let offered = forwarding_provider::answer_catalog_offering(
        &json!({"preset":item["preset"],"params":item["params"]}),
        &ServedTools::from_catalog_modules(&[]),
        None,
        true,
    )
    .unwrap();
    for tools in [
        &offered["tools"],
        &plan["composition"]["providers"][0]["tools"],
    ] {
        let names = tools
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect::<Vec<_>>();
        assert!(names.contains(&selected), "{names:?}");
        assert!(!names.contains(&unselected), "{names:?}");
    }
    assert_eq!(
        plan["composition_digest"],
        jcs_digest(&plan["composition"]).unwrap()
    );
}

#[tokio::test]
async fn option_save_refreshes_the_accepted_plan_and_provider_in_both_directions() {
    let f = Fixture::new(false).await;
    let before = f.binding().plan;
    assert!(f.voice_uses_say());
    assert_tool(&before, "say", "notify");

    assert_eq!(f.save(0, "reply_style", "end_of_turn").await, 1);
    let after = f.binding().plan;
    assert_tool(&after, "notify", "say");
    assert_ne!(before["composition_digest"], after["composition_digest"]);
    for param in ["exclude", "relayed_tools", "omit_head_tools"] {
        assert_eq!(
            before["tool_items"][0]["params"][param],
            after["tool_items"][0]["params"][param]
        );
    }
    let option = f.option_reply("reply_style").await;
    assert_eq!(option["value"], "end_of_turn");
    assert_eq!(option["applied"], option["value"]);
    assert_eq!(
        f.backend.runner.0.lock().unwrap().accepted_policy,
        "immediately"
    );
    assert_eq!(
        runner_head_refresh::pending_changes(&f.runtime.store, &f.binding())
            .await
            .unwrap()["pending"],
        false
    );
    assert!(!f.runtime.store.catalog_plan_is_pending(&f.agent).unwrap());
    assert!(!f.voice_uses_say());
    f.send().await;
    assert!(f.render(None).contains("Fixture waits."));

    let (input, _) = f
        .runtime
        .capture_runner_head_persona(&f.agent, f.runtime.data_dir().unwrap(), false)
        .unwrap();
    let waiting = input.unwrap().guard;
    let mut previous = waiting.signature.clone();
    previous
        .pins
        .insert("fixture".into(), "waiting change".into());
    f.runtime
        .store
        .mark_catalog_plan_pending(&f.agent, &waiting, &previous)
        .unwrap();
    assert!(f.runtime.store.catalog_plan_is_pending(&f.agent).unwrap());
    assert_eq!(f.save(1, "reply_style", "while_working").await, 2);
    assert!(f.runtime.store.catalog_plan_is_pending(&f.agent).unwrap());
    assert_eq!(f.binding().plan, before);
    assert_tool(
        &f.backend.runner.0.lock().unwrap().accepted_plan,
        "say",
        "notify",
    );
    assert!(f.voice_uses_say());
}

#[tokio::test]
async fn saving_an_option_for_a_pending_persona_does_not_refresh_the_accepted_plan() {
    let f = Fixture::new(false).await;
    let before = f.binding().plan;
    assert_tool(&before, "say", "notify");
    let root = f.runtime.data_dir().unwrap();
    f.catalog
        .publish(4, &[Fixture::persona_pin(root, false, "1.1.0")])
        .await;
    f.save(0, "reply_style", "end_of_turn").await;

    assert_eq!(
        f.binding().plan,
        before,
        "the runner must not accept a hybrid of both personas"
    );
    let rebuilt = f.compose().await.value;
    assert_ne!(stamped_revision(&rebuilt), stamped_revision(&before));
    assert_tool(&rebuilt, "notify", "say");
}

#[tokio::test]
async fn reply_tool_swaps_match_full_unprotected_catalogs_with_or_without_notify_selected() {
    use crate::fetch_plan::head_tool_groups::{Selection, ASK, NOTIFY};
    use crate::persona::manifest::{CapabilityDelivery, PersonaCapability, PersonaNeed};
    let f = Fixture::new(false).await;
    let capabilities = super::super::runner_capabilities(&pi_describe());
    let root = f.runtime.data_dir().unwrap();
    let served = f
        .runtime
        .runner_core_tools(ServedTools::from_catalog_modules(&[]), root)
        .await
        .unwrap();
    let mut groups = vec![ASK];
    for selected_notify in [false, true] {
        if selected_notify {
            groups.push(NOTIFY);
        }
        let declarations: Vec<_> = groups
            .iter()
            .map(|tag| PersonaCapability {
                capability: (*tag).into(),
                need: PersonaNeed::Mandatory,
                default_delivery: CapabilityDelivery::Direct,
            })
            .collect();
        let full = |tool: &str| {
            let mut spec = PlanSpec {
                runner_capabilities: capabilities,
                system_text_items: vec![plan::head_persona_item(&f.model.plan_model())],
                ..Default::default()
            };
            let groups = Selection::from_choices(&declarations, &[], false, true).unwrap();
            let omitted: Vec<_> = groups.omitted_tools(true).collect();
            crate::runner_head_tools::use_runner_head_tools_with_selection(
                &mut spec,
                &served,
                false,
                Some(tool),
                false,
                None,
                &omitted,
                groups.meetings(),
            )
            .unwrap();
            plan::configure_head_reply_fields(&mut spec);
            let mut plan = plan::build_plan(&spec).unwrap();
            plan.value["system_text_items"][0]["facts"] =
                json!({"tools": plan.tool_names, "fixture": "keep"});
            plan.value
        };
        let before = full("say");
        assert_eq!(before["reply_method"], "say");
        assert!(before.get("turn_end_word").is_some());
        assert!(before.get("answer_check").is_some());
        let mut refreshed = before.clone();
        replace_message_tool(&mut refreshed, "notify", &served, &capabilities).unwrap();
        assert_eq!(refreshed, full("notify"));
        replace_message_tool(&mut refreshed, "say", &served, &capabilities).unwrap();
        assert_eq!(refreshed, before);
    }
}

fn pi_describe() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../test-vectors/thalamus-new-rules-describe-v3/pi.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn before_send_repairs_stale_reply_fields_without_an_option_edit() {
    let f = Fixture::new(false).await;
    let describe = pi_describe();
    let capabilities = super::super::runner_capabilities(&describe);
    let said = f.compose_with(capabilities).await.value;
    assert_eq!(f.save(0, "reply_style", "end_of_turn").await, 1);
    let binding = f.binding();
    let mut stale = binding.plan.clone();
    for member in ["turn_end_word", "answer_check", "reply_method"] {
        stale[member] = said[member].clone();
    }
    runner_head_refresh::refresh_options(&f.runtime.store, &binding, &f.backend.runner, &stale, 5)
        .await
        .unwrap();
    assert_eq!(f.binding().plan, stale);

    f.runtime
        .runner_head_send_using(
            &f.agent,
            json!({"send_id":"option-turn","prompt":"Hello"}),
            &f.backend.runner,
            &describe,
        )
        .await
        .unwrap();
    assert_eq!(f.binding().plan, f.compose_with(capabilities).await.value);
}

/// A runner's update can declare new reply members for every head on the same day.
#[tokio::test]
async fn reply_fields_that_are_only_missing_wait_for_the_ordinary_refresh() {
    let f = Fixture::new(false).await;
    let describe = pi_describe();
    let before = f.binding();
    for member in ["turn_end_word", "answer_check", "reply_method"] {
        assert!(before.plan.get(member).is_none());
    }
    f.runtime
        .runner_head_send_using(
            &f.agent,
            json!({"send_id":"option-turn","prompt":"Hello"}),
            &f.backend.runner,
            &describe,
        )
        .await
        .unwrap();
    assert_eq!(f.binding().plan, before.plan);
}

#[tokio::test]
async fn option_generations_do_not_hide_an_unrelated_waiting_plan_change() {
    let f = Fixture::new(false).await;
    assert_eq!(f.save(0, "reply_style", "end_of_turn").await, 1);
    let binding = f.binding();
    let mut next = binding.plan.clone();
    next["system_text_items"][0]["params"]["fixture_prompt_setting"] = json!("queued");
    {
        let _guard = runner_head_refresh::head_lock(&f.agent).await;
        runner_head_refresh::refresh(
            &f.runtime.store,
            &binding,
            &f.backend.runner,
            &next,
            None,
            false,
            crate::clock::now_ms(),
        )
        .await
        .unwrap();
    }
    let pending = runner_head_refresh::pending_changes(&f.runtime.store, &f.binding())
        .await
        .unwrap();
    assert_eq!(pending["pending"], true);
    let generation = pending["pending_generation"].clone();

    assert_eq!(f.save(1, "reply_style", "while_working").await, 2);
    let accepted = f.binding();
    assert_eq!(
        accepted.plan["system_text_items"][0]["params"]["fixture_prompt_setting"],
        "queued"
    );
    let pending = runner_head_refresh::pending_changes(&f.runtime.store, &accepted)
        .await
        .unwrap();
    assert_eq!(pending["pending_generation"], generation);
    assert_ne!(
        generation,
        json!(f.backend.runner.0.lock().unwrap().accepted_generation)
    );

    // Both the active option generation and the one moved to history are hidden.
    assert_eq!(f.save(2, "reply_style", "end_of_turn").await, 3);
    let pending = runner_head_refresh::pending_changes(&f.runtime.store, &f.binding())
        .await
        .unwrap();
    assert_eq!(pending["pending_generation"], generation);
}

#[tokio::test]
async fn refused_option_delivery_leaves_the_save_committed_and_retries_before_send() {
    let f = Fixture::new(false).await;
    let before = f.binding().plan;
    f.backend.runner.0.lock().unwrap().disposition = Reply::Refuse;
    assert_eq!(f.save(0, "reply_style", "end_of_turn").await, 1);
    assert_eq!(f.binding().plan, before);
    let option = f.option_reply("reply_style").await;
    assert_eq!(option["value"], "end_of_turn");
    assert_eq!(option["applied"], "while_working");
    assert!(!f.voice_uses_say());

    f.backend.runner.0.lock().unwrap().disposition = Reply::Accept;
    f.send().await;
    assert_tool(&f.binding().plan, "notify", "say");
    let calls = &f.backend.runner.0.lock().unwrap().calls;
    assert_eq!(calls.last().unwrap(), "session.send");
    assert_eq!(
        calls
            .iter()
            .filter(|call| *call == "session.refresh")
            .count(),
        2
    );
}

#[tokio::test]
async fn lost_option_ack_reconciles_before_send_and_only_core_plans_can_supply_render_options() {
    let f = Fixture::new(false).await;
    let original = f.binding().plan;
    f.save(0, "reply_style", "end_of_turn").await;
    let before = f.binding().plan;
    f.backend.runner.0.lock().unwrap().disposition = Reply::LoseAcknowledgement;
    assert_eq!(f.save(1, "reply_style", "while_working").await, 2);
    assert_eq!(f.binding().plan, before);
    assert_eq!(f.backend.runner.0.lock().unwrap().accepted_plan, original);
    assert!(!f.voice_uses_say());
    assert!(f.render(None).contains("Fixture waits."));
    assert!(f
        .render(stamp_values(&original))
        .contains("Fixture speaks now."));
    let mut forged = stamp_values(&original).unwrap();
    forged.insert("another_option".into(), "another_value".into());
    assert!(f.render(Some(forged)).contains("Fixture waits."));

    f.send().await;
    assert!(f.voice_uses_say());
    assert_eq!(f.binding().plan, original);
    let calls = &f.backend.runner.0.lock().unwrap().calls;
    assert!(calls.ends_with(&["session.baseline".into(), "session.send".into()]));
    assert_eq!(
        calls
            .iter()
            .filter(|call| *call == "session.refresh")
            .count(),
        2
    );
}

#[tokio::test]
async fn no_session_change_leaves_delivery_for_a_new_session_or_a_capable_send_after_restart() {
    let mut f = Fixture::new(false).await;
    f.backend.can_refresh = false;
    let old = f.binding().plan;
    assert_eq!(f.save(0, "reply_style", "end_of_turn").await, 1);
    f.send().await;
    assert_eq!(f.binding().plan, old);
    assert_eq!(f.backend.runner.0.lock().unwrap().calls, ["session.send"]);
    let option = f.option_reply("reply_style").await;
    assert_eq!(option["applied"], "while_working");
    assert_eq!(option["value"], "end_of_turn");
    assert_tool(&f.compose().await.value, "notify", "say");

    let root = f.runtime.data_dir().unwrap().to_owned();
    f.runtime = Arc::new(ManagerRuntime::new_for_tests(
        f.backend.store.clone(),
        root.join("conn.json"),
        root.join("store.db"),
        root.clone(),
    ));
    // Production startup attaches a new consumer and reads the install target.
    f.catalog = Fixture::install_catalog(&f.runtime, false).await;
    f.backend.can_refresh = true;
    assert_eq!(f.save(0, "reply_style", "end_of_turn").await, 1);
    assert_eq!(f.binding().plan, old);
    f.send().await;
    assert_tool(&f.binding().plan, "notify", "say");
    assert_eq!(
        f.runtime
            .store
            .agent_configuration(&f.agent)
            .unwrap()
            .unwrap()
            .revision,
        1
    );
}

#[tokio::test]
async fn delayed_delivery_uses_latest_options_and_non_tool_values_only_change_text() {
    let mut f = Fixture::new(true).await;
    let initial = f.binding().plan;
    assert!(f.render(None).contains("Brief detail fixture."));

    f.backend.can_refresh = false;
    assert_eq!(f.save(0, "reply_style", "end_of_turn").await, 1);
    f.backend.can_refresh = true;
    assert_eq!(
        f.save_options(1, &[("reply_style", "while_working"), ("detail", "full")])
            .await,
        2
    );
    let accepted = f.binding().plan;
    assert_eq!(accepted["composition"], initial["composition"]);
    assert_eq!(accepted["tool_items"], initial["tool_items"]);
    assert!(f.render(None).contains("Full detail fixture."));
    assert!(f.voice_uses_say());

    // The earlier Save's delivery runs late. It must not send another refresh.
    f.runtime
        .refresh_saved_head_options(&f.agent, &f.backend)
        .await
        .unwrap();
    assert_eq!(f.binding().plan, accepted);
    assert_eq!(
        f.backend.runner.0.lock().unwrap().calls,
        ["session.refresh"]
    );

    f.backend.can_refresh = false;
    assert_eq!(f.save(2, "detail", "brief").await, 3);
    assert!(
        !f.voice_uses_say(),
        "voice must compare non-tool options too"
    );
}

#[tokio::test]
async fn reverting_to_the_bound_style_reconciles_an_unacknowledged_intermediate_style() {
    let f = Fixture::new(false).await;
    let original = f.binding().plan;
    f.backend.runner.0.lock().unwrap().disposition = Reply::LoseAcknowledgement;
    assert_eq!(f.save(0, "reply_style", "end_of_turn").await, 1);
    assert_eq!(f.binding().plan, original);
    f.backend.runner.0.lock().unwrap().disposition = Reply::Accept;
    assert_eq!(f.save(1, "reply_style", "while_working").await, 2);
    assert_eq!(f.binding().plan, original);
    assert!(f.voice_uses_say());
    let runner = f.backend.runner.0.lock().unwrap();
    assert_eq!(runner.calls.first().unwrap(), "session.refresh");
    assert_eq!(runner.calls.last().unwrap(), "session.refresh");
    assert!(runner.calls.len() > 2);
    assert!(runner.calls[1..runner.calls.len() - 1]
        .iter()
        .all(|call| call == "session.baseline"));
    assert_eq!(runner.accepted_plan, original);
}

#[tokio::test]
async fn a_first_send_replay_does_not_deliver_options_or_replace_the_recorded_request() {
    use prefrontal_core_store::runner_head_typed::PreparedFirstSend;

    let mut f = Fixture::new(false).await;
    let binding = f.binding();
    let recorded = PreparedFirstSend::new(
        &binding.plan_identity,
        &json!({
            "send_id":"option-turn","prompt":"original words","plan":binding.plan
        }),
    )
    .unwrap();
    assert!(f
        .runtime
        .store
        .record_typed_runner_head_first_send(&binding, &recorded)
        .unwrap());
    f.backend.can_refresh = false;
    assert_eq!(f.save(0, "reply_style", "end_of_turn").await, 1);
    f.backend.can_refresh = true;
    f.send().await;
    let runner = f.backend.runner.0.lock().unwrap();
    assert_eq!(runner.calls, ["session.send"]);
    assert_eq!(runner.last_send["prompt"], "original words");
    assert_eq!(f.binding().plan, binding.plan);
}
