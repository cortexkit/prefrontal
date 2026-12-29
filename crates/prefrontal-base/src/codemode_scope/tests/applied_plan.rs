use super::*;
use crate::fetch_plan::head_selection::HeadSelection;
use crate::head_tools::{CallFailure, HeadTools, RouteLease};
use crate::BoxFuture;
use prefrontal_core_store::relay_record::RelayContext;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::runner_head_typed::{
    Acknowledgement, JournalEntry, Outcome, Policy, PreparedPlan, RouteProjection,
};
use std::sync::atomic::AtomicBool;

const PROVIDER: &str = "cerebellum";
const MAGIC_CONTEXT: &str = "magic-context";
const PLUGIN_TAG: &str = "plugin:cortexkit.notion/v1";

fn plexus_plugin_catalog_sample() -> Value {
    use sha2::{Digest, Sha256};

    let bytes = include_bytes!(
        "../../../../../test-vectors/plexus-reader-checks/plugin-codemode-v1/catalog.json"
    );
    let sums = include_str!(
        "../../../../../test-vectors/plexus-reader-checks/plugin-codemode-v1/SHA256SUMS"
    );
    assert_eq!(
        sums.trim_end(),
        format!("{:x}  catalog.json", Sha256::digest(bytes))
    );
    serde_json::from_slice(bytes).unwrap()
}

pub(super) enum ProviderCatalog {
    Cerebellum,
    MagicContext,
    HeadCompaction {
        compacting: bool,
    },
    Plexus,
    PlexusRenamed,
    PlexusPluginSample,
    WorkerAft {
        starting: Option<&'static str>,
    },
    Programs {
        broca_supports_programs: bool,
        broca_refusal: Mutex<Option<&'static str>>,
        entorhinal_down: bool,
    },
}

const ADMISSION_EXHAUSTED: &str = "preflight_admission_retry_exhausted";
const UNAVAILABLE: &str = "preflight_unavailable";
const NOT_SENT: &str =
    "request not sent: route.open admission retry budget exhausted after 2 attempts (10003 ms)";
const OUTCOME_UNKNOWN: &str = "request outcome unknown: route closed by close_handle";

impl crate::head_tools::Port for ProviderCatalog {
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async move {
            let (module, capabilities) = match self {
                Self::Cerebellum => (PROVIDER, vec!["tool-provider/v1", "call-modes/v1"]),
                Self::Plexus | Self::PlexusRenamed | Self::PlexusPluginSample => (
                    "plexus",
                    vec!["tool-provider/v1", "call-modes/v1", CAPABILITY],
                ),
                Self::MagicContext | Self::HeadCompaction { .. } => {
                    (MAGIC_CONTEXT, vec!["tool-provider/v1", "call-modes/v1"])
                }
                Self::WorkerAft { .. } => (
                    "aft",
                    vec!["tool-provider/v1", "call-modes/v1", "worker-runs/v1"],
                ),
                Self::Programs { .. } => (
                    PREFRONTAL_MODULE_ID,
                    vec![
                        "tool-provider/v1",
                        "call-modes/v1",
                        crate::codemode_head::CAPABILITY,
                    ],
                ),
            };
            let mut modules =
                vec![json!({"module_id":module,"capabilities":{"provides":capabilities}})];
            if matches!(self, Self::HeadCompaction { .. }) {
                modules.push(json!({"module_id":"entorhinal","capabilities":{
                    "provides":["tool-provider/v1","call-modes/v1"]
                }}));
            }
            if let Self::WorkerAft {
                starting: Some(provider),
            } = self
            {
                if *provider == "aft" {
                    modules[0]["state"] = json!("starting");
                } else {
                    modules.push(
                        json!({"module_id":provider,"state":"restarting","capabilities":{
                            "provides":["tool-provider/v1","call-modes/v1","worker-runs/v1"]
                        }}),
                    );
                }
            }
            if let Self::Programs {
                broca_supports_programs,
                ..
            } = self
            {
                modules.push(json!({"module_id":"entorhinal","capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}}));
                let mut provides = vec!["tool-provider/v1"];
                if *broca_supports_programs {
                    provides.push("call-modes/v1");
                }
                modules.push(json!({"module_id":"broca","capabilities":{"provides":provides}}));
            }
            Ok(modules)
        })
    }

    fn granted_plugin_tags<'a>(
        &'a self,
        agent: &'a str,
    ) -> BoxFuture<'a, Result<BTreeSet<String>, String>> {
        assert_eq!(agent, "agent_head");
        Box::pin(async {
            let tags: &[&str] = match self {
                Self::Plexus => &[PLUGIN_TAG],
                Self::PlexusRenamed => &[],
                Self::PlexusPluginSample => &["plugin:alpha/v1", "plugin:zeta/v1"],
                _ => panic!("the program must only query Plexus for plugin grants"),
            };
            Ok(tags.iter().map(|tag| (*tag).into()).collect())
        })
    }

    fn scoped_run_catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, ErrorBody>> {
        Box::pin(async move {
            use crate::fetch_plan::preflight::PreflightError;
            let failure = match (self, module) {
                (Self::Programs { broca_refusal, .. }, "broca") => {
                    match *broca_refusal.lock().unwrap() {
                        Some(ADMISSION_EXHAUSTED) => Some(PreflightError::Transport {
                            module: module.into(),
                            stage: "core call admission",
                            code: ADMISSION_EXHAUSTED.into(),
                            message: NOT_SENT.into(),
                        }),
                        Some(UNAVAILABLE) => Some(PreflightError::Transport {
                            module: module.into(),
                            stage: "subc call (send status unknown)",
                            code: UNAVAILABLE.into(),
                            message: OUTCOME_UNKNOWN.into(),
                        }),
                        Some(code) => Some(PreflightError::Refused {
                            module: module.into(),
                            code: code.into(),
                            message: "scope does not authorize the provider read".into(),
                            temporary: None,
                        }),
                        None => None,
                    }
                }
                (
                    Self::Programs {
                        entorhinal_down: true,
                        ..
                    },
                    "entorhinal",
                ) => Some(PreflightError::Transport {
                    module: module.into(),
                    stage: "core call admission",
                    code: "preflight_not_sent".into(),
                    message: "route unavailable".into(),
                }),
                (
                    Self::WorkerAft {
                        starting: Some(provider),
                    },
                    module,
                ) if *provider == module => {
                    panic!("a provider the daemon is starting or restarting must not be queried")
                }
                _ => None,
            };
            if let Some(error) = failure {
                return Err(ErrorBody::new(error.code(), &error.to_string()));
            }
            self.scoped_catalog(module, root, request, scope)
                .await
                .map_err(|message| ErrorBody::new("catalog_fetch_failed", &message))
        })
    }

    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        if matches!(self, Self::WorkerAft { .. }) {
            assert_eq!(module, "aft");
            assert!(scope.agent_id.is_empty());
            let mut tools = vec![json!({"name":"write","modes":["codemode"]})];
            if request == json!({"preset":"worker","params":{}}) {
                tools.push(json!({"name":"read","modes":["classic","codemode"]}));
            }
            return Box::pin(async move { Ok(json!({"tools":tools})) });
        }
        assert_eq!(scope.session_id, "ses_head");
        if matches!(self, Self::PlexusPluginSample) {
            let sample = plexus_plugin_catalog_sample();
            assert_eq!(module, "plexus");
            assert_eq!(scope.attributes.agent_id.as_deref(), Some("agent_head"));
            assert_eq!(sample["request"]["name"], "tool.catalog");
            assert_eq!(request["preset"], sample["request"]["arguments"]["preset"]);
            assert_eq!(
                request["params"]["tools"],
                sample["request"]["arguments"]["params"]["tools"]
            );
            return Box::pin(async move { Ok(sample["reply"].clone()) });
        }
        if matches!(self, Self::Plexus) {
            assert_eq!(module, "plexus");
            assert_eq!(scope.attributes.agent_id.as_deref(), Some("agent_head"));
            let search = json!({"name":"code_search","capabilities":["code.search.public/v1","plexus:code.search/v1"],"modes":["classic","codemode"]});
            if request["params"].get("tools").is_none() {
                return Box::pin(async move { Ok(json!({"tools":[search]})) });
            }
            assert_eq!(
                request["params"]["tools"],
                json!(["code_search", PLUGIN_TAG])
            );
            return Box::pin(async move {
                Ok(json!({"tools":[
                    search,
                    {"name":"notion_find_page","capabilities":[PLUGIN_TAG],"modes":["codemode"]},
                    {"name":"notion_classic","capabilities":[PLUGIN_TAG],"modes":["classic"]}
                ]}))
            });
        }
        if matches!(self, Self::PlexusRenamed) {
            assert_eq!(module, "plexus");
            return Box::pin(async move {
                let mut tools = vec![
                    json!({"name":"web_search","capabilities":["plexus:web.search/v1","web.search/v1"],"modes":["classic","codemode"]}),
                    json!({"name":"github_code_search","capabilities":["code.search.public/v1","plexus:code.search/v1"],"modes":["classic","codemode"]}),
                ];
                if let Some(names) = request["params"]["tools"].as_array() {
                    tools.retain(|tool| names.contains(&tool["name"]));
                }
                Ok(json!({"tools": tools}))
            });
        }
        if let Self::HeadCompaction { compacting } = self {
            let expected = match module {
                MAGIC_CONTEXT => json!({"preset":"head","params":
                    if *compacting { json!({"compacting":true}) } else { json!({}) }
                }),
                "entorhinal" => json!({"preset":"head","params":{}}),
                _ => panic!("unexpected compaction-test provider: {module}"),
            };
            assert_eq!(request, expected);
            let name = if module == MAGIC_CONTEXT {
                "ctx_search"
            } else {
                "projects_list"
            };
            return Box::pin(
                async move { Ok(json!({"tools":[{"name":name,"modes":["codemode"]}]})) },
            );
        }
        if matches!(self, Self::MagicContext) {
            assert_eq!(module, MAGIC_CONTEXT);
            let mut tools = vec![
                json!({"name":"ctx_search","modes":["classic","codemode"]}),
                json!({"name":"ctx_memory","modes":["classic","codemode"]}),
                json!({"name":"ctx_note","modes":["classic","codemode"]}),
            ];
            if request == json!({"preset":"head","params":{"compacting":true}}) {
                tools.extend([
                    json!({"name":"ctx_expand","modes":["classic","codemode"]}),
                    json!({"name":"ctx_reduce","modes":["classic"]}),
                ]);
            } else {
                assert_eq!(request, json!({}));
            }
            return Box::pin(async move { Ok(json!({"tools":tools})) });
        }
        if module == PREFRONTAL_MODULE_ID {
            assert!(request.get("preset").is_none());
            assert!(request
                .get("params")
                .is_none_or(|params| params == &json!({})));
            return Box::pin(async move {
                crate::forwarding_provider::answer_catalog(
                    &request,
                    &crate::forwarding_provider::ServedTools::from_catalog_modules(&[]),
                )
                .map_err(|error| error.message)
            });
        }
        if let Self::Programs {
            broca_supports_programs,
            ..
        } = self
        {
            assert!(request.get("preset").is_none());
            let tools = match module {
                "entorhinal" => json!([
                    {"name":"projects_list","modes":["codemode"]},
                    {"name":"projects_search","modes":["codemode"]}
                ]),
                "broca" if *broca_supports_programs => {
                    json!([{"name":"llm_classify","modes":["codemode"]}])
                }
                _ => panic!("unexpected program provider: {module}"),
            };
            return Box::pin(async move { Ok(json!({"tools":tools})) });
        }
        assert_eq!(module, PROVIDER);
        assert_eq!(
            request["params"]["tools"],
            json!(["browser_use", "computer_use", "ability_use"])
        );
        let direct = request["params"]["direct"].as_array().unwrap();
        let mut tools = vec![
            json!({"name":"browser_use","modes":["classic","codemode"],"input_schema":{
                "type":"object","properties":{"target":{"type":"string"}},"required":["target"]
            }}),
            json!({"name":"computer_use","modes":["classic","codemode"]}),
            json!({"name":"ability_use","modes":["codemode"]}),
        ];
        tools.retain(|tool| direct.contains(&tool["name"]));
        Box::pin(async move { Ok(json!({"tools":tools})) })
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        panic!("the run catalog must use the invoking head scope")
    }

    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>> {
        panic!("the fixture only exposes the provider catalog")
    }

    fn call<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
        _: Vec<u8>,
        _: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        panic!("the fixture only exposes the provider catalog")
    }
}

pub(super) struct RunCatalog(pub(super) Arc<HeadTools>);

#[async_trait]
impl FlowCatalogPort for RunCatalog {
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        panic!("run scope catalogs must use the invoking head scope")
    }

    async fn run_catalog(
        &self,
        root: Option<&Path>,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        self.0.run_catalog(root.unwrap(), scope).await
    }

    async fn worker_run_catalog(
        &self,
        root: Option<&Path>,
        scope: &crate::flow_relay::HeadScope,
        plan: &Value,
    ) -> Result<crate::head_tools::ObservedRunCatalog, String> {
        self.0
            .observed_worker_run_catalog(root.unwrap(), scope, plan)
            .await
    }

    async fn observed_head_run_catalog(
        &self,
        root: Option<&Path>,
        scope: &crate::flow_relay::HeadScope,
        selection: Option<&HeadSelection>,
    ) -> Result<crate::head_tools::ObservedRunCatalog, String> {
        self.0
            .observed_run_catalog(root.unwrap(), scope, selection)
            .await
    }
}

#[tokio::test]
async fn runner_head_codemode_catalog_accepts_renamed_plexus_search() {
    let f = Fixture::new();
    f.store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "replaceable-head-runner".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: PROJECT_ROOT.into(),
                model: json!({}),
                plan: json!({
                    "tool_items":[
                        {"provider":PREFRONTAL_MODULE_ID,"preset":"runner_head"},
                        {"provider":"plexus","preset":"head","params":{
                            "capabilities":["code.search.public/v1"],"tools":["code_search"]
                        }}
                    ],
                    "composition":{"providers":[{"provider":"plexus","tools":[
                        {"name":"code_search","capabilities":["code.search.public/v1"]}
                    ]}]}
                }),
                plan_identity: "legacy-plexus-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            NOW,
        )
        .unwrap();
    let catalog = RunCatalog(Arc::new(HeadTools::with_port(
        f.store.clone(),
        Arc::new(ProviderCatalog::PlexusRenamed),
    )));
    let answer = f.open_on(&catalog, f.request()).await.unwrap();
    assert_eq!(
        answer["catalog"],
        json!([
            {"tool":"github_code_search","module":"plexus","op":"github_code_search"}
        ])
    );
}

#[tokio::test]
async fn runner_head_codemode_open_projects_only_live_codemode_plugin_tools() {
    let f = Fixture::new();
    let plan = json!({
        "tool_items":[
            {"provider":PREFRONTAL_MODULE_ID,"preset":"runner_head"},
            {"provider":"plexus","preset":"head","params":{"tools":["code_search"]}}
        ],
        "composition":{"providers":[{"provider":"plexus","tools":[{"name":"code_search","capabilities":["code.search.public/v1","plexus:code.search/v1"]}]}]}
    });
    f.store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "replaceable-head-runner".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: PROJECT_ROOT.into(),
                model: json!({}),
                plan: plan.clone(),
                plan_identity: "plugin-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            NOW,
        )
        .unwrap();
    let catalog = RunCatalog(Arc::new(HeadTools::with_port(
        f.store.clone(),
        Arc::new(ProviderCatalog::Plexus),
    )));
    let answer = f.open_on(&catalog, f.request()).await.unwrap();
    assert_eq!(
        answer["catalog"],
        json!([
            {"tool":"code_search","module":"plexus","op":"code_search"},
            {"tool":"notion_find_page","module":"plexus","op":"notion_find_page"}
        ])
    );

    // A plugin tag alone does not grant access. The program list must have
    // matched the tool against the Fonso's live grants.
    let raw = [
        json!({"module_id":"plexus","capabilities":{"provides":["call-modes/v1"]},
            "roles":[{"role":"tool_provider","tools":[
                {"name":"notion_find_page","capabilities":[PLUGIN_TAG],"modes":["codemode"]}
            ]}]
        }),
    ];
    assert!(
        catalog_with_head_plan(&raw, None, Some(&plan), &PlanRoutes::Unmarked)
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn runner_head_codemode_catalog_keeps_plexus_plugin_sample_tools() {
    let f = Fixture::new();
    f.store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "replaceable-head-runner".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: PROJECT_ROOT.into(),
                model: json!({}),
                plan: json!({
                    "tool_items":[{"provider":PREFRONTAL_MODULE_ID,"preset":"runner_head"}],
                    "composition":{"providers":[]}
                }),
                plan_identity: "plugin-sample-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            NOW,
        )
        .unwrap();
    let catalog = RunCatalog(Arc::new(HeadTools::with_port(
        f.store.clone(),
        Arc::new(ProviderCatalog::PlexusPluginSample),
    )));
    let answer = f.open_on(&catalog, f.request()).await.unwrap();
    let expected = [
        "alpha_docs_find_page",
        "zeta_blank",
        "zeta_edit",
        "zeta_export",
        "zeta_missing",
        "zeta_remove",
        "zeta_search",
    ]
    .map(|tool| json!({"tool":tool,"module":"plexus","op":tool}));
    assert_eq!(answer["catalog"], json!(expected));
}

#[tokio::test]
async fn runner_head_cerebellum_program_catalog_follows_the_applied_generation() {
    let f = Fixture::new();
    let runner = json!({"provider":PREFRONTAL_MODULE_ID,"preset":"runner_head"});
    let context_tools = json!(["browser_use", "computer_use", "ability_use"]);
    let applied = json!({
        "tool_items":[runner,{"provider":PROVIDER,"params":{
            "direct":["browser_use","computer_use"],"tools":context_tools
        }}],
        "system_text_items":[{"provider":PREFRONTAL_MODULE_ID,"params":{}}],
        "composition":{"providers":[{"provider":PROVIDER,"tools":[
            {"name":"browser_use"},{"name":"computer_use"}
        ]}]}
    });
    let configured = json!({
        "tool_items":[runner],
        "system_text_items":[{"provider":PREFRONTAL_MODULE_ID,"params":{"head_selection":{
            "version":1,"runner_providers_only":true,
            "capabilities":{
                "ability.use/v1":{"delivery":"search","provider":PROVIDER,"tools":["ability_use"]},
                "browser.use/v1":{"delivery":"pinned","provider":PROVIDER,"tools":["browser_use"],"title":"Browser automation"},
                "computer.use/v1":{"delivery":"pinned","provider":PROVIDER,"tools":["computer_use"],"title":"Computer use"}
            },
            "providers":{(PROVIDER):{"params":{
                "direct":["ability_use","browser_use","computer_use"],"tools":context_tools
            }}}
        }}}],
        "composition":{"providers":[]}
    });
    let binding = f
        .store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "replaceable-head-runner".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: PROJECT_ROOT.into(),
                model: json!({}),
                plan: applied,
                plan_identity: "initial".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            NOW,
        )
        .unwrap();

    let head = f
        .store
        .typed_runner_head(&binding.agent_id)
        .unwrap()
        .unwrap();
    let plan = PreparedPlan::new("configured", &configured).unwrap();
    let generation = f
        .store
        .reserve_typed_runner_head_refresh(
            &binding,
            &head,
            &head.state,
            &plan,
            JournalEntry {
                request: Some(Default::default()),
                policy: Some(Policy::OnPrefixRebuild),
                ..Default::default()
            },
            None,
            NOW,
        )
        .unwrap()
        .unwrap();
    assert!(f
        .store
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
            NOW,
        )
        .unwrap());

    let catalog = RunCatalog(Arc::new(HeadTools::with_port(
        f.store.clone(),
        Arc::new(ProviderCatalog::Cerebellum),
    )));
    let cerebellum_tools = |names: &[&str]| {
        json!(names
            .iter()
            .map(|name| json!({
                "tool":name,"module":PROVIDER,"op":name
            }))
            .collect::<Vec<_>>())
    };
    let before = f.open_on(&catalog, f.request()).await.unwrap();
    assert_eq!(
        before["catalog"],
        cerebellum_tools(&["browser_use", "computer_use"])
    );

    let binding = f
        .store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap();
    let head = f
        .store
        .typed_runner_head(&binding.agent_id)
        .unwrap()
        .unwrap();
    let mut rebuilt = head.state.clone();
    rebuilt.details.baseline = Some(
        serde_json::from_value(json!({
            "applied_generation":generation,"accepted_generation":generation
        }))
        .unwrap(),
    );
    assert!(f
        .store
        .record_typed_runner_head_state(&binding, &head.state, &rebuilt, None, NOW)
        .unwrap());

    let mut request = f.request();
    request["run_id"] = json!("after-rebuild");
    let after = f.open_on(&catalog, request).await.unwrap();
    assert_eq!(
        after["catalog"],
        cerebellum_tools(&["ability_use", "browser_use", "computer_use"])
    );

    use crate::fetch_plan::{preflight::Preflighter, production::SubcPreflightPort};
    use crate::knowhow::tool_skills::ToolSkillPlan;

    assert!(f
        .store
        .runner_head_tool_snapshot(&binding.agent_id, generation)
        .unwrap()
        .is_none());
    let skill_plan = ToolSkillPlan::load(&f.store, &binding).unwrap().unwrap();
    let tag = skill_plan.configured_tag("tool-browser-use-v1").unwrap();
    let skill = skill_plan
        .fetch(
            tag,
            None::<&Preflighter<SubcPreflightPort>>,
            Path::new(PROJECT_ROOT),
            live_head_program_definitions(&f.store, &f.config, &catalog, &binding.agent_id),
        )
        .await
        .unwrap();
    assert!(skill.body.contains("Fields:\n- target: string (required)"));
    assert!(skill.body.contains("await tools.browser_use"));
}

#[tokio::test]
async fn runner_head_program_catalog_uses_the_applied_magic_context_preset() {
    for in_plan in [true, false] {
        let f = Fixture::new();
        let mut tool_items = vec![json!({"provider":PREFRONTAL_MODULE_ID,"preset":"runner_head"})];
        if in_plan {
            tool_items.push(json!({"provider":MAGIC_CONTEXT,"preset":"head","params":{
                "compacting":true,"tools":["ctx_expand"],"direct":["ctx_expand"]
            }}));
        }
        f.store
            .record_typed_runner_head_plan_mode(
                &RunnerHeadBinding {
                    agent_id: "agent_head".into(),
                    runner_module: "replaceable-head-runner".into(),
                    harness: "opencode".into(),
                    native_session: "ses_head".into(),
                    project_root: PROJECT_ROOT.into(),
                    model: json!({}),
                    plan: json!({
                        "tool_items":tool_items,
                        "system_text_items":[{"provider":PREFRONTAL_MODULE_ID,"params":{
                            "head_selection":{"version":1,"runner_providers_only":true,"capabilities":{}}
                        }}],
                        "composition":{"providers":[]}
                    }),
                    plan_identity: "magic-context".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                false,
                NOW,
            )
            .unwrap();
        let catalog = RunCatalog(Arc::new(HeadTools::with_port(
            f.store.clone(),
            Arc::new(ProviderCatalog::MagicContext),
        )));
        let answer = f.open_on(&catalog, f.request()).await.unwrap();
        let expected = in_plan
            .then_some("ctx_expand")
            .into_iter()
            .chain(["ctx_memory", "ctx_note", "ctx_search"])
            .map(|tool| json!({"tool":tool,"module":MAGIC_CONTEXT,"op":tool}))
            .collect::<Vec<_>>();
        assert_eq!(answer["catalog"], json!(expected));
    }
}

/// The Assistant persona chooses nothing of Agent Foundational Toolkit, so its chat has their default
/// tools and the selection doesn't name the module. Programs had none of them.
#[tokio::test]
async fn a_program_gets_the_default_tools_of_a_module_that_nothing_was_chosen_of() {
    let f = Fixture::new();
    f.store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "replaceable-head-runner".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: PROJECT_ROOT.into(),
                model: json!({}),
                plan: json!({
                    "tool_items":[
                        {"provider":PREFRONTAL_MODULE_ID,"preset":"runner_head"},
                        {"provider":MAGIC_CONTEXT,"preset":"head","params":{
                            "compacting":true,"tools":["ctx_expand"],"direct":["ctx_expand"]
                        }}
                    ],
                    "system_text_items":[{"provider":PREFRONTAL_MODULE_ID,"params":{
                        "head_selection":{"version":1,"providers":{"entorhinal":{}},"capabilities":{}}
                    }}],
                    "composition":{"providers":[{"provider":MAGIC_CONTEXT,"tools":[
                        {"name":"ctx_expand"},{"name":"ctx_reduce"},{"name":"ctx_search"}
                    ]}]}
                }),
                plan_identity: "nothing-chosen".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            NOW,
        )
        .unwrap();
    let catalog = RunCatalog(Arc::new(HeadTools::with_port(
        f.store.clone(),
        Arc::new(ProviderCatalog::MagicContext),
    )));
    let answer = f.open_on(&catalog, f.request()).await.unwrap();
    // `ctx_reduce` doesn't run in programs, and the chat has neither of the others.
    let expected = ["ctx_expand", "ctx_search"]
        .map(|tool| json!({"tool":tool,"module":MAGIC_CONTEXT,"op":tool}));
    assert_eq!(answer["catalog"], json!(expected));
}

#[tokio::test]
async fn runner_head_program_catalog_marks_only_the_applied_compaction_provider() {
    for compacting in [true, false] {
        let f = Fixture::new();
        let mut plan = json!({
            "tool_items":[
                {"provider":PREFRONTAL_MODULE_ID,"preset":"runner_head"},
                {"provider":MAGIC_CONTEXT,"preset":"head","params":{}},
                {"provider":"entorhinal","preset":"head","params":{}}
            ],
            "system_text_items":[{"provider":PREFRONTAL_MODULE_ID,"params":{
                "head_selection":{"version":1,"runner_providers_only":true,"capabilities":{}}
            }}],
            "composition":{"providers":[]}
        });
        if compacting {
            plan["compaction_item"] = json!({"provider":MAGIC_CONTEXT,"preset":"head","params":{}});
            plan["composition"]["compaction"] = json!({"provider":MAGIC_CONTEXT});
        }
        f.store
            .record_typed_runner_head_plan_mode(
                &RunnerHeadBinding {
                    agent_id: "agent_head".into(),
                    runner_module: "replaceable-head-runner".into(),
                    harness: "opencode".into(),
                    native_session: "ses_head".into(),
                    project_root: PROJECT_ROOT.into(),
                    model: json!({}),
                    plan,
                    plan_identity: "head-compaction".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                false,
                NOW,
            )
            .unwrap();
        let catalog = RunCatalog(Arc::new(HeadTools::with_port(
            f.store.clone(),
            Arc::new(ProviderCatalog::HeadCompaction { compacting }),
        )));
        let answer = f.open_on(&catalog, f.request()).await.unwrap();
        assert_eq!(
            answer["catalog"],
            json!([
                {"tool":"ctx_search","module":MAGIC_CONTEXT,"op":"ctx_search"},
                {"tool":"projects_list","module":"entorhinal","op":"projects_list"}
            ])
        );
    }
}

#[tokio::test]
async fn worker_program_catalog_uses_the_admitted_provider_preset() {
    let f = Fixture::new();
    let scope = f.worker_scope("mason-task", "mason");
    f.grant_worker_codemode("mason-task");
    let catalog = RunCatalog(Arc::new(HeadTools::with_port(
        f.store.clone(),
        Arc::new(ProviderCatalog::WorkerAft { starting: None }),
    )));
    let answer = f.open_on(&catalog, f.worker_request(&scope)).await.unwrap();
    assert_eq!(
        answer["catalog"],
        json!([{"tool":"read","module":"aft","op":"read"}])
    );
}

#[tokio::test]
async fn default_head_program_catalog_is_independent_of_runner() {
    let core = PREFRONTAL_MODULE_ID;
    let plan = json!({
        "tool_items":[
            {"provider":"aft"},{"provider":"magic-context"},
            {"provider":core,"preset":"runner_head","params":{
                "message_tool":"say","omit_head_tools":["workspace"],"relayed_tools":[]
            }},
            {"provider":"basal"},{"provider":"plexus","preset":"head"}
        ],
        "system_text_items":[{"provider":core,"params":{"head_selection":{
            "version":1,"runner_providers_only":true,
            "capabilities":{
                "ability.use/v1":{"delivery":"search","provider":"cerebellum","tools":["ability_use"]}
            },
            "providers":{"cerebellum":{"params":{
                "direct":["ability_use","browser_use","computer_use"],
                "tools":["ability_use","browser_use","computer_use"]
            }}}
        }}}],
        "composition":{"providers":[{"provider":core,"tools":[{"name":"ask"},{"name":"say"}]}]}
    });
    let mut catalogs = Vec::new();
    for (runner_module, harness, entorhinal_down) in [
        ("thalamus-harness", "opencode2", false),
        ("broca", "broca", false),
        ("broca", "broca", true),
    ] {
        let f = Fixture::with_head_harness(harness, Some("{}"));
        assert_eq!(f.scope.bound_session, Some(format!("{harness}:ses_head")));
        f.store
            .record_rechecked_runner_head_plan_mode(
                &RunnerHeadBinding {
                    agent_id: "agent_head".into(),
                    runner_module: runner_module.into(),
                    harness: harness.into(),
                    native_session: "ses_head".into(),
                    project_root: PROJECT_ROOT.into(),
                    model: json!({}),
                    plan: plan.clone(),
                    plan_identity: "runner-defaults".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                false,
                NOW,
                None,
                Some(RouteProjection {
                    protected: true,
                    head_program_tools: true,
                    ..Default::default()
                }),
            )
            .unwrap();
        assert_eq!(
            head_run_plan(&f.store, "agent_head", harness, "ses_head").unwrap(),
            Some(plan.clone())
        );
        let catalog = RunCatalog(Arc::new(HeadTools::with_port(
            f.store.clone(),
            Arc::new(ProviderCatalog::Programs {
                broca_supports_programs: true,
                broca_refusal: Mutex::new(None),
                entorhinal_down,
            }),
        )));
        // A provider that can't answer leaves out only its own tools.
        let answer = f.open_on(&catalog, f.request()).await.unwrap();
        let native_tools = [
            "ask",
            "athena",
            "available_models",
            "board",
            "hire",
            "inbox",
            "knowhow",
            "notify",
            "peer_inbox",
            "peer_list",
            "peer_send",
            "review",
            "room",
            "room_wait",
            "sidekick",
            "work",
        ];
        let mut routes = native_tools
            .into_iter()
            .map(|tool| (tool, core))
            .chain([
                ("llm_classify", "broca"),
                ("projects_list", "entorhinal"),
                ("projects_search", "entorhinal"),
            ])
            .filter(|(_, module)| !(entorhinal_down && *module == "entorhinal"))
            .collect::<Vec<_>>();
        routes.sort_unstable();
        let expected = routes
            .into_iter()
            .map(|(tool, module)| json!({"tool":tool,"module":module,"op":tool}))
            .collect::<Vec<_>>();
        assert_eq!(answer["catalog"], json!(expected), "{harness}");
        if !entorhinal_down {
            catalogs.push(answer["catalog"].clone());
        }
    }
    assert_eq!(catalogs[0], catalogs[1]);
}

#[tokio::test]
async fn run_scope_open_omits_transient_broca_failures_but_not_authority_refusals() {
    let f = Fixture::with_head_harness("broca", Some("{}"));
    let core = PREFRONTAL_MODULE_ID;
    f.store
        .record_rechecked_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "broca".into(),
                harness: "broca".into(),
                native_session: "ses_head".into(),
                project_root: PROJECT_ROOT.into(),
                model: json!({}),
                plan: json!({
                    "tool_items":[{"provider":core,"preset":"runner_head"},{"provider":"broca"}],
                    "system_text_items":[{"provider":core,"params":{"head_selection":{
                        "version":1,
                        "providers":{"broca":{}},
                        "capabilities":{"broca:classify/v1":{
                            "delivery":"direct","provider":"broca","tools":["llm_classify"]
                        }}
                    }}}],
                    "composition":{"providers":[{"provider":core,"tools":[{"name":"board"}]}]}
                }),
                plan_identity: "board-and-model-tools".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            NOW,
            None,
            Some(RouteProjection {
                protected: true,
                ..Default::default()
            }),
        )
        .unwrap();
    let provider = Arc::new(ProviderCatalog::Programs {
        broca_supports_programs: true,
        broca_refusal: Mutex::new(Some(ADMISSION_EXHAUSTED)),
        entorhinal_down: false,
    });
    let catalog = RunCatalog(Arc::new(HeadTools::with_port(
        f.store.clone(),
        provider.clone(),
    )));
    let reply = f.open_on(&catalog, f.request()).await.unwrap();
    let board = json!({"tool":"board","module":core,"op":"board"});
    assert_eq!(reply["catalog"], json!([board]));
    assert_eq!(
        reply["omitted_providers"],
        json!([{
            "module":"broca", "code":ADMISSION_EXHAUSTED,
            "message":format!("broca preflight failed at core call admission: {ADMISSION_EXHAUSTED}: {NOT_SENT}")
        }])
    );
    check_omission_vector(
        &reply,
        "open-reply-broca-unavailable.json",
        include_str!(
            "../../../../../test-vectors/codemode-run-scope-v1/open-reply-broca-unavailable.json"
        ),
    );

    let ProviderCatalog::Programs { broca_refusal, .. } = provider.as_ref() else {
        unreachable!()
    };
    let replay = f.open_on(&catalog, f.request()).await.unwrap();
    assert_eq!(reply["scope"], replay["scope"]);
    assert_eq!(reply["catalog"], replay["catalog"]);
    assert!(replay.get("omitted_providers").is_none());

    *broca_refusal.lock().unwrap() = None;
    let mut next = f.request();
    next["run_id"] = json!("broca-recovered");
    let reply = f.open_on(&catalog, next).await.unwrap();
    assert_eq!(
        reply["catalog"],
        json!([board, {"tool":"llm_classify","module":"broca","op":"llm_classify"}])
    );
    assert!(reply.get("omitted_providers").is_none());

    // An answer kept from the recovered program would hide the failures below,
    // so each of them opens on a core that has read nothing yet.
    let catalog = || {
        RunCatalog(Arc::new(HeadTools::with_port(
            f.store.clone(),
            provider.clone(),
        )))
    };
    *broca_refusal.lock().unwrap() = Some(UNAVAILABLE);
    let mut unavailable = f.request();
    unavailable["run_id"] = json!("broca-transport-failed");
    let reply = f.open_on(&catalog(), unavailable).await.unwrap();
    assert_eq!(reply["catalog"], json!([board]));
    assert_eq!(
        reply["omitted_providers"],
        json!([{
            "module":"broca", "code":UNAVAILABLE,
            "message":format!("broca preflight failed at subc call (send status unknown): {UNAVAILABLE}: {OUTCOME_UNKNOWN}")
        }])
    );

    for (run_id, code) in [
        ("scope-refused", "preflight_scope_refused"),
        ("authority-refused", "scope_owner_mismatch"),
    ] {
        *broca_refusal.lock().unwrap() = Some(code);
        let mut denied = f.request();
        denied["run_id"] = json!(run_id);
        let error = f.open_on(&catalog(), denied).await.unwrap_err();
        assert_eq!(error.code, "codemode_unavailable");
        assert!(error.message.contains(code), "{error:?}");
        assert!(f.store.owned_run_scope(run_id).unwrap().is_none());
    }
}

#[tokio::test]
async fn worker_run_scope_open_leaves_out_a_restarting_provider_unless_none_remain() {
    let f = Fixture::new();
    let scope = f.worker_scope("mason-task", "mason");
    f.grant_worker_codemode_with("mason-task", &["flow"]);
    let catalog = |starting| {
        RunCatalog(Arc::new(HeadTools::with_port(
            f.store.clone(),
            Arc::new(ProviderCatalog::WorkerAft {
                starting: Some(starting),
            }),
        )))
    };
    let reply = f
        .open_on(&catalog("basal"), f.worker_request(&scope))
        .await
        .unwrap();
    assert_eq!(
        reply["catalog"],
        json!([{"tool":"read","module":"aft","op":"read"}])
    );
    assert_eq!(
        reply["omitted_providers"],
        json!([{
            "module":"basal", "code":"module_warming", "message":"restarting"
        }])
    );
    check_omission_vector(
        &reply,
        "open-reply-worker-basal-restarting.json",
        include_str!("../../../../../test-vectors/codemode-run-scope-v1/open-reply-worker-basal-restarting.json"),
    );

    f.grant_worker_codemode("mason-task");
    let mut denied = f.worker_request(&scope);
    denied["run_id"] = json!("no-provider-available");
    let error = f.open_on(&catalog("aft"), denied).await.unwrap_err();
    assert_eq!(error.code, "codemode_unavailable");
    assert!(error.message.contains("starting"), "{error:?}");
    assert!(f
        .store
        .owned_run_scope("no-provider-available")
        .unwrap()
        .is_none());
}

/// These samples are older than `tool_catalogs`: without that member the reply
/// must still be the same bytes.
fn check_omission_vector(reply: &Value, name: &str, expected: &str) {
    let mut reply = reply.clone();
    reply.as_object_mut().unwrap().remove("tool_catalogs");
    let bytes = format!("{}\n", serde_json::to_string_pretty(&reply).unwrap());
    if let Some(directory) = std::env::var_os("CODEMODE_RUN_SCOPE_CAPTURE_DIR") {
        let directory = Path::new(&directory);
        std::fs::create_dir_all(directory).unwrap();
        std::fs::write(directory.join(name), bytes).unwrap();
    } else {
        assert_eq!(bytes, expected);
        use sha2::{Digest, Sha256};
        let entry = format!("{:x}  {name}", Sha256::digest(bytes.as_bytes()));
        assert!(
            include_str!("../../../../../test-vectors/codemode-run-scope-v1/SHA256SUMS")
                .lines()
                .any(|line| line == entry)
        );
    }
}

#[tokio::test]
async fn strict_head_selection_keeps_admitted_native_codemode_tools() {
    for explicit in [false, true] {
        let f = Fixture::with_global_config(Some("{}"));
        let core = PREFRONTAL_MODULE_ID;
        let mut selection = json!({"version":1,"capabilities":{}});
        if explicit {
            selection["providers"] = json!({(core):{"preset":"runner_head"}});
            selection["capabilities"][crate::codemode_head::TOOL_CAPABILITY] =
                json!({"delivery":"search","provider":core,"tools":["knowhow"]});
            selection["providers"]["entorhinal"] = json!({});
            selection["capabilities"]["entorhinal:projects/v1"] =
                json!({"delivery":"search","provider":"entorhinal","tools":["projects_list"]});
        }
        f.store
            .record_rechecked_runner_head_plan_mode(
                &RunnerHeadBinding {
                    agent_id: "agent_head".into(),
                    runner_module: "replaceable-head-runner".into(),
                    harness: "opencode".into(),
                    native_session: "ses_head".into(),
                    project_root: PROJECT_ROOT.into(),
                    model: json!({}),
                    plan: json!({
                        "tool_items":[{"provider":core,"preset":"runner_head"}],
                        "system_text_items":[{"provider":core,"params":{"head_selection":selection}}],
                        "composition":{"providers":[{"provider":core,"tools":[
                            {"name":"ask"},{"name":"board"},
                            {"name":"peer_inbox"},{"name":"say"},{"name":"work"}
                        ]}]}
                    }),
                    plan_identity: "strict".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                false,
                NOW,
                None,
                Some(prefrontal_core_store::runner_head_typed::RouteProjection {
                    protected: true,
                    ..Default::default()
                }),
            )
            .unwrap();
        let catalog = RunCatalog(Arc::new(HeadTools::with_port(
            f.store.clone(),
            Arc::new(ProviderCatalog::Programs {
                broca_supports_programs: false,
                broca_refusal: Mutex::new(None),
                entorhinal_down: false,
            }),
        )));
        let answer = f.open_on(&catalog, f.request()).await.unwrap();
        // The model list comes with the right to launch work.
        let expected = ["ask", "available_models", "board"]
            .into_iter()
            .chain(explicit.then_some("knowhow"))
            .chain(["peer_inbox"])
            .map(|tool| json!({"tool":tool,"module":core,"op":tool}))
            .chain(explicit.then(
                || json!({"tool":"projects_list","module":"entorhinal","op":"projects_list"}),
            ))
            .chain([json!({"tool":"work","module":core,"op":"work"})])
            .collect::<Vec<_>>();
        assert_eq!(answer["catalog"], json!(expected));
    }
}
